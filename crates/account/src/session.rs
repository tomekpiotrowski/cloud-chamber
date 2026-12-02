use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use keyring::{Entry, Error as KeyringError};
use proton_crypto_account::keys::LockedKey;
use proton_crypto_account::proton_crypto::new_srp_provider;
use proton_crypto_account::salts::{KeySalt, Salt};
use proton_srp::{SRPAuth, SRPProofB64, SrpHashVersion};
use reqwest::{Client, RequestBuilder, Response, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::{Value, from_slice, json, to_vec};
use tokio::sync::{Mutex, RwLock};
use tokio::task::{spawn, spawn_blocking};
use tokio::time::sleep;
use tokio::try_join;
use tracing::warn;
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

use crate::Error;
use crate::api::{Api, decode};

const SAVE_RETRY: Duration = Duration::from_secs(1);
const MAX_SAVE_RETRY: Duration = Duration::from_secs(60);

/// The secrets needed to reopen the drive without signing in again.
///
/// The password is never part of it.
#[derive(Clone, Deserialize, Serialize, Zeroize, ZeroizeOnDrop)]
pub struct Session {
    uid: String,
    access_token: String,
    refresh_token: String,
    key_password: Vec<u8>,
    cache_key: [u8; 32],
}

impl Session {
    pub fn authorize(&self, request: RequestBuilder) -> RequestBuilder {
        request
            .header("x-pm-uid", &self.uid)
            .bearer_auth(&self.access_token)
    }

    pub fn cache_key(&self) -> &[u8; 32] {
        &self.cache_key
    }

    pub(crate) fn key_password(&self) -> &[u8] {
        &self.key_password
    }
}

/// The session saved in the desktop keyring.
#[derive(Clone, Copy)]
pub struct SessionStore;

impl SessionStore {
    fn entry(self) -> Result<Entry, Error> {
        Ok(Entry::new("cloud-chamber", "proton-account")?)
    }

    pub fn load(self) -> Result<Option<Session>, Error> {
        let bytes = match self.entry()?.get_secret() {
            Ok(bytes) => Zeroizing::new(bytes),
            Err(KeyringError::NoEntry) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        from_slice(&bytes).map_err(Error::StoredSession)
    }

    pub fn save(self, session: &Session) -> Result<(), Error> {
        let bytes = Zeroizing::new(to_vec(session).map_err(Error::StoredSession)?);
        self.entry()?.set_secret(&bytes)?;
        Ok(())
    }

    pub fn remove(self) -> Result<(), Error> {
        match self.entry()?.delete_credential() {
            Ok(()) | Err(KeyringError::NoEntry) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

/// Where a refreshed session is written.
///
/// Tests stand in for a keyring which is locked.
pub(crate) trait Persist: Send + Sync {
    fn persist(&self, session: &Session) -> Result<(), Error>;
}

impl Persist for SessionStore {
    fn persist(&self, session: &Session) -> Result<(), Error> {
        self.save(session)
    }
}

/// The current session, shared by everything which makes requests.
///
/// Proton replaces both tokens on refresh, so only one refresh may run at a time.
#[derive(Clone)]
pub struct SessionManager {
    pub(crate) api: Api,
    pub(crate) state: Arc<State>,
}

/// Public keys, with when they were read.
pub(crate) struct ReadKeys {
    pub at: Instant,
    pub keys: Vec<Vec<u8>>,
}

/// One address's public keys, locked while they are being read.
pub(crate) type KeySlot = Arc<Mutex<Option<ReadKeys>>>;

pub(crate) struct State {
    session: RwLock<Session>,
    refresh: Mutex<()>,
    store: Option<Arc<dyn Persist>>,
    /// Other people's public keys by email address.
    pub(crate) public_keys: Mutex<HashMap<String, KeySlot>>,
}

impl SessionManager {
    pub fn new(client: Client, session: Session, store: Option<SessionStore>) -> Self {
        Self::with_base_url(client, Api::proton_url(), session, store)
    }

    /// Manage a session against another server.
    ///
    /// Tests stand in for Proton with a local server.
    pub fn with_base_url(
        client: Client,
        base: Url,
        session: Session,
        store: Option<SessionStore>,
    ) -> Self {
        let store = store.map(|store| Arc::new(store) as Arc<dyn Persist>);
        Self::with_persistence(Api { client, base }, session, store)
    }

    fn with_persistence(api: Api, session: Session, store: Option<Arc<dyn Persist>>) -> Self {
        Self {
            api,
            state: Arc::new(State {
                session: RwLock::new(session),
                refresh: Mutex::new(()),
                store,
                public_keys: Mutex::default(),
            }),
        }
    }

    pub async fn session(&self) -> Session {
        self.state.session.read().await.clone()
    }

    pub async fn refresh(&self, expired: &Session) -> Result<Session, Error> {
        let manager = self.clone();
        let expired = expired.clone();
        // The server may rotate the refresh token even if the original
        // request is cancelled before it receives the updated credentials.
        spawn(async move { manager.refresh_locked(&expired).await }).await?
    }

    async fn refresh_locked(&self, expired: &Session) -> Result<Session, Error> {
        let _refresh = self.state.refresh.lock().await;
        let current = self.session().await;
        if current.access_token != expired.access_token {
            return Ok(current);
        }
        // Proton replaces the refresh token, which leaves the saved one
        // useless. Only start when the keyring accepts a new one.
        self.persist(&current).await?;
        let request = self
            .api
            .client
            .post(self.api.url("auth/v4/refresh"))
            .json(&json!({
                "ResponseType": "token",
                "GrantType": "refresh_token",
                "RefreshToken": current.refresh_token,
                "RedirectURI": "https://proton.me",
            }));
        let response = self.api.send(current.authorize(request)).await?;
        let reply: RefreshReply = match decode(response).await {
            // Proton's own client signs out on any such rejection.
            Err(Error::Rejected { status, .. })
                if status.is_client_error() && status != StatusCode::TOO_MANY_REQUESTS =>
            {
                return Err(Error::SessionExpired);
            }
            result => result?,
        };
        let mut updated = current;
        if let Some(uid) = reply.uid {
            updated.uid = uid;
        }
        updated.access_token = reply.access_token;
        if let Some(refresh_token) = reply.refresh_token {
            updated.refresh_token = refresh_token;
        }

        // Update the in-memory token before any cancellation point. A rotated
        // refresh token may invalidate its predecessor as soon as Proton replies.
        *self.state.session.write().await = updated.clone();
        if let Err(error) = self.persist(&updated).await {
            warn!(%error, "could not save the refreshed session yet");
            self.persist_later(updated.clone());
        }
        Ok(updated)
    }

    async fn persist(&self, session: &Session) -> Result<(), Error> {
        let Some(store) = self.state.store.clone() else {
            return Ok(());
        };
        let session = session.clone();
        spawn_blocking(move || store.persist(&session)).await?
    }

    /// Keep trying to save a session which exists only in memory.
    ///
    /// Losing it would mean signing in again after a restart.
    fn persist_later(&self, session: Session) {
        let manager = self.clone();
        spawn(async move {
            let mut delay = SAVE_RETRY;
            loop {
                sleep(delay).await;
                let _refresh = manager.state.refresh.lock().await;
                // A later refresh saves its own result.
                if manager.session().await.access_token != session.access_token
                    || manager.persist(&session).await.is_ok()
                {
                    return;
                }
                delay = (delay * 2).min(MAX_SAVE_RETRY);
            }
        });
    }

    pub(crate) async fn send(&self, request: RequestBuilder) -> Result<Response, Error> {
        let session = self.session().await;
        let retry = request.try_clone();
        let response = self.api.send(session.authorize(request)).await?;
        if let (StatusCode::UNAUTHORIZED, Some(retry)) = (response.status(), retry) {
            drop(response);
            let updated = self.refresh(&session).await?;
            return self.api.send(updated.authorize(retry)).await;
        }
        Ok(response)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct RefreshReply {
    #[serde(rename = "UID")]
    uid: Option<String>,
    access_token: String,
    refresh_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Challenge {
    version: u8,
    salt: String,
    modulus: String,
    server_ephemeral: String,
    #[serde(rename = "SRPSession")]
    srp_session: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Authentication {
    #[serde(rename = "UID")]
    uid: String,
    access_token: String,
    refresh_token: String,
    server_proof: String,
    #[serde(rename = "2FA")]
    two_factor: Option<TwoFactor>,
    password_mode: Option<u8>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TwoFactor {
    enabled: u8,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct User {
    pub keys: Vec<LockedKey>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct UserReply {
    pub user: User,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct KeySalts {
    key_salts: Vec<Salt>,
}

pub enum LoginPrompt {
    TwoFactorCode,
    MailboxPassword,
}

/// Sign in with a password, and a second factor when the account has one.
///
/// The Drive library leaves sign-in to the program which uses it.
pub async fn login(
    client: Client,
    username: &str,
    password: &str,
    prompt: impl FnMut(LoginPrompt) -> Result<Zeroizing<String>, Error>,
) -> Result<Session, Error> {
    login_at(Api::proton(client), username, password, prompt).await
}

async fn login_at(
    api: Api,
    username: &str,
    password: &str,
    mut prompt: impl FnMut(LoginPrompt) -> Result<Zeroizing<String>, Error>,
) -> Result<Session, Error> {
    let challenge: Challenge = decode(
        api.send(
            api.client
                .post(api.url("auth/v4/info"))
                .json(&json!({"Username": username})),
        )
        .await?,
    )
    .await?;
    let version =
        SrpHashVersion::try_from(challenge.version).map_err(|_| Error::UnsupportedSignIn)?;
    let proof: SRPProofB64 = SRPAuth::with_pgp(
        Some(username),
        password,
        version,
        &challenge.salt,
        &challenge.modulus,
        &challenge.server_ephemeral,
    )?
    .generate_proofs()?
    .into();
    let request = api.client.post(api.url("auth/v4")).json(&json!({
        "Username": username,
        "SRPSession": challenge.srp_session,
        "ClientEphemeral": proof.client_ephemeral,
        "ClientProof": proof.client_proof,
        "PersistentCookies": 1,
        "Payload": {}
    }));
    let authentication: Authentication = match decode(api.send(request).await?).await {
        Err(Error::Rejected { status, .. })
            if status.is_client_error() && status != StatusCode::TOO_MANY_REQUESTS =>
        {
            return Err(Error::LoginRejected);
        }
        result => result?,
    };
    if !proof.compare_server_proof(&authentication.server_proof) {
        return Err(Error::InvalidServerProof);
    }
    let mut session = Session {
        uid: authentication.uid,
        access_token: authentication.access_token,
        refresh_token: authentication.refresh_token,
        key_password: Vec::new(),
        cache_key: [0; 32],
    };

    if let Some(two_factor) = authentication.two_factor.filter(|value| value.enabled != 0) {
        if two_factor.enabled & 1 == 0 {
            return Err(Error::UnsupportedSignIn);
        }
        let code = prompt(LoginPrompt::TwoFactorCode)?;
        let request = api
            .client
            .post(api.url("auth/v4/2fa"))
            .json(&json!({"TwoFactorCode": &*code}));
        match decode::<Value>(api.send(session.authorize(request)).await?).await {
            Err(Error::Rejected { status, .. })
                if status.is_client_error() && status != StatusCode::TOO_MANY_REQUESTS =>
            {
                return Err(Error::SecondFactorRejected);
            }
            result => {
                result?;
            }
        }
    }

    let mailbox_password;
    let key_password = match authentication.password_mode {
        None | Some(1) => password,
        Some(2) => {
            mailbox_password = prompt(LoginPrompt::MailboxPassword)?;
            &mailbox_password
        }
        _ => return Err(Error::UnsupportedSignIn),
    };
    let user_request = api.client.get(api.url("core/v4/users"));
    let salts_request = api.client.get(api.url("core/v4/keys/salts"));
    let (user, salts) = try_join!(
        api.send(session.authorize(user_request)),
        api.send(session.authorize(salts_request)),
    )?;
    let user: UserReply = decode(user).await?;
    let salts: KeySalts = decode(salts).await?;
    let salt = primary_salt(&user.user.keys, salts.key_salts)?;
    let secret = salt.salted_key_passphrase(&new_srp_provider(), key_password.as_bytes())?;
    session.key_password = secret.as_bytes().to_vec();
    getrandom::fill(&mut session.cache_key).map_err(|_| Error::Random)?;

    Ok(session)
}

fn primary_salt(keys: &[LockedKey], salts: Vec<Salt>) -> Result<KeySalt, Error> {
    let active = keys.iter().filter(|key| key.active);
    let primary = active
        .clone()
        .find(|key| key.primary)
        .or_else(|| active.into_iter().next())
        .ok_or(Error::Missing("an active account key"))?;
    salts
        .into_iter()
        .find(|salt| salt.id == primary.id)
        .and_then(|salt| salt.key_salt)
        .ok_or(Error::Missing("the account key salt"))
}

#[cfg(test)]
mod tests;

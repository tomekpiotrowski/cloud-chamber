use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use keyring::{Entry, Error as KeyringError, mock};
use lets_expect::lets_expect;
use proton_crypto_account::proton_crypto::new_srp_provider;
use proton_crypto_account::salts::KeySalt;
use proton_srp::{
    RPGPVerifier, SRPAuth, SRPVerifierB64, ServerClientProof, ServerClientVerifier,
    ServerInteraction,
};
use reqwest::Url;
use serde_json::{Value, from_slice, from_value, json, to_vec};
use tokio::time::{sleep, timeout};
use tokio::try_join;
use wiremock::matchers::{body_json, header, method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

use super::{Api, Error, LoginPrompt, Persist, Session, SessionManager, login_at};
use crate::{APP_VERSION, http_client};

const USER: &str = "cloud-chamber-test";
const PASSWORD: &str = "local-test-password";
const EMPTY_CACHE_KEY: [u8; 32] = [0; 32];
const KEY_PASSWORD: [u8; 31] = [7; 31];
const CACHE_KEY: [u8; 32] = [15; 32];
// Public test data from the proton-srp crate's MIT-licensed srp_round_trip example.
const MODULUS: &str = include_str!("proton-test-modulus.asc");

fn fake_api(server: &MockServer) -> Api {
    Api {
        client: http_client().unwrap(),
        base: Url::parse(&server.uri()).unwrap(),
    }
}

struct Authenticate {
    server: Arc<Mutex<ServerInteraction>>,
    two_factor: bool,
    password_mode: u8,
}

impl Respond for Authenticate {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let body: Value = request.body_json().unwrap();
        let client = ServerClientProof::new(
            body["ClientEphemeral"].as_str().unwrap(),
            body["ClientProof"].as_str().unwrap(),
        )
        .unwrap();
        let mut server = self.server.lock().unwrap();
        match server.verify_proof(&client) {
            Ok(proof) => ResponseTemplate::new(200).set_body_json(json!({
                "Code": 1000,
                "UID": "local-test-uid",
                "AccessToken": "local-access",
                "RefreshToken": "local-refresh",
                "2FA": {"Enabled": u8::from(self.two_factor)},
                "PasswordMode": self.password_mode,
                "ServerProof": proof.encode_b64(),
            })),
            Err(_) => ResponseTemplate::new(422).set_body_json(json!({"Code": 8002})),
        }
    }
}

async fn server_with(two_factor: bool, password_mode: u8) -> MockServer {
    let wire = MockServer::start().await;
    let verifier = RPGPVerifier::default();
    let credentials: SRPVerifierB64 =
        SRPAuth::generate_verifier(&verifier, PASSWORD, None, MODULUS)
            .unwrap()
            .into();
    let client_verifier = ServerClientVerifier::try_from(&credentials).unwrap();
    let mut server =
        ServerInteraction::new_with_modulus_extractor(&verifier, MODULUS, &client_verifier)
            .unwrap();
    let challenge = server.generate_challenge();
    Mock::given(method("POST"))
        .and(path("/auth/v4/info"))
        .and(header("x-pm-appversion", APP_VERSION))
        .and(body_json(json!({"Username": USER})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "Code": 1000,
            "Version": 4,
            "Salt": credentials.salt,
            "Modulus": MODULUS,
            "ServerEphemeral": challenge.encode_b64(),
            "SRPSession": "local-exchange"
        })))
        .mount(&wire)
        .await;
    Mock::given(method("POST"))
        .and(path("/auth/v4"))
        .respond_with(Authenticate {
            server: Arc::new(Mutex::new(server)),
            two_factor,
            password_mode,
        })
        .mount(&wire)
        .await;
    for (endpoint, body) in [
        (
            "/core/v4/users",
            json!({"Code": 1000, "User": {"Keys": [{
                "ID": "primary", "Active": 1, "Primary": 1, "Version": 4, "PrivateKey": "fixture"
            }]}}),
        ),
        (
            "/core/v4/keys/salts",
            json!({"Code": 1000, "KeySalts": [{
                "ID": "primary", "KeySalt": "AAAAAAAAAAAAAAAAAAAAAA=="
            }]}),
        ),
    ] {
        Mock::given(method("GET"))
            .and(path(endpoint))
            .and(header("x-pm-uid", "local-test-uid"))
            .and(header("authorization", "Bearer local-access"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&wire)
            .await;
    }
    Mock::given(path("/auth/v4/2fa"))
        .and(header("authorization", "Bearer local-access"))
        .and(body_json(json!({"TwoFactorCode": "012345"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"Code": 1000})))
        .mount(&wire)
        .await;
    Mock::given(path("/auth/v4/2fa"))
        .respond_with(ResponseTemplate::new(422).set_body_json(json!({"Code": 8002})))
        .mount(&wire)
        .await;
    wire
}

/// What signing in led to.
struct SignIn {
    session: Option<Session>,
    error: Option<Error>,
    prompts: Vec<&'static str>,
    codes_sent: usize,
}

impl SignIn {
    fn session(&self) -> &Session {
        self.session.as_ref().expect("sign-in failed")
    }

    fn has_a_cache_key(&self) -> bool {
        self.session().cache_key != EMPTY_CACHE_KEY
    }
}

/// Sign in, answering any question with `answer` or cancelling without one.
async fn attempt(server: &MockServer, password: &str, answer: Option<&str>) -> SignIn {
    let mut prompts = Vec::new();
    let result = login_at(fake_api(server), USER, password, |prompt| {
        prompts.push(match prompt {
            LoginPrompt::TwoFactorCode => "two-factor code",
            LoginPrompt::MailboxPassword => "mailbox password",
        });
        answer
            .map(|answer| answer.to_owned().into())
            .ok_or(Error::SignInCancelled)
    })
    .await;
    let codes_sent = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|request| request.url.path() == "/auth/v4/2fa")
        .count();
    let (session, error) = match result {
        Ok(session) => (Some(session), None),
        Err(error) => (None, Some(error)),
    };
    SignIn {
        session,
        error,
        prompts,
        codes_sent,
    }
}

async fn sign_in(two_factor: bool, mode: u8, password: &str, answer: Option<&str>) -> SignIn {
    let server = server_with(two_factor, mode).await;
    attempt(&server, password, answer).await
}

async fn sign_in_needing_human_verification() -> SignIn {
    let server = MockServer::start().await;
    Mock::given(path("/auth/v4/info"))
        .respond_with(ResponseTemplate::new(422).set_body_json(json!({"Code": 9001})))
        .mount(&server)
        .await;
    attempt(&server, PASSWORD, None).await
}

/// The secret which opens the account keys, for the password protecting them.
fn derived_from(password: &str) -> Vec<u8> {
    let salt: KeySalt = from_value(json!("AAAAAAAAAAAAAAAAAAAAAA==")).unwrap();
    let secret = salt
        .salted_key_passphrase(&new_srp_provider(), password.as_bytes())
        .unwrap();
    secret.as_bytes().to_vec()
}

fn fixture_session() -> Session {
    Session {
        uid: "local-test-uid".into(),
        access_token: "local-access".into(),
        refresh_token: "local-refresh".into(),
        key_password: vec![7; 31],
        cache_key: [15; 32],
    }
}

/// A keyring which fails the saves it is told to.
#[derive(Default)]
struct Keyring {
    failures: Mutex<VecDeque<bool>>,
    saved: Mutex<Vec<String>>,
}

impl Persist for Keyring {
    fn persist(&self, session: &Session) -> Result<(), Error> {
        if self
            .failures
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_default()
        {
            return Err(Error::Keyring(KeyringError::NoEntry));
        }
        self.saved
            .lock()
            .unwrap()
            .push(session.refresh_token.clone());
        Ok(())
    }
}

fn keyring(failures: &[bool]) -> Arc<Keyring> {
    Arc::new(Keyring {
        failures: Mutex::new(failures.iter().copied().collect()),
        ..Keyring::default()
    })
}

fn saving_to(server: &MockServer, keyring: &Arc<Keyring>) -> SessionManager {
    let store: Arc<dyn Persist> = keyring.clone();
    SessionManager::with_persistence(fake_api(server), fixture_session(), Some(store))
}

async fn rotate(server: &MockServer, number: u8) {
    Mock::given(path("/auth/v4/refresh"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "Code": 1000,
            "AccessToken": format!("access-{number}"),
            "RefreshToken": format!("refresh-{number}"),
        })))
        .up_to_n_times(1)
        .expect(1)
        .mount(server)
        .await;
}

fn rejection(status: u16, code: u32) -> ResponseTemplate {
    ResponseTemplate::new(status).set_body_json(json!({"Code": code}))
}

async fn refresh_answered_with(response: ResponseTemplate) -> Result<(), Error> {
    let wire = MockServer::start().await;
    Mock::given(path("/auth/v4/refresh"))
        .respond_with(response)
        .mount(&wire)
        .await;
    let session = fixture_session();
    let manager = SessionManager::with_base_url(
        http_client().unwrap(),
        fake_api(&wire).base,
        session.clone(),
        None,
    );
    manager.refresh(&session).await.map(|_| ())
}

/// What a refresh did to the keyring.
struct Refresh {
    result: Result<(), Error>,
    saved: Vec<String>,
    requests: usize,
}

/// Refresh once, and give a successful refresh time to reach the keyring.
async fn refresh_with_keyring(failures: &[bool]) -> Refresh {
    let wire = MockServer::start().await;
    Mock::given(path("/auth/v4/refresh"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "Code": 1000, "AccessToken": "access-1", "RefreshToken": "refresh-1"
        })))
        .mount(&wire)
        .await;
    let keyring = keyring(failures);
    let result = saving_to(&wire, &keyring)
        .refresh(&fixture_session())
        .await
        .map(|_| ());
    if result.is_ok() {
        let saved = || keyring.saved.lock().unwrap().last().cloned();
        let _ = timeout(Duration::from_secs(20), async {
            while saved().as_deref() != Some("refresh-1") {
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
    }
    let requests = wire.received_requests().await.unwrap().len();
    let saved = keyring.saved.lock().unwrap().clone();
    Refresh {
        result,
        saved,
        requests,
    }
}

/// Refresh twice while the first save is still waiting, and report what stays.
async fn saved_after_two_refreshes() -> Option<String> {
    let wire = MockServer::start().await;
    rotate(&wire, 1).await;
    rotate(&wire, 2).await;
    let keyring = keyring(&[false, true]);
    let manager = saving_to(&wire, &keyring);
    let first = manager.refresh(&fixture_session()).await.unwrap();
    manager.refresh(&first).await.unwrap();
    sleep(Duration::from_millis(1500)).await;
    keyring.saved.lock().unwrap().last().cloned()
}

/// What two requests made at once with an expired token got.
struct Simultaneous {
    statuses: (u16, u16),
    refreshes: usize,
    refresh_token: String,
}

async fn simultaneous_requests() -> Simultaneous {
    let wire = MockServer::start().await;
    Mock::given(path("/account-data"))
        .and(header("x-pm-uid", "local-test-uid"))
        .and(header("authorization", "Bearer local-access"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&wire)
        .await;
    Mock::given(path("/auth/v4/refresh"))
        .and(header("x-pm-appversion", APP_VERSION))
        .and(body_json(json!({
            "RefreshToken": "local-refresh", "RedirectURI": "https://proton.me",
            "ResponseType": "token", "GrantType": "refresh_token"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "Code": 1000, "AccessToken": "rotated-access", "RefreshToken": "rotated-refresh"
        })))
        .mount(&wire)
        .await;
    Mock::given(path("/account-data"))
        .and(header("authorization", "Bearer rotated-access"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&wire)
        .await;

    let api = fake_api(&wire);
    let manager = SessionManager::with_base_url(
        api.client.clone(),
        api.base.clone(),
        fixture_session(),
        None,
    );
    let request = api.client.get(api.url("account-data"));
    let (first, second) = try_join!(
        manager.send(request.try_clone().unwrap()),
        manager.send(request)
    )
    .unwrap();
    let refreshes = wire
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|request| request.url.path() == "/auth/v4/refresh")
        .count();
    Simultaneous {
        statuses: (first.status().as_u16(), second.status().as_u16()),
        refreshes,
        refresh_token: manager.session().await.refresh_token.clone(),
    }
}

lets_expect! { #tokio_test
    expect(sign_in(two_factor, mode, password, answer).await) as signing_in {
        let two_factor = false;
        let mode = 1;
        let password = PASSWORD;
        let answer = None;

        to open_a_session {
            have(session().uid.as_str()) equal("local-test-uid"),
            have(session().key_password.clone()) equal(derived_from(PASSWORD)),
            have(has_a_cache_key()) be_true,
            have(prompts) equal(Vec::<&str>::new())
        }

        when(password = "wrong") as the_password_is_wrong {
            to be_rejected { have(error) match_pattern!(Some(Error::LoginRejected)) }
        }

        when(two_factor = true) as a_second_factor_is_needed {
            when(answer = Some("012345")) as the_code_is_right {
                to open_a_session_after_sending_the_code {
                    have(session().uid.as_str()) equal("local-test-uid"),
                    have(prompts) equal(vec!["two-factor code"]),
                    have(codes_sent) equal(1)
                }
            }

            when(answer = Some("000000")) as the_code_is_wrong {
                to be_rejected { have(error) match_pattern!(Some(Error::SecondFactorRejected)) }
            }

            when no_code_is_given {
                to stop_without_sending_one {
                    have(error) match_pattern!(Some(Error::SignInCancelled)),
                    have(codes_sent) equal(0)
                }
            }
        }

        when(mode = 2) as there_is_a_mailbox_password {
            when(answer = Some("another password")) as it_is_given {
                to derive_the_key_password_from_it {
                    have(session().key_password.clone()) equal(derived_from("another password")),
                    have(prompts) equal(vec!["mailbox password"])
                }
            }

            when it_is_not_given {
                to stop { have(error) match_pattern!(Some(Error::SignInCancelled)) }
            }
        }

        when(mode = 3) as the_password_mode_is_unknown {
            to be_unsupported { have(error) match_pattern!(Some(Error::UnsupportedSignIn)) }
        }
    }

    expect(sign_in_needing_human_verification().await) as signing_in_when_proton_wants_a_human {
        to report_it { have(error) match_pattern!(Some(Error::HumanVerification)) }
    }

    expect(refresh_answered_with(response).await) as refreshing {
        let response = rejection(status, code);
        let code = 2000;

        when(status = 400) as the_request_is_bad to match_pattern!(Err(Error::SessionExpired))
        when(status = 401) as it_is_unauthorised to match_pattern!(Err(Error::SessionExpired))
        when(status = 403) as it_is_forbidden to match_pattern!(Err(Error::SessionExpired))
        when(status = 422) as it_cannot_be_processed to match_pattern!(Err(Error::SessionExpired))
        when(status = 422, code = 10013) as the_token_is_rejected to match_pattern!(Err(Error::SessionExpired))
        when(status = 429) as there_are_too_many_requests to match_pattern!(Err(Error::Rejected { .. }))
        when(status = 500) as the_server_fails to match_pattern!(Err(Error::Rejected { .. }))
    }

    expect(refresh_answered_with(ResponseTemplate::new(400).set_body_string("no")).await) as an_unreadable_rejection {
        to match_pattern!(Err(Error::SessionExpired))
    }

    expect(refresh_with_keyring(failures).await) as refreshing_with_a_keyring {
        let failures: &[bool] = &[];

        to save_the_new_session {
            have(result) match_pattern!(Ok(())),
            have(saved.last().map(String::as_str)) equal(Some("refresh-1"))
        }

        when(failures: &[bool] = &[true]) as the_keyring_is_locked {
            to keep_the_saved_token_valid {
                have(result) match_pattern!(Err(Error::Keyring(_))),
                have(requests) equal(0)
            }
        }

        when(failures: &[bool] = &[false, true, true]) as the_keyring_locks_during_the_refresh {
            to save_the_new_session_later {
                have(result) match_pattern!(Ok(())),
                have(saved.last().map(String::as_str)) equal(Some("refresh-1"))
            }
        }
    }

    expect(saved_after_two_refreshes().await) as a_save_which_is_still_waiting {
        to never_replace_a_newer_session { equal(Some("refresh-2".to_owned())) }
    }

    expect(simultaneous_requests().await) as requests_made_at_once_with_an_expired_token {
        to share_one_refresh {
            have(statuses) equal((200, 200)),
            have(refreshes) equal(1),
            have(refresh_token.as_str()) equal("rotated-refresh")
        }
    }

    story session_can_be_saved_read_and_removed_from_the_credential_store {
        let entry = Entry::new_with_credential(Box::new(mock::MockCredential::default()));
        let session = fixture_session();
        // The mock backend makes each constructed entry independent. Exercise
        // the exact serialization passed to Secret Service using the same entry.
        let value = to_vec(&session).unwrap();
        entry.set_secret(&value).unwrap();
        let restored: Session = from_slice(&entry.get_secret().unwrap()).unwrap();

        expect(restored.access_token.as_str()) to equal("local-access")
        expect(restored.refresh_token.as_str()) to equal("local-refresh")
        expect(restored.key_password.as_slice()) to equal(KEY_PASSWORD.as_slice())
        expect(restored.cache_key()) to equal(&CACHE_KEY)
        expect(entry.delete_credential()) to be_ok
        expect(entry.get_secret()) to be_err
    }
}

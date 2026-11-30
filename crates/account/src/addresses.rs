use std::time::{Duration, Instant};

use proton_crypto_account::keys::{AddressKeys, LockedKey, UserKeys};
use proton_crypto_account::proton_crypto::crypto::{DataEncoding, PGPProviderSync};
use proton_crypto_account::proton_crypto::new_pgp_provider;
use proton_crypto_account::salts::KeySecret;
use serde::Deserialize;
use tokio::task::spawn_blocking;
use tokio::try_join;
use zeroize::Zeroizing;

use crate::Error;
use crate::api::decode;
use crate::session::{ReadKeys, SessionManager, UserReply};

/// How long other people's public keys are reused, as in Proton's own library.
const PUBLIC_KEY_LIFETIME: Duration = Duration::from_secs(30 * 60);
const NOT_COMPROMISED: u32 = 1;
const ADDRESS_MISSING: u32 = 33_102;
const EXTERNAL_DOMAIN: u32 = 33_103;

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AddressReply {
    addresses: Vec<LockedAddress>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct LockedAddress {
    #[serde(rename = "ID")]
    id: String,
    email: String,
    order: i32,
    status: i32,
    keys: Vec<LockedKey>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct PublicKeyReply {
    address: PublicKeyList,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct PublicKeyList {
    keys: Vec<PublicKeyEntry>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct PublicKeyEntry {
    flags: u32,
    public_key: String,
}

pub struct Address {
    pub id: String,
    pub email: String,
    pub order: i32,
    pub status: i32,
    pub primary_key_index: usize,
    pub keys: Vec<AddressKey>,
}

pub struct AddressKey {
    pub id: String,
    pub active: bool,
    pub allow_encryption: bool,
    pub allow_verification: bool,
    pub private_key: Zeroizing<Vec<u8>>,
    pub public_key: Vec<u8>,
}

/// The account's addresses with their unlocked keys.
///
/// The Drive library asks for these to decrypt names and files.
pub struct Addresses(Vec<Address>);

impl Addresses {
    pub fn new(addresses: Vec<Address>) -> Self {
        Self(addresses)
    }

    pub fn default_address(&self) -> Result<&Address, Error> {
        self.0
            .iter()
            .find(|address| address.status == 1)
            .ok_or(Error::AddressKeys)
    }

    pub fn by_id(&self, id: &str) -> Result<&Address, Error> {
        self.0
            .iter()
            .find(|address| address.id == id)
            .ok_or(Error::AddressKeys)
    }

    pub fn by_email(&self, email: &str) -> Option<&Address> {
        self.0
            .iter()
            .find(|address| address.email.eq_ignore_ascii_case(email))
    }
}

impl SessionManager {
    pub async fn addresses(&self) -> Result<Addresses, Error> {
        let users_request = self.api.client.get(self.api.url("core/v4/users"));
        let addresses_request = self.api.client.get(self.api.url("core/v4/addresses"));
        let (user, addresses) = try_join!(self.send(users_request), self.send(addresses_request))?;
        let user: UserReply = decode(user).await?;
        let addresses: AddressReply = decode(addresses).await?;
        let key_secret = KeySecret::new(self.session().await.key_password().to_vec());
        spawn_blocking(move || unlock(user.user.keys, addresses.addresses, key_secret)).await?
    }

    /// The keys which may verify another person's signatures.
    ///
    /// Files added by someone else to a shared folder are signed by them, and a
    /// download is refused unless the signature can be checked.
    ///
    /// An address unknown to Proton has no keys. Answers are reused for a while,
    /// because the Drive library asks again for every entry. Simultaneous
    /// questions about one address share one request, and do not delay answers
    /// about others.
    pub async fn public_keys(&self, email: &str) -> Result<Vec<Vec<u8>>, Error> {
        let email = email.to_lowercase();
        let slot = self
            .state
            .public_keys
            .lock()
            .await
            .entry(email.clone())
            .or_default()
            .clone();
        let mut slot = slot.lock().await;
        if let Some(read) = slot.as_ref()
            && read.at.elapsed() < PUBLIC_KEY_LIFETIME
        {
            return Ok(read.keys.clone());
        }
        let keys = self.read_public_keys(&email).await?;
        *slot = Some(ReadKeys {
            at: Instant::now(),
            keys: keys.clone(),
        });
        Ok(keys)
    }

    async fn read_public_keys(&self, email: &str) -> Result<Vec<Vec<u8>>, Error> {
        let request = self
            .api
            .client
            .get(self.api.url("core/v4/keys/all"))
            .query(&[("InternalOnly", "1"), ("Email", email)]);
        match decode::<PublicKeyReply>(self.send(request).await?).await {
            Err(Error::Rejected {
                code: ADDRESS_MISSING | EXTERNAL_DOMAIN,
                ..
            }) => Ok(Vec::new()),
            reply => {
                let keys = reply?.address.keys;
                spawn_blocking(move || usable_public_keys(keys)).await?
            }
        }
    }
}

fn usable_public_keys(keys: Vec<PublicKeyEntry>) -> Result<Vec<Vec<u8>>, Error> {
    let crypto = new_pgp_provider();
    keys.into_iter()
        .filter(|key| key.flags & NOT_COMPROMISED != 0)
        .map(|key| {
            let key = crypto
                .public_key_import(key.public_key.as_bytes(), DataEncoding::Armor)
                .map_err(|_| Error::PublicKey)?;
            crypto
                .public_key_export(&key, DataEncoding::Bytes)
                .map(|bytes| bytes.as_ref().to_vec())
                .map_err(|_| Error::PublicKey)
        })
        .collect()
}

fn unlock(
    user_keys: Vec<LockedKey>,
    addresses: Vec<LockedAddress>,
    secret: KeySecret,
) -> Result<Addresses, Error> {
    let crypto = new_pgp_provider();
    let users = UserKeys::new(user_keys)
        .unlock(&crypto, &secret)
        .unlocked_keys;
    if users.is_empty() {
        return Err(Error::AddressKeys);
    }
    let mut unlocked_addresses = Vec::new();
    for address in addresses {
        let locked = AddressKeys(address.keys);
        let mut keys = locked.unlock(&crypto, &users, Some(&secret)).unlocked_keys;
        keys.retain(|key| !key.is_v6);
        let active: Vec<bool> = keys
            .iter()
            .map(|key| {
                locked
                    .0
                    .iter()
                    .any(|locked_key| locked_key.id == key.id && locked_key.active)
            })
            .collect();
        // Should the primary key be unusable, another active one still reads.
        let Some(primary_key_index) = (0..keys.len())
            .find(|&index| active[index] && keys[index].primary)
            .or_else(|| active.iter().position(|&active| active))
        else {
            continue;
        };
        let mut exported = Vec::new();
        for (key, active) in keys.iter().zip(active) {
            let private = crypto
                .private_key_export_unlocked(&key.private_key, DataEncoding::Bytes)
                .map_err(|_| Error::ExportKey)?;
            let public = crypto
                .public_key_export(&key.public_key, DataEncoding::Bytes)
                .map_err(|_| Error::ExportKey)?;
            exported.push(AddressKey {
                id: key.id.0.clone(),
                active,
                allow_encryption: !key.flags.is_obsolete() && !key.flags.is_compromised(),
                allow_verification: !key.flags.is_compromised(),
                private_key: Zeroizing::new(private.as_ref().to_vec()),
                public_key: public.as_ref().to_vec(),
            });
        }
        unlocked_addresses.push(Address {
            id: address.id,
            email: address.email,
            order: address.order,
            status: address.status,
            primary_key_index,
            keys: exported,
        });
    }
    unlocked_addresses.sort_by_key(|address| address.order);
    let addresses = Addresses(unlocked_addresses);
    addresses.default_address()?;
    Ok(addresses)
}

#[cfg(test)]
mod tests;

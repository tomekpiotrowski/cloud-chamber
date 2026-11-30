use std::time::Duration;

use lets_expect::lets_expect;
use proton_crypto_account::keys::{KeyId, LocalAddressKey, LocalUserKey};
use proton_crypto_account::proton_crypto::crypto::{
    DataEncoding, KeyGeneratorAlgorithm, PGPProviderSync,
};
use proton_crypto_account::proton_crypto::new_pgp_provider;
use proton_crypto_account::salts::KeySecret;
use reqwest::Url;
use serde_json::{Value, from_value, json};
use tokio::time::{sleep, timeout};
use tokio::{spawn, try_join};
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::{AddressKey, Error};
use crate::{Session, SessionManager, http_client};

const KEY_PASSWORD: [u8; 31] = [b'k'; 31];
const NOT_COMPROMISED_NOT_OBSOLETE: u32 = 3;
const OTHER: &str = "other+tag@proton.me";

#[derive(Clone, Copy)]
enum Locking {
    /// Locked with a token which the user key opens, as current accounts do.
    UserKey,
    /// Locked directly with the key password, as old accounts do.
    KeyPassword,
    /// Locked with a password which is not known.
    Unknown,
}

#[derive(Clone, Copy)]
struct Key {
    id: &'static str,
    primary: bool,
    active: bool,
    flags: u32,
    locking: Locking,
}

const fn key(id: &'static str, primary: bool) -> Key {
    Key {
        id,
        primary,
        active: true,
        flags: NOT_COMPROMISED_NOT_OBSOLETE,
        locking: Locking::UserKey,
    }
}

struct Address {
    id: &'static str,
    order: i32,
    status: i32,
    keys: Vec<Key>,
}

fn address(keys: Vec<Key>) -> Address {
    Address {
        id: "address",
        order: 1,
        status: 1,
        keys,
    }
}

fn secret(bytes: &[u8]) -> KeySecret {
    KeySecret::new(bytes.to_vec())
}

/// A user key, and addresses with keys which belong to it.
fn account(addresses: &[Address]) -> (Value, Value) {
    let crypto = new_pgp_provider();
    let password = secret(&KEY_PASSWORD);
    let algorithm = KeyGeneratorAlgorithm::default;
    let user = LocalUserKey::generate(&crypto, algorithm(), &password).unwrap();
    let unlocked = user
        .unlock_and_assign_key_id(&crypto, KeyId::from("user"), &password)
        .unwrap();
    let addresses: Vec<Value> = addresses
        .iter()
        .map(|address| {
            let keys: Vec<Value> = address
                .keys
                .iter()
                .map(|key| {
                    let (private_key, token, signature) = match key.locking {
                        Locking::UserKey => {
                            let generated = LocalAddressKey::generate(
                                &crypto,
                                "me@proton.me",
                                algorithm(),
                                key.flags.into(),
                                key.primary,
                                &unlocked,
                            )
                            .unwrap();
                            (generated.private_key, generated.token, generated.signature)
                        }
                        Locking::KeyPassword | Locking::Unknown => {
                            let lock = match key.locking {
                                Locking::Unknown => secret(b"another password"),
                                _ => secret(&KEY_PASSWORD),
                            };
                            let generated =
                                LocalUserKey::generate(&crypto, algorithm(), &lock).unwrap();
                            (generated.private_key, None, None)
                        }
                    };
                    json!({
                        "ID": key.id,
                        "Version": 3,
                        "PrivateKey": private_key,
                        "Token": token,
                        "Signature": signature,
                        "Primary": u8::from(key.primary),
                        "Active": u8::from(key.active),
                        "Flags": key.flags,
                    })
                })
                .collect();
            json!({
                "ID": address.id,
                "Email": format!("{}@proton.me", address.id),
                "Order": address.order,
                "Status": address.status,
                "Keys": keys,
            })
        })
        .collect();
    let users = json!({"Code": 1000, "User": {"Keys": [{
        "ID": "user", "Version": 3, "PrivateKey": user.private_key, "Primary": 1, "Active": 1,
    }]}});
    (users, json!({"Code": 1000, "Addresses": addresses}))
}

fn manager(server: &MockServer, key_password: &[u8]) -> SessionManager {
    let session: Session = from_value(json!({
        "uid": "uid",
        "access_token": "access",
        "refresh_token": "refresh",
        "key_password": key_password,
        "cache_key": vec![0; 32],
    }))
    .unwrap();
    let base = Url::parse(&server.uri()).unwrap();
    SessionManager::with_base_url(http_client().unwrap(), base, session, None)
}

async fn serve(server: &MockServer, endpoint: &str, body: Value) {
    Mock::given(path(endpoint))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
}

/// What unlocking an account made available.
#[derive(Debug)]
struct Unlocked {
    default: String,
    /// The addresses which can be found by ID.
    by_id: Vec<&'static str>,
    /// The addresses which can be found by email, written in capitals.
    by_email: Vec<&'static str>,
    /// The default address's keys.
    keys: Vec<String>,
    primary: String,
    active: Vec<bool>,
    /// Whether each key may encrypt and may verify signatures.
    allowed: Vec<(bool, bool)>,
    /// Whether each private key opens without a password and fits its public key.
    exports_match: bool,
}

fn fits(key: &AddressKey) -> bool {
    let crypto = new_pgp_provider();
    let private = crypto
        .private_key_import_unlocked(key.private_key.as_slice(), DataEncoding::Bytes)
        .unwrap();
    let public = crypto.private_key_to_public_key(&private).unwrap();
    let public = crypto
        .public_key_export(&public, DataEncoding::Bytes)
        .unwrap();
    public.as_ref() == key.public_key.as_slice()
}

async fn unlock(addresses: Vec<Address>, key_password: &[u8]) -> Result<Unlocked, Error> {
    let server = MockServer::start().await;
    let (users, listed) = account(&addresses);
    serve(&server, "/core/v4/users", users).await;
    serve(&server, "/core/v4/addresses", listed).await;
    let unlocked = manager(&server, key_password).addresses().await?;
    let default = unlocked.default_address()?;
    let keys: Vec<String> = default.keys.iter().map(|key| key.id.clone()).collect();
    let ids = || addresses.iter().map(|address| address.id);
    Ok(Unlocked {
        default: default.id.clone(),
        by_id: ids().filter(|id| unlocked.by_id(id).is_ok()).collect(),
        by_email: ids()
            .filter(|id| {
                let email = format!("{id}@proton.me").to_uppercase();
                unlocked.by_email(&email).is_some()
            })
            .collect(),
        primary: keys[default.primary_key_index].clone(),
        keys,
        active: default.keys.iter().map(|key| key.active).collect(),
        allowed: default
            .keys
            .iter()
            .map(|key| (key.allow_encryption, key.allow_verification))
            .collect(),
        exports_match: default.keys.iter().all(fits),
    })
}

fn inactive(id: &'static str, primary: bool) -> Key {
    Key {
        active: false,
        ..key(id, primary)
    }
}

fn locked_with(locking: Locking, id: &'static str, primary: bool) -> Key {
    Key {
        locking,
        ..key(id, primary)
    }
}

fn with_flags(flags: u32, id: &'static str) -> Key {
    Key {
        flags,
        ..key(id, false)
    }
}

fn named(id: &'static str, order: i32, status: i32, key: Key) -> Address {
    Address {
        id,
        order,
        status,
        keys: vec![key],
    }
}

fn ids(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

/// An armored public key, and the same key as the library receives it.
struct PublicKeyPair {
    armored: String,
    bytes: Vec<u8>,
}

fn public_key() -> PublicKeyPair {
    let crypto = new_pgp_provider();
    let password = secret(&KEY_PASSWORD);
    let generated =
        LocalUserKey::generate(&crypto, KeyGeneratorAlgorithm::default(), &password).unwrap();
    let unlocked = generated
        .unlock_and_assign_key_id(&crypto, KeyId::from("other"), &password)
        .unwrap();
    let export = |encoding| {
        let bytes = crypto
            .public_key_export(&unlocked.public_key, encoding)
            .unwrap();
        bytes.as_ref().to_vec()
    };
    PublicKeyPair {
        armored: String::from_utf8(export(DataEncoding::Armor)).unwrap(),
        bytes: export(DataEncoding::Bytes),
    }
}

async fn lookup(server: &MockServer, response: ResponseTemplate) {
    Mock::given(method("GET"))
        .and(path("/core/v4/keys/all"))
        .and(query_param("InternalOnly", "1"))
        .and(query_param("Email", OTHER))
        .respond_with(response)
        .mount(server)
        .await;
}

fn found(keys: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({"Code": 1000, "Address": {"Keys": keys}}))
}

/// Proton's list of an address's keys, each with its flags.
fn listing(keys: &[(u32, &str)]) -> ResponseTemplate {
    let keys: Vec<Value> = keys
        .iter()
        .map(|(flags, key)| json!({"Flags": flags, "PublicKey": key}))
        .collect();
    found(json!(keys))
}

fn rejected(code: u32) -> ResponseTemplate {
    ResponseTemplate::new(422).set_body_json(json!({"Code": code}))
}

/// What two lookups of one address led to.
struct Twice {
    answers: Vec<Result<Vec<Vec<u8>>, Error>>,
    requests: usize,
}

impl Twice {
    fn keys(&self) -> Vec<Vec<Vec<u8>>> {
        self.answers
            .iter()
            .map(|answer| answer.as_ref().expect("the lookup failed").clone())
            .collect()
    }

    fn failures(&self) -> usize {
        self.answers.iter().filter(|answer| answer.is_err()).count()
    }
}

fn unreadable_key(answer: &Result<Vec<Vec<u8>>, Error>) -> bool {
    matches!(answer, Err(Error::PublicKey))
}

/// Look an address up twice, writing it differently the second time.
async fn look_up_twice(response: ResponseTemplate) -> Twice {
    let server = MockServer::start().await;
    lookup(&server, response).await;
    let manager = manager(&server, &KEY_PASSWORD);
    let answers = vec![
        manager.public_keys(OTHER).await,
        manager.public_keys(&OTHER.to_uppercase()).await,
    ];
    let requests = server.received_requests().await.unwrap().len();
    Twice { answers, requests }
}

/// How many requests two lookups made at the same moment cause.
async fn simultaneous_lookups() -> usize {
    let server = MockServer::start().await;
    lookup(&server, listing(&[]).set_delay(Duration::from_millis(100))).await;
    let manager = manager(&server, &KEY_PASSWORD);
    try_join!(manager.public_keys(OTHER), manager.public_keys(OTHER)).unwrap();
    server.received_requests().await.unwrap().len()
}

/// Whether a known address, and then a new one, are answered while Proton is
/// slow to answer about a third.
async fn answered_beside_a_slow_lookup() -> (bool, bool) {
    let server = MockServer::start().await;
    let slow = listing(&[]).set_delay(Duration::from_secs(30));
    Mock::given(query_param("Email", "slow@proton.me"))
        .respond_with(slow)
        .mount(&server)
        .await;
    Mock::given(path("/core/v4/keys/all"))
        .respond_with(listing(&[]))
        .mount(&server)
        .await;
    let manager = manager(&server, &KEY_PASSWORD);
    manager.public_keys("known@proton.me").await.unwrap();
    let waiting = manager.clone();
    let pending = spawn(async move { waiting.public_keys("slow@proton.me").await });
    let patience = Duration::from_secs(5);
    timeout(patience, async {
        while server.received_requests().await.unwrap().len() < 2 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the slow lookup was never sent");
    let known = timeout(patience, manager.public_keys("known@proton.me")).await;
    let new = timeout(patience, manager.public_keys("new@proton.me")).await;
    pending.abort();
    (matches!(known, Ok(Ok(_))), matches!(new, Ok(Ok(_))))
}

lets_expect! { #tokio_test
    expect(unlock(addresses, &KEY_PASSWORD).await.expect("unlocking failed")) as an_unlocked_account {
        when an_address_has_keys {
            let addresses = Vec::from([address(keys)]);

            when one_key_is_primary {
                let keys = Vec::from([key("old", false), key("new", true)]);

                to use_it {
                    have(keys.clone()) equal(ids(&["old", "new"])),
                    have(primary.as_str()) equal("new"),
                    have(exports_match) be_true
                }
            }

            when the_primary_key_is_inactive {
                let keys = Vec::from([inactive("inactive", true), key("active", false)]);

                to use_an_active_one {
                    have(primary.as_str()) equal("active"),
                    have(active.clone()) equal(vec![false, true])
                }
            }

            when the_primary_key_cannot_be_unlocked {
                let keys = Vec::from([
                    locked_with(Locking::Unknown, "broken", true),
                    key("other", false),
                ]);

                to use_an_active_one {
                    have(keys.clone()) equal(ids(&["other"])),
                    have(primary.as_str()) equal("other")
                }
            }

            when a_key_uses_the_key_password_directly {
                let keys = Vec::from([locked_with(Locking::KeyPassword, "legacy", true)]);

                to unlock_it { have(primary.as_str()) equal("legacy") }
            }

            when some_keys_are_obsolete_or_compromised {
                let keys = Vec::from([
                    key("good", true),
                    with_flags(1, "obsolete"),
                    with_flags(2, "compromised"),
                ]);

                to limit_what_they_may_do {
                    have(allowed.clone()) equal(vec![(true, true), (false, true), (false, false)])
                }
            }
        }

        when an_address_has_no_active_key {
            let addresses = Vec::from([
                named("without", 0, 1, inactive("inactive", true)),
                address(Vec::from([key("key", true)])),
            ]);

            to skip_it {
                have(by_id.clone()) equal(vec!["address"]),
                have(default.as_str()) equal("address")
            }
        }

        when there_are_several_addresses {
            let addresses = Vec::from([
                named("later", 3, 1, key("later", true)),
                named("disabled", 1, 0, key("disabled", true)),
                named("first", 2, 1, key("first", true)),
            ]);

            to default_to_the_first_enabled_one {
                have(default.as_str()) equal("first"),
                have(by_email.clone()) equal(vec!["later", "disabled", "first"])
            }
        }
    }

    expect(unlock(addresses, key_password).await) as a_failed_unlock {
        when the_key_password_is_wrong {
            let addresses = Vec::from([address(Vec::from([key("key", true)]))]);
            let key_password: &[u8] = "wrong".as_bytes();

            to match_pattern!(Err(Error::AddressKeys))
        }

        when no_address_is_enabled {
            let addresses = Vec::from([named("disabled", 1, 0, key("key", true))]);
            let key_password: &[u8] = &KEY_PASSWORD;

            to match_pattern!(Err(Error::AddressKeys))
        }
    }

    expect(look_up_twice(response).await) as looking_up_another_persons_keys {
        when proton_lists_keys {
            let usable = public_key();
            let compromised = public_key();
            let response = listing(&[(3, &usable.armored), (2, &compromised.armored)]);

            to ask_once_and_leave_out_compromised_ones {
                have(keys()) equal(vec![vec![usable.bytes.clone()]; 2]),
                have(requests) equal(1)
            }
        }

        when proton_does_not_know_the_address {
            let response = rejected(33_102);

            to find_no_keys_and_remember_that {
                have(keys()) equal(vec![Vec::<Vec<u8>>::new(); 2]),
                have(requests) equal(1)
            }
        }

        when the_address_is_outside_proton {
            let response = rejected(33_103);

            to find_no_keys_and_remember_that {
                have(keys()) equal(vec![Vec::<Vec<u8>>::new(); 2]),
                have(requests) equal(1)
            }
        }

        when the_lookup_fails {
            let response = rejected(2000);

            to ask_again {
                have(failures()) equal(2),
                have(requests) equal(2)
            }
        }

        when a_key_is_unreadable {
            let response = listing(&[(3, "not a key")]);

            to refuse_it { have(failures()) equal(2), have(answers.iter().all(unreadable_key)) be_true }
        }
    }

    expect(simultaneous_lookups().await) as lookups_of_one_address_at_once {
        to equal(1)
    }

    expect(answered_beside_a_slow_lookup().await) as other_lookups_during_a_slow_one {
        to equal((true, true))
    }
}

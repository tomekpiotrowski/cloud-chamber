mod addresses;
mod api;
mod session;

pub use addresses::{Address, AddressKey, Addresses};
pub use api::{API_URL, APP_VERSION, add_app_version, http_client, retry_delay};
pub use session::{LoginPrompt, Session, SessionManager, SessionStore, login};

use keyring::Error as KeyringError;
use proton_crypto_account::salts::SaltError;
use proton_srp::SRPError;
use reqwest::{Error as HttpError, StatusCode};
use serde_json::Error as JsonError;
use thiserror::Error;
use tokio::task::JoinError;

#[derive(Debug, Error)]
pub enum Error {
    #[error("Proton account request failed")]
    Network(#[source] HttpError),
    #[error("Proton account request returned HTTP {status} (code {code})")]
    Rejected { status: StatusCode, code: u32 },
    #[error("Proton requires human verification. Sign in through the website or try again later.")]
    HumanVerification,
    #[error("Proton rejected the sign-in details")]
    LoginRejected,
    #[error("Proton rejected the two-factor code")]
    SecondFactorRejected,
    #[error("Proton did not prove its identity during sign-in")]
    InvalidServerProof,
    #[error("Proton returned an unsupported sign-in method")]
    UnsupportedSignIn,
    #[error("sign-in was cancelled")]
    SignInCancelled,
    #[error("the session has expired. Run cloud-chamber login again.")]
    SessionExpired,
    #[error("the account response is missing {0}")]
    Missing(&'static str),
    #[error("the Proton password exchange failed")]
    PasswordExchange(#[from] SRPError),
    #[error("the account key could not be unlocked")]
    KeyPassword(#[from] SaltError),
    #[error("no usable address keys could be unlocked")]
    AddressKeys,
    #[error("an unlocked address key could not be exported")]
    ExportKey,
    #[error("Proton returned an unreadable public key")]
    PublicKey,
    #[error("could not generate a cache encryption key")]
    Random,
    #[error("the secret service could not access the stored session")]
    Keyring(#[from] KeyringError),
    #[error("the stored session is unreadable")]
    StoredSession(#[source] JsonError),
    #[error("the account response is unreadable")]
    AccountResponse(#[source] JsonError),
    #[error("the local account operation could not finish")]
    Worker(#[from] JoinError),
}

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
    #[error("Proton account request returned HTTP {status} (code {code}){}", reason(.message))]
    Rejected {
        status: StatusCode,
        code: u32,
        message: Option<String>,
    },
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

/// Proton's explanation of a rejection, formatted to follow the status and code.
///
/// Without it the user sees only a number and cannot tell, for example, a wrong password from a
/// malformed request.
fn reason(message: &Option<String>) -> String {
    message
        .as_deref()
        .filter(|message| !message.is_empty())
        .map_or_else(String::new, |message| format!(": {message}"))
}

#[cfg(test)]
mod tests {
    use lets_expect::lets_expect;
    use reqwest::StatusCode;

    use super::Error;

    lets_expect! {
        expect(Error::Rejected { status: StatusCode::BAD_REQUEST, code: 2064, message }.to_string()) as a_rejection {
            let message = Some("Invalid section name".to_string());

            to equal("Proton account request returned HTTP 400 Bad Request (code 2064): Invalid section name".to_string())

            when(message = None) as proton_gave_no_reason {
                to equal("Proton account request returned HTTP 400 Bad Request (code 2064)".to_string())
            }

            when(message = Some(String::new())) as the_reason_is_empty {
                to equal("Proton account request returned HTTP 400 Bad Request (code 2064)".to_string())
            }
        }
    }
}

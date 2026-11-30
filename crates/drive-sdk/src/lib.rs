mod bridge;
mod client;
mod host;

#[allow(dead_code, clippy::enum_variant_names, clippy::large_enum_variant)]
mod proto {
    include!(concat!(env!("OUT_DIR"), "/proton.drive.sdk.rs"));
}

pub use bridge::{Bridge, CancellationToken};
pub use client::{DriveClient, DriveEvent, EventKind, Node, NodeKind, Revision};

use account::Error as AccountError;
use prost::{DecodeError, EncodeError};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("the Proton library ran out of request handles")]
    HandleExhausted,
    #[error("the Proton library closed the request before replying")]
    ReplyClosed,
    #[error("the Proton library returned an invalid reply")]
    InvalidReply(#[from] DecodeError),
    #[error("could not encode a reply to the Proton library")]
    EncodeReply(#[from] EncodeError),
    #[error("the Proton library returned an unexpected reply")]
    UnexpectedReply,
    #[error("the Proton library reported {kind}: {message}")]
    Library {
        kind: String,
        message: String,
        code: Option<i64>,
    },
    #[error("the download did not pass verification: {0}")]
    Verification(String),
    #[error("the path cannot be passed to the Proton library")]
    InvalidPath,
    #[error("the Proton library asked for an address outside Proton: {0}")]
    ForeignAddress(String),
    #[error("the request was cancelled")]
    Cancelled,
    #[error(transparent)]
    Account(#[from] AccountError),
}

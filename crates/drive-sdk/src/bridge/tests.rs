use lets_expect::lets_expect;
use prost::Message;
use prost_types::Any;
use tokio::sync::oneshot::{Receiver, channel};

use super::{
    Pending, Reply, next_handle, pending_replies, receive_item, receive_reply, reply_value,
};
use crate::Error;
use crate::proto::response::Result as ResponseResult;
use crate::proto::{Error as SdkError, ErrorDomain, Response};

fn waiting() -> (isize, Receiver<Result<Reply, Error>>) {
    let handle = next_handle().unwrap();
    let (sender, receiver) = channel();
    let pending = Pending {
        sender,
        items: Vec::new(),
        buffer: None,
    };
    pending_replies().insert(handle, pending);
    (handle, receiver)
}

fn value(text: &str) -> Response {
    Response {
        result: Some(ResponseResult::Value(Any {
            type_url: text.into(),
            value: Vec::new(),
        })),
    }
}

fn failure(domain: ErrorDomain) -> Response {
    Response {
        result: Some(ResponseResult::Error(SdkError {
            r#type: Some("Kind".into()),
            message: Some("Message".into()),
            domain: Some(domain.into()),
            primary_code: Some(7),
            ..SdkError::default()
        })),
    }
}

fn deliver(handle: isize, response: &Response) {
    receive_reply(handle, response.encode_to_vec().as_slice().into());
}

/// What one caller received: the value's name and the items before it.
async fn received(reply: Receiver<Result<Reply, Error>>) -> (String, Vec<String>) {
    let reply = reply.await.unwrap().unwrap();
    let value = reply_value(reply.response).unwrap().unwrap();
    let items = reply
        .items
        .into_iter()
        .map(|item| String::from_utf8(item).unwrap())
        .collect();
    (value.type_url, items)
}

/// Answer two waiting calls in the opposite order to the one they were made in.
async fn answered_out_of_order() -> [(String, Vec<String>); 2] {
    let (first, first_reply) = waiting();
    let (second, second_reply) = waiting();
    receive_item(second, "second item".as_bytes().into());
    receive_item(first, "first item".as_bytes().into());
    deliver(second, &value("second"));
    deliver(first, &value("first"));
    [received(first_reply).await, received(second_reply).await]
}

fn expected(name: &str) -> (String, Vec<String>) {
    (name.to_owned(), vec![format!("{name} item")])
}

async fn unreadable_reply() -> Result<(), Error> {
    let (handle, reply) = waiting();
    receive_reply(handle, [u8::MAX].as_slice().into());
    reply.await.unwrap().map(|_| ())
}

/// Whether a reply for an unknown call leaves anything behind.
fn late_reply_is_kept() -> bool {
    let handle = next_handle().unwrap();
    receive_item(handle, "late".as_bytes().into());
    deliver(handle, &value("late"));
    pending_replies().contains_key(&handle)
}

fn details(error: Error) -> Option<(String, String, Option<i64>)> {
    match error {
        Error::Library {
            kind,
            message,
            code,
        } => Some((kind, message, code)),
        _ => None,
    }
}

fn expected_details() -> Option<(String, String, Option<i64>)> {
    Some(("Kind".to_owned(), "Message".to_owned(), Some(7)))
}

lets_expect! { #tokio_test
    expect(answered_out_of_order().await) as replies_arriving_out_of_order {
        to reach_their_own_callers { equal([expected("first"), expected("second")]) }
    }

    expect(unreadable_reply().await) as an_unreadable_reply {
        to match_pattern!(Err(Error::InvalidReply(_)))
    }

    expect(late_reply_is_kept()) as a_reply_nobody_waits_for {
        to be_false
    }

    expect(reply_value(Response { result: None })) as an_empty_reply {
        to match_pattern!(Ok(None))
    }

    expect(reply_value(failure(ErrorDomain::SuccessfulCancellation))) as a_successful_cancellation {
        to match_pattern!(Err(Error::Cancelled))
    }

    expect(details(reply_value(failure(ErrorDomain::Api)).unwrap_err())) as a_library_error {
        to equal(expected_details())
    }

    expect(reply_value(failure(ErrorDomain::Network))) as a_network_error {
        to match_pattern!(Err(Error::Network(_)))
    }
}

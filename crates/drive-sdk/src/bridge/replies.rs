use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use tokio::sync::oneshot::{Receiver, Sender, channel};

use super::next_handle;
use crate::proto::Response;

type Waiting = HashMap<isize, Sender<Response>>;

static WAITING: LazyLock<Mutex<Waiting>> = LazyLock::new(Mutex::default);

/// Stand in for the library while it waits for an answer.
///
/// The library itself would crash on a handle it did not create.
pub(crate) fn expect_reply() -> (isize, Receiver<Response>) {
    let handle = next_handle().unwrap();
    let (sender, receiver) = channel();
    WAITING.lock().unwrap().insert(handle, sender);
    (handle, receiver)
}

pub(super) fn deliver(handle: isize, response: &Response) -> bool {
    let waiting = WAITING.lock().unwrap().remove(&handle);
    waiting.is_some_and(|sender| sender.send(response.clone()).is_ok())
}

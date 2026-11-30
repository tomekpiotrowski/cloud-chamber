use drive_sdk::{Bridge, Error};
use lets_expect::lets_expect;
use tokio::try_join;

/// Create, cancel and free one token.
async fn round_trip() -> Result<(), Error> {
    let bridge = Bridge::new();
    let token = bridge.create_cancellation_token().await?;
    bridge.cancel(&token).await?;
    bridge.free_cancellation_token(token).await
}

/// Use two tokens which were asked for at the same time.
async fn two_at_once() -> Result<(), Error> {
    let bridge = Bridge::new();
    let (first, second) = try_join!(
        bridge.create_cancellation_token(),
        bridge.create_cancellation_token(),
    )?;
    bridge.free_cancellation_token(first).await?;
    bridge.cancel(&second).await?;
    bridge.free_cancellation_token(second).await
}

lets_expect! { #tokio_test
    expect(round_trip().await) as a_cancellation_token {
        to be_ok
    }

    expect(two_at_once().await) as independent_calls {
        to be_ok
    }
}

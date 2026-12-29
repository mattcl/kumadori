use std::{borrow::Cow, time::Duration};

/// A type that can act as a message handler for an [`Actor`](crate::Actor).
///
/// Handlers **should** be infallible as far as the actor process is concerned.
pub trait Handler: Send + Sync {
    type Message: Send;

    /// Handle a message.
    fn handle(&mut self, msg: Self::Message) -> impl Future<Output = HandlerResult> + Send;

    /// A distinguishing name for this handler.
    fn identifier(&self) -> Cow<'static, str>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum HandlerResult {
    /// Indicates that the [`Actor`](crate::Actor) should continue listening for
    /// messages.
    Ok,

    /// Indicates that the [`Actor`](crate::Actor) should terminate in response.
    ///
    /// Remaining messages in the mailbox will still be processed.
    Terminate,

    /// Indicates that the [`Actor`](crate::Actor) should terminate without
    /// processing additional messages in the mailbox.
    TerminateImmediate,
}

/// A [`Handler`] that wraps another [`Handler`] with a fixed timeout.
///
/// The wrapped handler will be cancelled on timeout, so if you need more robust
/// handling of timeouts, you should avoid this type.
pub struct TimeoutHandler<H: Handler> {
    timeout: Duration,
    handler: H,
}

impl<H: Handler> TimeoutHandler<H> {
    pub fn new(handler: H, timeout: Duration) -> Self {
        Self { timeout, handler }
    }
}

impl<H: Handler> Handler for TimeoutHandler<H> {
    type Message = H::Message;

    async fn handle(&mut self, msg: Self::Message) -> HandlerResult {
        match tokio::time::timeout(self.timeout, self.handler.handle(msg)).await {
            Ok(res) => res,
            Err(_) => {
                #[cfg(feature = "tracing")]
                tracing::error!(timeout=?self.timeout, "handler timeout");
                HandlerResult::Ok
            }
        }
    }

    fn identifier(&self) -> Cow<'static, str> {
        self.handler.identifier()
    }
}

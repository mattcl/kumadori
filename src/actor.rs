use std::ops::Deref;

use tokio_util::sync::CancellationToken;

use crate::{Handler, HandlerResult};

/// A generic Actor which receives messages sent to its [`Address`], delegating
/// the handling of those messages to its [`Handler`].
pub struct Actor<H: Handler> {
    mailbox: tokio::sync::mpsc::UnboundedReceiver<<H as Handler>::Message>,
    handler: H,
    cancellation_token: CancellationToken,
}

impl<H: Handler> Actor<H> {
    pub fn new(
        mailbox: tokio::sync::mpsc::UnboundedReceiver<<H as Handler>::Message>,
        handler: H,
        cancellation_token: CancellationToken,
    ) -> Self {
        Self {
            mailbox,
            handler,
            cancellation_token,
        }
    }
}

impl<H: Handler> Actor<H> {
    pub fn identifier(&self) -> std::borrow::Cow<'static, str> {
        self.handler.identifier()
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(skip(self), fields(id)))]
    pub async fn act(&mut self) {
        tracing::Span::current().record("id", self.identifier().as_ref());

        #[cfg(feature = "tracing")]
        tracing::debug!("handling mailbox messages");

        loop {
            tokio::select! {
                rcv = self.mailbox.recv() => {
                    match rcv {
                        Some(msg) => {
                            #[cfg(feature = "tracing")]
                            tracing::trace!("message received");

                            match self.handler.handle(msg).await {
                                HandlerResult::Terminate => {
                                    #[cfg(feature = "tracing")]
                                    tracing::info!("handler terminate received, shutting down");

                                    break;
                                },
                                HandlerResult::TerminateImmediate => {
                                    #[cfg(feature = "tracing")]
                                    tracing::info!("handler immediate terminate received, shutting down without processing the rest of the mailbox");

                                    // for good measure
                                    self.mailbox.close();

                                    // intentional early return
                                    return;
                                },
                                _ => { /* nothing */ }
                            }
                        },
                        None => {
                            #[cfg(feature = "tracing")]
                            tracing::info!("mailbox channel closed, shutting down");

                            // we can't have any more messages, so return early
                            return;
                        }
                    }
                }
                _ = self.cancellation_token.cancelled() => {
                    #[cfg(feature = "tracing")]
                    tracing::info!("cancelled, shutting down");

                    break;
                },
            }
        }

        // close the channel
        self.mailbox.close();

        #[cfg(feature = "tracing")]
        tracing::info!("handling remaining messages");

        // we know there can only be a finite number of remaining messages
        while let Some(msg) = self.mailbox.recv().await {
            #[cfg(feature = "tracing")]
            tracing::trace!("message received");

            self.handler.handle(msg).await;
        }

        #[cfg(feature = "tracing")]
        tracing::debug!("shutdown complete");
    }
}

/// A simple wrapper around the sender side of the channel.
#[derive(Debug)]
pub struct Address<M>(tokio::sync::mpsc::UnboundedSender<M>);

impl<M> Address<M> {
    pub fn new(sender: tokio::sync::mpsc::UnboundedSender<M>) -> Self {
        Self(sender)
    }

    /// Consume `self` and return the underlying sender.
    pub fn take_sender(self) -> tokio::sync::mpsc::UnboundedSender<M> {
        self.0
    }
}

impl<M> Deref for Address<M> {
    type Target = tokio::sync::mpsc::UnboundedSender<M>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<M> Clone for Address<M> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<M> From<tokio::sync::mpsc::UnboundedSender<M>> for Address<M> {
    fn from(value: tokio::sync::mpsc::UnboundedSender<M>) -> Self {
        Address(value)
    }
}

/// Create an [`Actor`] with the given [`Handler`] and [`CancellationToken`].
///
/// Returns the created [`Actor`] and the [`Address`] of the actor's mailbox.
pub fn create_actor<H: Handler>(
    handler: H,
    cancellation_token: CancellationToken,
) -> (Actor<H>, Address<<H as Handler>::Message>) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    (Actor::new(rx, handler, cancellation_token), Address(tx))
}

/// Create an [`Actor`] and [`CancellationToken`] for the given [`Handler`].
///
/// Returns the created [`Actor`], the [`Address`] of the actor's mailbox, and
/// a [`CancellationToken`].
pub fn create_actor_and_cancellation_token<H: Handler>(
    handler: H,
) -> (
    Actor<H>,
    Address<<H as Handler>::Message>,
    CancellationToken,
) {
    let cancellation_token = CancellationToken::new();
    let (actor, address) = create_actor(handler, cancellation_token.clone());
    (actor, address, cancellation_token)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    struct TestMessage {
        body: String,
        responder: tokio::sync::oneshot::Sender<String>,
    }

    struct TestHandler;

    impl Handler for TestHandler {
        type Message = TestMessage;

        async fn handle(&mut self, TestMessage { body, responder }: TestMessage) -> HandlerResult {
            let result = match body.as_str() {
                "terminate" => HandlerResult::Terminate,
                "terminate-immediate" => HandlerResult::TerminateImmediate,
                _ => HandlerResult::Ok,
            };

            responder.send(body).expect("failed to send response");

            result
        }

        fn identifier(&self) -> std::borrow::Cow<'static, str> {
            "test-handler".into()
        }
    }

    #[tokio::test]
    async fn test_actor_happy_path() -> anyhow::Result<()> {
        let (mut actor, address, cancellation_token) =
            create_actor_and_cancellation_token(TestHandler);

        let handle = tokio::spawn(async move { actor.act().await });

        let mut response_channels = Vec::default();

        for i in 0..3 {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let msg = format!("test-message-{i}");
            address.send(TestMessage {
                body: msg.clone(),
                responder: tx,
            })?;
            response_channels.push((msg, rx));
        }

        for (msg, rx) in response_channels {
            let resp = rx.await?;
            assert_eq!(resp, msg);
        }

        cancellation_token.cancel();
        tokio::time::timeout(Duration::from_secs(5), handle).await??;

        Ok(())
    }

    #[tokio::test]
    async fn test_actor_processes_remaining_on_cancel() -> anyhow::Result<()> {
        let (mut actor, address, cancellation_token) =
            create_actor_and_cancellation_token(TestHandler);

        // cancel before we start the actor
        cancellation_token.cancel();

        let mut response_channels = Vec::default();

        for i in 0..3 {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let msg = format!("test-message-{i}");
            address.send(TestMessage {
                body: msg.clone(),
                responder: tx,
            })?;
            response_channels.push((msg, rx));
        }

        // spawn after we sent the messages to the channel
        let handle = tokio::spawn(async move { actor.act().await });

        for (msg, rx) in response_channels {
            let resp = rx.await?;
            assert_eq!(resp, msg);
        }

        tokio::time::timeout(Duration::from_secs(5), handle).await??;

        Ok(())
    }

    #[tokio::test]
    async fn test_actor_processes_remaining_after_terminate() -> anyhow::Result<()> {
        let (mut actor, address, _cancellation_token) =
            create_actor_and_cancellation_token(TestHandler);

        let handle = tokio::spawn(async move { actor.act().await });

        let mut response_channels = Vec::default();

        for i in 0..4 {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let msg = if i == 1 {
                "terminate".into()
            } else {
                format!("test-message-{i}")
            };
            address.send(TestMessage {
                body: msg.clone(),
                responder: tx,
            })?;
            response_channels.push((msg, rx));
        }

        for (msg, rx) in response_channels {
            let resp = rx.await?;
            assert_eq!(resp, msg);
        }

        assert!(address.is_closed());

        // we expect the handler to have terminated itself, so no cancel needed
        // cancellation_token.cancel();
        tokio::time::timeout(Duration::from_secs(5), handle).await??;

        Ok(())
    }
}

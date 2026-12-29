//! A simple, basic, tokio actor library.
//!
//! This is intended to simplify a common pattern where a process listening to
//! an mpsc channel acts as a basic actor where that channel is its mailbox.
//!
//! # Examples
//! ```
//! use kumadori::{Handler, HandlerResult};
//! use kumadori::create_actor_and_cancellation_token;
//! # use std::sync::Arc;
//! # use std::sync::Mutex;
//! # use std::time::Duration;
//!
//! struct MyHandler {
//!     messages_handled: Arc<Mutex<usize>>,
//! }
//!
//! impl Handler for MyHandler {
//!     type Message = String;
//!
//!     async fn handle(&mut self, msg: String) -> HandlerResult {
//!         {
//!             let mut count = self.messages_handled.lock().unwrap();
//!             *count += 1;
//!         }
//!
//!         println!("handled message: {msg}");
//!
//!         HandlerResult::Ok
//!     }
//!
//!     fn identifier(&self) -> std::borrow::Cow<'static, str> {
//!         "my-handler".into()
//!     }
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let messages_handled = Arc::new(Mutex::new(0));
//! let handler = MyHandler { messages_handled: messages_handled.clone() };
//!
//! let (
//!     mut actor,
//!     address,
//!     cancellation_token
//! ) = create_actor_and_cancellation_token(handler);
//!
//! let spawn_handle = tokio::spawn(async move {
//!     actor.act().await
//! });
//!
//! for i in 0..10 {
//!     address.send(format!("message-{i}")).unwrap();
//! }
//!
//! // Cancel and wait for the actor to finish processing any outstanding
//! // messages (messages currently in mailbox processed after cancel).
//! cancellation_token.cancel();
//! tokio::time::timeout(Duration::from_secs(5), spawn_handle).await.unwrap().unwrap();
//!
//! let count = messages_handled.lock().unwrap();
//!
//! assert_eq!(*count, 10);
//! # }
//! ```
mod actor;
mod handler;

pub use actor::{Actor, Address, create_actor, create_actor_and_cancellation_token};
pub use handler::{Handler, HandlerResult, TimeoutHandler};

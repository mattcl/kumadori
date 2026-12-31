use std::{borrow::Cow, time::Duration};

use kumadori::{Actor, Address, Handler, HandlerResult, create_actor};
use tokio_util::sync::CancellationToken;

enum ParentMsg {
    Spawn { count: usize },
    CheckIn { name: Cow<'static, str> },
}

struct Parent {
    cancellation_token: CancellationToken,
    address: Address<ParentMsg>,
    children: Vec<Address<ChildMsg>>,
}

impl Handler for Parent {
    type Message = ParentMsg;

    async fn handle(&mut self, msg: Self::Message) -> HandlerResult {
        match msg {
            ParentMsg::Spawn { count } => {
                for _ in 0..count {
                    let name = format!("child-{}", self.children.len());
                    let (mut child, child_addr) = create_actor(
                        Child {
                            name,
                            parent: self.address.clone(),
                        },
                        self.cancellation_token.clone(),
                    );

                    tokio::spawn(async move {
                        child.act().await;
                    });

                    if let Err(error) = child_addr.send(ChildMsg::CheckIn) {
                        println!("child went away: {error:?}");
                    }

                    self.children.push(child_addr);
                }
            }
            ParentMsg::CheckIn { name } => {
                println!("{name} checked in");
            }
        }

        HandlerResult::Ok
    }

    fn identifier(&self) -> Cow<'static, str> {
        "parent".into()
    }
}

enum ChildMsg {
    CheckIn,
}

struct Child {
    name: String,
    parent: Address<ParentMsg>,
}

impl Handler for Child {
    type Message = ChildMsg;

    async fn handle(&mut self, msg: Self::Message) -> HandlerResult {
        match msg {
            ChildMsg::CheckIn => {
                println!("{} checking in with my parent.", self.identifier());
                if let Err(error) = self.parent.send(ParentMsg::CheckIn {
                    name: self.identifier(),
                }) {
                    println!("parent went away: {error:?}");
                }
            }
        }

        HandlerResult::Ok
    }

    fn identifier(&self) -> Cow<'static, str> {
        self.name.clone().into()
    }
}

// #[tokio::main(flavor = "current_thread")]
#[tokio::main]
async fn main() {
    let cancellation_token = CancellationToken::default();

    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();

    let address = Address::from(tx);

    let handler = Parent {
        cancellation_token: cancellation_token.clone(),
        address: address.clone(),
        children: Vec::default(),
    };

    let mut actor = Actor::new(rx, handler, cancellation_token.clone());

    let handle = tokio::spawn(async move { actor.act().await });

    address
        .send(ParentMsg::Spawn { count: 100 })
        .expect("parent address closed");

    tokio::time::sleep(Duration::from_secs(2)).await;
    println!("shutting down");
    cancellation_token.cancel();

    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("timed out")
        .expect("task failed");
}

// socker/src/rpc/mod.rs
mod rpc_network;
pub use rpc_network::*;

mod rpc_packet;
pub use rpc_packet::*;

pub use anyhow;
pub use bincode;
pub use paste::paste;
pub use serde;
pub use serde::de::DeserializeOwned;
pub use serde::Deserialize;
pub use serde::Serialize;
pub use tokio;

pub use socker::SocketAddr;

pub use lockshed::SharedOption;

mod rpc_macros;
pub use rpc_macros::protocol;

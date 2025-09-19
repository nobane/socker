// socker/src/lib.rs
extern crate self as socker;

// re-exports
pub use async_trait::async_trait;

mod socket_client;
mod socket_io;
mod socket_peer;
mod socket_protocol;
mod socket_server;
pub use socket_client::*;
pub use socket_io::*;
pub use socket_peer::*;
pub use socket_protocol::*;
pub use socket_server::*;

pub mod uds_compat;

pub mod rpc;

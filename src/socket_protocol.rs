// socker/src/socket_protocol.rs

use std::marker::PhantomData;

use crate::PacketProtocol;
use crate::SocketPeer;

#[derive(Clone)]
pub struct EmptyPacket;

impl PacketProtocol for EmptyPacket {
    fn to_bytes(&self) -> anyhow::Result<Vec<u8>> {
        Ok(vec![])
    }

    fn from_bytes(_bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(Self)
    }
}

#[derive(Clone)]
pub struct DropAllPacketsQuietly;

impl HandlePacket for DropAllPacketsQuietly {
    type Packet = EmptyPacket;
    async fn on_packet(&self, _peer: SocketPeer, _packet: Self::Packet) -> anyhow::Result<()> {
        Ok(())
    }
}


pub trait HandlePacket: Clone + Send + Sync + 'static {
    type Packet: PacketProtocol;

    fn on_packet(
        &self,
        peer: SocketPeer,
        packet: Self::Packet,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;
}

#[derive(Clone)]
pub struct NoopDispatcher<M: PacketProtocol> {
    phantom: PhantomData<M>,
}

impl<M: PacketProtocol> NoopDispatcher<M> {
    pub fn new() -> Self {
        Self {
            phantom: PhantomData,
        }
    }
}

impl<M: PacketProtocol> Default for NoopDispatcher<M> {
    fn default() -> Self {
        Self::new()
    }
}
use std::fmt::Debug;
impl<M: PacketProtocol> Debug for NoopDispatcher<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("").finish()
    }
}

impl<M: PacketProtocol> HandlePacket for NoopDispatcher<M> {
    type Packet = M;

    async fn on_packet(&self, _peer: SocketPeer, _packet: Self::Packet) -> anyhow::Result<()> {
        println!("received an unhandled message");
        Ok(())
    }
}

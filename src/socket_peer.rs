// socker/src/socket_peer.rs

use anyhow::{Result, anyhow};
use std::str::FromStr;

use tokio_util::sync::CancellationToken;

use crate::PacketProtocol;
use crate::Socket;
use crate::SocketReader;
use crate::SocketWriter;

use std::path::Path;

pub trait PacketWriter: std::fmt::Display + Send + Sync + 'static {
    fn write_packet<M: PacketProtocol>(
        &self,
        packet: &M,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send + Sync;
}

impl PacketWriter for SocketPeer {
    async fn write_packet<M: PacketProtocol>(&self, packet: &M) -> anyhow::Result<()> {
        self.writer.write_packet(packet).await
    }
}

pub type PeerId = String;
#[derive(Clone)]
pub struct SocketPeer {
    is_server: bool,
    writer: SocketWriter,
    addr: SocketAddr,
    peer_id: PeerId,
    pub cancel: CancellationToken,
}

impl std::fmt::Debug for SocketPeer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Peer")
            .field("addr", &self.addr)
            .field("peer_id", &self.peer_id)
            .finish()
    }
}

impl SocketPeer {
    pub fn new_server_peer(socket: Socket, addr: SocketAddr) -> (Self, SocketReader) {
        Self::new(true, socket, addr)
    }
    pub fn new_client_peer(socket: Socket, addr: SocketAddr) -> (Self, SocketReader) {
        Self::new(false, socket, addr)
    }

    pub fn new(is_server: bool, socket: Socket, addr: SocketAddr) -> (Self, SocketReader) {
        let (reader, writer) = socket.split_streams();

        let peer = SocketPeer {
            is_server,
            writer,
            addr,
            peer_id: uuid::Uuid::new_v4().to_string(),
            cancel: CancellationToken::new(),
        };

        (peer, reader)
    }

    pub fn peer_id(&self) -> &String {
        &self.peer_id
    }
    pub fn conn(&self) -> &SocketWriter {
        &self.writer
    }

    pub fn disconnected(&self) -> tokio_util::sync::WaitForCancellationFuture<'_> {
        self.cancel.cancelled()
    }
}

impl std::fmt::Display for SocketPeer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "<{proto}://{kind}/{peer_id}>",
            proto = self.writer.proto(),
            kind = if self.is_server { "server" } else { "client" },
            peer_id = self.peer_id,
        )
    }
}

#[derive(Clone, Debug)]
pub enum SocketAddr {
    File(String),
    Abstract(String),
    Ip(String),
}

impl std::fmt::Display for SocketAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s: &str = self.as_ref();
        write!(f, "{s}")
    }
}

impl SocketAddr {
    pub fn file(path: impl AsRef<Path>) -> Self {
        Self::File(path.as_ref().display().to_string())
    }
    pub fn r#abstract(path: impl AsRef<str>) -> Self {
        Self::Abstract(format!("\0{}", path.as_ref()))
    }
    pub fn ip(addr: impl Into<String>) -> Self {
        Self::Ip(addr.into())
    }
    pub fn to_ipv4(&self) -> Result<std::net::SocketAddrV4> {
        match &self {
            SocketAddr::Ip(s) => core::net::SocketAddrV4::from_str(s)
                .map_err(|e| anyhow!("failed to parse {s:?} as IPv4 address:{e}")),
            _ => unimplemented!(),
        }
    }

    pub fn is_file(&self) -> bool {
        matches!(self, SocketAddr::File(_))
    }
    pub fn is_abstract(&self) -> bool {
        matches!(self, SocketAddr::Abstract(_))
    }
    pub fn is_ip(&self) -> bool {
        matches!(self, SocketAddr::Ip(_))
    }
    pub fn is_uds_address(&self) -> bool {
        !self.is_ip()
    }
    pub fn is_tcp_address(&self) -> bool {
        self.is_ip()
    }
}

impl AsRef<str> for SocketAddr {
    fn as_ref(&self) -> &str {
        match &self {
            SocketAddr::File(s) | SocketAddr::Abstract(s) | SocketAddr::Ip(s) => s.as_ref(),
        }
    }
}

impl AsRef<String> for SocketAddr {
    fn as_ref(&self) -> &String {
        match &self {
            SocketAddr::File(s) | SocketAddr::Abstract(s) | SocketAddr::Ip(s) => s,
        }
    }
}

impl AsRef<Path> for SocketAddr {
    fn as_ref(&self) -> &Path {
        <SocketAddr as AsRef<str>>::as_ref(self).as_ref()
    }
}

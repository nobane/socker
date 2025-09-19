// socker/src/socket_client.rs

use anyhow::Result;
use std::path::Path;
use tokio::net::TcpStream;

use crate::uds_compat::UnixStream;

use crate::HandlePacket;
use crate::Socket;
use crate::SocketAddr;
use crate::SocketPeer;

#[derive(Clone)]
pub struct SocketClient {
    pub peer: SocketPeer,
}

impl SocketClient {
    pub fn connect_tcp(
        addr: impl Into<String>,
        handler: impl HandlePacket,
    ) -> impl Future<Output = Result<Self>> {
        Self::connect(SocketAddr::ip(addr), handler)
    }

    pub fn connect_file(
        path: impl AsRef<Path>,
        handler: impl HandlePacket,
    ) -> impl Future<Output = Result<Self>> {
        Self::connect(SocketAddr::file(path), handler)
    }

    pub fn connect_abstract(
        path: impl AsRef<str>,
        handler: impl HandlePacket,
    ) -> impl Future<Output = Result<Self>> {
        Self::connect(SocketAddr::r#abstract(path), handler)
    }

    pub async fn connect(addr: SocketAddr, packet_handler: impl HandlePacket) -> Result<Self> {
        let socket = match addr {
            SocketAddr::Ip(_) => {
                let tcp_addr = addr.to_ipv4()?;
                Socket::Tcp(TcpStream::connect(tcp_addr).await?)
            }
            _ => Socket::Unix(UnixStream::connect(addr.clone()).await?),
        };

        let (peer, reader) = SocketPeer::new_server_peer(socket, addr);

        reader.into_reader_task(peer.clone(), packet_handler);

        Ok(Self { peer })
    }
}

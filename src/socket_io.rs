// socker/src/socket_io.rs

use anyhow::Result;
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::ReadHalf;
use tokio::io::WriteHalf;
use tokio::sync::Mutex;
use tracing::{error, trace, warn};

use crate::HandlePacket;
use crate::SocketPeer;

use tokio::net::TcpStream;

use crate::uds_compat::UnixStream;

pub enum Socket {
    Tcp(TcpStream),
    Unix(UnixStream),
}

// Define a trait for packets
pub trait PacketProtocol: Clone + Send + Sync + 'static {
    fn to_bytes(&self) -> Result<Vec<u8>>;
    fn from_bytes(bytes: &[u8]) -> Result<Self>;
}

impl Socket {
    pub fn split_streams(self) -> (SocketReader, SocketWriter) {
        let (reader, writer) = match self {
            Socket::Tcp(stream) => {
                let (reader, writer) = tokio::io::split(stream);
                let writer = Arc::new(Mutex::new(writer));
                (SocketReader::Tcp(reader), SocketWriter::Tcp(writer))
            }
            Socket::Unix(stream) => {
                let (reader, writer) = tokio::io::split(stream);
                let writer = Arc::new(Mutex::new(writer));
                (SocketReader::Unix(reader), SocketWriter::Unix(writer))
            }
        };

        (reader, writer)
    }
}

// Refactor SocketReader to work with the Message trait
pub enum SocketReader {
    Tcp(ReadHalf<TcpStream>),
    Unix(ReadHalf<UnixStream>),
}

impl SocketReader {
    pub fn into_reader_task<H: HandlePacket>(
        self,
        peer: SocketPeer,
        handler: H,
    ) -> tokio::task::JoinHandle<()> {
        match self {
            SocketReader::Tcp(reader) => {
                tokio::spawn(Self::read_packets::<_, H>(reader, peer, handler))
            }
            SocketReader::Unix(reader) => {
                tokio::spawn(Self::read_packets::<_, H>(reader, peer, handler))
            }
        }
    }

    async fn read_packet<S: AsyncReadExt + Sync + Unpin>(
        reader: &mut ReadHalf<S>,
    ) -> Result<Vec<u8>> {
        let buf_len = reader.read_u64().await? as usize;
        if buf_len == 0 {
            // interpret this as a PING, do nothing
            Ok(vec![])
        } else {
            let mut buf = vec![0; buf_len];
            reader.read_exact(&mut buf).await?;
            Ok(buf)
        }
    }

    async fn handle_packet<H: HandlePacket + 'static>(
        peer: SocketPeer,
        handler: H,
        packet: H::Packet,
    ) {
        trace!("{peer} handing packet.....");

        tokio::select! {
            result = handler.on_packet(peer.clone(), packet) => {
                if let Err(e) = result {
                    error!("{peer} error handling packet: {e}")
                } else {
                    trace!("{peer} handled packet");
                }
            }
           _ = peer.cancel.cancelled() => {
                warn!("{peer} handler cancelled");
            }
        }
    }

    async fn read_packets<S, H>(mut reader: ReadHalf<S>, peer: SocketPeer, handler: H)
    where
        S: AsyncReadExt + Sync + Unpin,
        H: HandlePacket + 'static,
    {
        trace!("{peer}  socket_reader_loop start");

        loop {
            tokio::select! {
                packet_result = Self::read_packet(&mut reader) => {
                    match packet_result {
                        Ok(packet_bytes) => {
                            if packet_bytes.is_empty() {
                                // PING
                                continue
                            }

                            trace!("{peer}  handling packet of {} bytes", packet_bytes.len());

                            match <H as HandlePacket>::Packet::from_bytes(&packet_bytes) {
                                Ok(packet) => {

                                    tokio::spawn(Self::handle_packet(peer.clone(),handler.clone(), packet));
                                },
                                Err(e) => {
                                    trace!("{peer}  socket_reader_loop failed from_bytes on packet: {e}");
                                    break;
                                }
                            }
                        },
                        Err(e) => {
                            trace!("{peer}  socket_reader_loop failed to read packet: {e}");
                            break;
                        }
                    };



                }
                _ = peer.cancel.cancelled() => {
                    trace!("{peer}  socket_reader_loop cancelled");
                    break;
                }
            }
        }

        peer.cancel.cancel();

        trace!("{peer}  socket_reader_loop stop");
    }
}

// Refactor SocketWriter to work with the Message trait
#[derive(Clone)]
pub enum SocketWriter {
    Tcp(Arc<Mutex<WriteHalf<TcpStream>>>),
    Unix(Arc<Mutex<WriteHalf<UnixStream>>>),
}

impl SocketWriter {
    pub fn proto(&self) -> &'static str {
        match self {
            SocketWriter::Tcp(_) => "tcp",
            SocketWriter::Unix(_) => "unix",
        }
    }

    pub async fn write_packet<M: PacketProtocol>(&self, packet: &M) -> Result<()> {
        let packet_bytes = packet.to_bytes()?;
        match self {
            SocketWriter::Tcp(writer) => {
                Self::write_buf(&mut *(writer.lock().await), &packet_bytes).await
            }
            SocketWriter::Unix(writer) => {
                Self::write_buf(&mut *(writer.lock().await), &packet_bytes).await
            }
        }
    }

    pub async fn ping(&self) -> Result<()> {
        match self {
            SocketWriter::Tcp(writer) => Self::write_ping(&mut *(writer.lock().await)).await,
            SocketWriter::Unix(writer) => Self::write_ping(&mut *(writer.lock().await)).await,
        }
    }
    async fn write_ping<S>(writer: &mut WriteHalf<S>) -> Result<()>
    where
        S: AsyncWriteExt + Send + Sync + Unpin,
    {
        writer.write_u64(0).await?;
        Ok(())
    }

    async fn write_buf<S>(writer: &mut WriteHalf<S>, buf: &[u8]) -> Result<()>
    where
        S: AsyncWriteExt + Send + Sync + Unpin,
    {
        writer.write_u64(buf.len() as u64).await?;
        writer.write_all(buf).await?;
        Ok(())
    }
}

#[cfg(unix)]
pub fn unix_addr_to_string(addr: tokio::net::unix::SocketAddr) -> String {
    if addr.is_unnamed() {
        "".to_string()
    } else {
        addr.as_pathname()
            .map(|p| p.display().to_string())
            .unwrap_or("???".to_string())
    }
}

// socker/src/socket_server.rs

use anyhow::Result;
use anyhow::anyhow;
use anyhow::bail;
use lockshed::SharedMap;
use lockshed::SharedSet;
use std::path::Path;
use std::sync::Arc;
use tokio::net::TcpListener;

use tokio_util::sync::CancellationToken;

use crate::uds_compat::UnixListener;

use crate::HandlePacket;
use crate::PeerId;
use crate::Socket;
use crate::SocketAddr;
use crate::SocketPeer;
use crate::SocketReader;

#[derive(Clone, Debug)]
pub enum ServerEvent {
    NewPeer(SocketPeer),
    Disconnect(PeerId),
}

pub type PeerMap = lockshed::SharedMap<String, SocketPeer>;
pub type ClientMap = SharedMap<String, ServerClient>;
pub type ServerEventTx = tokio::sync::mpsc::UnboundedSender<ServerEvent>;
pub type ServerEventRx = tokio::sync::mpsc::UnboundedReceiver<ServerEvent>;

lazy_static::lazy_static! {

    pub static ref PING_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
}

#[derive(Clone)]
pub struct ServerClient {
    pub peer: SocketPeer,
}

impl std::hash::Hash for ServerClient {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.peer.peer_id().hash(state);
    }
}
impl PartialEq for ServerClient {
    fn eq(&self, other: &Self) -> bool {
        self.peer.peer_id().eq(other.peer.peer_id())
    }
}
impl Eq for ServerClient {}

impl std::borrow::Borrow<String> for ServerClient {
    fn borrow(&self) -> &String {
        self.peer.peer_id()
    }
}

#[derive(Clone)]
pub struct SocketServer {
    addr: SocketAddr,
    pub client_set: SharedSet<ServerClient>,
    pub cancel: CancellationToken,
}

pub trait HandleSocket: Send + Sync + 'static {
    type PacketHandler: HandlePacket + Send + Sync + 'static;

    fn on_socket_connect(
        &self,
        peer: &SocketPeer,
    ) -> impl std::future::Future<Output = Option<Self::PacketHandler>> + Send + Sync;

    fn on_socket_ready(
        &self,
        _peer: &SocketPeer,
    ) -> impl std::future::Future<Output = ()> + Send + Sync {
        async {}
    }

    fn on_socket_disconnect(
        &self,
        _peer_id: &str,
    ) -> impl std::future::Future<Output = ()> + Send + Sync {
        async {}
    }
}

impl SocketServer {
    pub async fn bind_uds_temp(socket_handler: impl HandleSocket) -> Result<Self> {
        let temp_file = tempfile::NamedTempFile::new()
            .map_err(|e| anyhow!("failed to create named temp file: {e}"))?;

        let _ = tokio::fs::remove_file(&temp_file).await;

        Self::bind_uds_file(temp_file, socket_handler)
    }

    pub fn bind_uds_file(
        path: impl AsRef<Path>,
        socket_handler: impl HandleSocket,
    ) -> Result<Self> {
        Self::bind_uds(SocketAddr::file(path), socket_handler)
    }

    pub fn bind_uds_abstract(
        path: impl AsRef<str>,
        socket_handler: impl HandleSocket,
    ) -> Result<Self> {
        Self::bind_uds(SocketAddr::r#abstract(path), socket_handler)
    }

    pub fn bind_uds(addr: SocketAddr, socket_handler: impl HandleSocket) -> Result<Self> {
        if !addr.is_uds_address() {
            bail!("{addr:?} is not a unix domain socket address")
        }

        let listener = UnixListener::bind(&addr)?;

        let listener = SocketListener::Unix((addr.clone(), listener));

        Self::bind(addr, listener, socket_handler)
    }

    fn bind(
        addr: SocketAddr,
        listener: SocketListener,
        socket_handler: impl HandleSocket,
    ) -> Result<Self> {
        let socket_server = SocketServer {
            addr,
            client_set: Default::default(),
            cancel: Default::default(),
        };
        let cancel = socket_server.cancel.clone();
        let client_set = socket_server.client_set.clone();

        tokio::spawn(Self::handle_connections_loop(
            listener,
            client_set.clone(),
            cancel.clone(),
            socket_handler,
        ));

        Ok(socket_server)
    }

    async fn new_connection(
        inbound: Result<(SocketPeer, SocketReader)>,
        client_set: &SharedSet<ServerClient>,
        socket_handler: &Arc<impl HandleSocket>,
    ) -> Result<()> {
        let (peer, reader) = inbound.map_err(|e| anyhow!("failed to accept conn: {e}"))?;

        let Some(packet_dispatcher) = socket_handler.on_socket_connect(&peer).await else {
            bail!("no handler for new client {peer}, dropping client...")
        };
        reader.into_reader_task(peer.clone(), packet_dispatcher);

        tracing::trace!("new client -> {peer}");

        socket_handler.on_socket_ready(&peer).await;

        client_set.insert(ServerClient { peer }).await;

        Ok(())
    }

    async fn ping_connections(
        client_set: SharedSet<ServerClient>,
        socket_handler: Arc<impl HandleSocket>,
    ) {
        let mut remove_peer_ids = vec![];

        for client in client_set.read().await.iter() {
            let peer = &client.peer;

            tracing::trace!("pinging peer {peer}...");

            if let Err(e) = peer.conn().ping().await {
                tracing::trace!("failed to ping peer {peer}: {e:?}");

                peer.cancel.cancel();

                remove_peer_ids.push(peer.peer_id().clone());
            }
        }

        if remove_peer_ids.is_empty() {
            return;
        }

        tracing::trace!("removing dead clients {remove_peer_ids:?}");

        let mut client_set = client_set.write().await;

        for peer_id in remove_peer_ids {
            let Some(client) = client_set.take(&peer_id) else {
                tracing::error!("failed to take {peer_id} from client set, no such peer");
                continue;
            };

            socket_handler
                .on_socket_disconnect(client.peer.peer_id())
                .await;
        }
    }

    async fn handle_connections_loop(
        listener: SocketListener,
        client_set: SharedSet<ServerClient>,
        cancel: CancellationToken,
        socket_handler: impl HandleSocket,
    ) {
        tracing::trace!("server accept loop started");

        let mut ping_interval = tokio::time::interval(*PING_INTERVAL);

        let socket_handler = Arc::new(socket_handler);

        loop {
            tokio::select! {
                inbound = listener.accept() => {
                    if let Err(e) = Self::new_connection(inbound, &client_set, &socket_handler).await {
                        tracing::error!("failed to accept connection, {e}")
                    }
                }
                _ = ping_interval.tick() => {
                    tracing::trace!("ping interval triggered");

                    tokio::spawn(Self::ping_connections(client_set.clone(), socket_handler.clone()));
                }
                _ = cancel.cancelled() => {
                    tracing::trace!("server cancelled ");
                    break;
                }
            }
        }
        tracing::trace!("server accept loop stopped");
    }
}

impl std::fmt::Debug for SocketServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamServer")
            .field("bind", &self.addr)
            .finish()
    }
}

pub enum SocketListener {
    Tcp((SocketAddr, TcpListener)),
    Unix((SocketAddr, UnixListener)),
}

impl std::fmt::Debug for SocketListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tcp(arg0) => f.debug_tuple("Tcp").field(arg0).finish(),
            Self::Unix(arg0) => f.debug_tuple("Unix").field(arg0).finish(),
        }
    }
}

impl SocketListener {
    pub fn addr(&self) -> &SocketAddr {
        match &self {
            SocketListener::Tcp((addr, _)) => addr,
            SocketListener::Unix((addr, _)) => addr,
        }
    }

    async fn accept(&self) -> Result<(SocketPeer, SocketReader)> {
        let (stream, addr) = match self {
            SocketListener::Tcp((_, listener)) => {
                let (stream, addr) = listener.accept().await?;
                (Socket::Tcp(stream), SocketAddr::Ip(addr.to_string()))
            }
            SocketListener::Unix((_, listener)) => {
                let (stream, addr) = listener.accept().await?;
                let addr = addr
                    .as_pathname()
                    .map(|p| p.display().to_string())
                    .unwrap_or("???".to_string());
                let addr = if self.addr().is_abstract() {
                    SocketAddr::Abstract(addr)
                } else {
                    SocketAddr::File(addr)
                };
                (Socket::Unix(stream), addr)
            }
        };
        tracing::trace!("[{}]  server accepted {addr}", self.bind());
        Ok(SocketPeer::new_client_peer(stream, addr))
    }

    pub fn bind(&self) -> &String {
        match self {
            SocketListener::Tcp((bind, _)) => bind.as_ref(),
            SocketListener::Unix((bind, _)) => bind.as_ref(),
        }
    }
}

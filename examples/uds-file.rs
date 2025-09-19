// socker/examples/uds-file.rs
use anyhow::Result;
use lockshed::SharedOption;

use kerf::{Config, Kerf, Match};
use serde::{Deserialize, Serialize};
use socker::*;
use tempfile::NamedTempFile;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize kerf for logging
    let config = Config::empty().with_tab("console", Match::info().all_modules());
    if let Ok(kerf) = Kerf::init(config) {
        let _ = kerf.set_stdout_callback();
    }

    let (value_tx, mut value_rx) = tokio::sync::mpsc::channel(1);
    let server_handler = TestDispatcher { value_tx };
    let get_server_handler = TestClientHandler { server_handler };

    let temp_file = NamedTempFile::new().unwrap();
    let path = temp_file.path().to_str().unwrap().to_string();
    let _ = tokio::fs::remove_file(&path).await;

    // Start the server
    let _ = SocketServer::bind_uds_file(&path, get_server_handler)?;

    // Create a client socket handler that can share peer info
    struct ClientSocketHandler {
        peer: SharedOption<SocketPeer>,
    }

    impl HandleSocket for ClientSocketHandler {
        type PacketHandler = NoopDispatcher<TestMessage>;

        async fn on_socket_connect(&self, peer: &SocketPeer) -> Option<Self::PacketHandler> {
            // Store the peer for sending messages
            self.peer.set_some(peer.clone()).await;
            Some(NoopDispatcher::new())
        }

        async fn on_socket_disconnect(&self, _peer_id: &str) {
            // Clear the peer when disconnected
            self.peer.set_none().await;
        }
    }

    // Create the handler and shared peer storage
    let peer_storage = SharedOption::none();
    let _socket_handler = ClientSocketHandler {
        peer: peer_storage.clone(),
    };

    // Connect the client with 100ms reconnect delay
    let _client = SocketClient::connect_file(&path, NoopDispatcher::<TestMessage>::new()).await;

    // Wait for connection
    let mut attempts = 0;
    while peer_storage.is_none().await && attempts < 50 {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        attempts += 1;
    }

    if attempts >= 50 {
        return Err(anyhow::anyhow!("Failed to connect after 5 seconds"));
    }

    // Get the peer and send a message
    if let Some(peer) = peer_storage.read().await.as_ref() {
        let request = TestMessage {
            message_type: "foo".to_string(),
            payload: "bar".to_string(),
        };
        peer.write_packet(&request).await?;

        // Wait for and verify the response
        let recv = value_rx.recv().await.unwrap();
        assert_eq!(recv.message_type, "foo");
        assert_eq!(recv.payload, "bar");
    } else {
        return Err(anyhow::anyhow!("No peer available"));
    }

    Ok(())
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct TestMessage {
    pub message_type: String,
    pub payload: String,
}

impl PacketProtocol for TestMessage {
    fn to_bytes(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&self)?)
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

#[derive(Clone)]
pub struct TestDispatcher {
    value_tx: tokio::sync::mpsc::Sender<TestMessage>,
}
use std::fmt::Debug;
impl Debug for TestDispatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("").finish()
    }
}

impl HandlePacket for TestDispatcher {
    type Packet = TestMessage;
    async fn on_packet(&self, _peer: SocketPeer, packet: Self::Packet) -> Result<()> {
        Ok(self.value_tx.send(packet).await?)
    }
}

pub struct TestClientHandler {
    server_handler: TestDispatcher,
}

impl HandleSocket for TestClientHandler {
    type PacketHandler = TestDispatcher;

    async fn on_socket_connect(&self, _client_peer: &SocketPeer) -> Option<Self::PacketHandler> {
        Some(self.server_handler.clone())
    }
}

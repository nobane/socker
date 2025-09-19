// socker/tests/test_unix_stream.rs
use anyhow::Result;
use kerf::{Config, Kerf, Match};
use serde::{Deserialize, Serialize};
use socker::*;
use tempfile::NamedTempFile;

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

impl std::fmt::Debug for TestDispatcher {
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

#[derive(Clone)]
pub struct TestSocketHandler {
    server_handler: TestDispatcher,
}

impl HandleSocket for TestSocketHandler {
    type PacketHandler = TestDispatcher;

    async fn on_socket_connect(&self, _client_peer: &SocketPeer) -> Option<Self::PacketHandler> {
        Some(self.server_handler.clone())
    }
}

// Helper function to setup kerf logging
fn setup_kerf_logging() {
    let config = Config::empty().with_tab("console", Match::info().all_modules());
    if let Ok(kerf) = Kerf::init(config) {
        let _ = kerf.set_stdout_callback();
    }
}

#[tokio::test]
async fn test_unix_stream_messaging() {
    setup_kerf_logging();

    // Create temporary file for UDS
    let temp_file = NamedTempFile::new().unwrap();
    let path = temp_file.path().to_str().unwrap().to_string();
    let _ = tokio::fs::remove_file(&path).await;

    // Set up server
    let (value_tx, mut value_rx) = tokio::sync::mpsc::channel(1);
    let server_handler = TestDispatcher { value_tx };
    let socket_handler = TestSocketHandler { server_handler };

    let _ = SocketServer::bind_uds_file(&path, socket_handler).unwrap();

    // Create client with no reconnect delay
    let client = SocketClient::connect_file(&path, NoopDispatcher::<TestMessage>::new())
        .await
        .unwrap();

    // Send a test message
    let request = TestMessage {
        message_type: "foo".to_string(),
        payload: "bar".to_string(),
    };
    client.peer.write_packet(&request).await.unwrap();

    // Verify message was received by server
    let recv = value_rx.recv().await.unwrap();
    assert_eq!(recv.message_type, "foo");
    assert_eq!(recv.payload, "bar");
}

// socker/examples/uds-abstract.rs
use anyhow::Result;
use kerf::{Config, Kerf, Match};
use serde::{Deserialize, Serialize};
use socker::*;

#[tokio::main]
async fn main() {
    // Initialize kerf for logging
    let config = Config::empty().with_tab("console", Match::info().all_modules());
    if let Ok(kerf) = Kerf::init(config) {
        let _ = kerf.set_stdout_callback();
    }
    let (value_tx, mut value_rx) = tokio::sync::mpsc::channel(1);
    let server_handler = TestDispatcher { value_tx };
    let get_server_handler = TestClientHandler { server_handler };

    const ADDR: &str = "/socker/example/uds-abstract";
    let _ = SocketServer::bind_uds_abstract(ADDR, get_server_handler).unwrap();

    // Connect the client with 100ms reconnect delay
    let client = SocketClient::connect_abstract(ADDR, NoopDispatcher::<TestMessage>::new())
        .await
        .unwrap();

    // Get the peer and send a message
    let request = TestMessage {
        message_type: "foo".to_string(),
        payload: "bar".to_string(),
    };
    client.peer.write_packet(&request).await.unwrap();

    // Wait for and verify the response
    let recv = value_rx.recv().await.unwrap();
    assert_eq!(recv.message_type, "foo");
    assert_eq!(recv.payload, "bar");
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

pub struct TestClientHandler {
    server_handler: TestDispatcher,
}

impl HandleSocket for TestClientHandler {
    type PacketHandler = TestDispatcher;

    async fn on_socket_connect(&self, _client_peer: &SocketPeer) -> Option<Self::PacketHandler> {
        Some(self.server_handler.clone())
    }
}

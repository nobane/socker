// socker/examples/uds-client.rs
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

    const ADDR: &str = "/socker/example/uds-abstract";

    // Connect the client with 1000ms reconnect delay
    let client = SocketClient::connect_abstract(ADDR, NoopDispatcher::<TestMessage>::new())
        .await
        .unwrap();

    // Create the test message
    let request = TestMessage {
        message_type: "foo".to_string(),
        payload: "bar".to_string(),
    };

    // Main loop
    loop {
        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {
                tracing::info!("sending packet...");
                    if let Err(e) = client.peer.write_packet(&request).await {
                        tracing::error!("Failed to send packet: {}", e);
                    }
                    tracing::warn!("Not connected, can't send packet");
            }
            _ = tokio::signal::ctrl_c() => {
                std::process::exit(0);
            }
        }
    }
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

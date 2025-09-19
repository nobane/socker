use socker::rpc::{HandleRpcServer, RpcServer};
use std::time::Duration;
use tokio::signal;
use tokio::sync::mpsc;
use kerf::{Kerf, Match, Config};
mod example_proto;

#[tokio::main]
async fn main() {
    // Initialize kerf for logging
    let config = Config::empty()
        .with_tab("console", Match::info().all_modules());
    if let Ok(kerf) = Kerf::init(config) {
        let _ = kerf.set_stdout_callback();
    }

    let (client_tx, mut client_rx) = mpsc::unbounded_channel();

    tokio::spawn(async move {
        while let Some(client) = client_rx.recv().await {
            tokio::spawn(handle_client(client));
        }
    });

    let rpc_server_handler = RpcServerHandler { tx: client_tx };

    let _server = RpcServer::bind_unix(
        &socker::rpc::SocketAddr::r#abstract("/rpc/example"),
        rpc_server_handler,
    );

    tracing::info!("Server started. Press Ctrl+C to stop.");

    // Wait for Ctrl+C
    match signal::ctrl_c().await {
        Ok(()) => {
            tracing::info!("Shutting down server...");
        }
        Err(err) => {
            tracing::error!("Error waiting for Ctrl+C: {}", err);
        }
    }
}

async fn handle_client(rpc_peer: example_proto::client_rpc::Sender) {
    tracing::info!("New client connected");

    loop {
        tracing::info!("Sending action1 to client");
        match rpc_peer
            .send(example_proto::client_rpc::client_action1::Request {
                client_arg1: 99,
                client_arg2: "from server".to_string(),
            })
            .await
        {
            Ok(response) => {
                tracing::info!("Received client response: {response:?}");
            }
            Err(e) => {
                tracing::error!("Error communicating with client: {e}");
                break;
            }
        }

        tracing::info!("Sending action2 to client");
        match rpc_peer
            .send(example_proto::client_rpc::client_action2::Request)
            .await
        {
            Ok(response) => {
                tracing::info!("Received client action2 response: {response:?}");
            }
            Err(e) => {
                tracing::error!("Error communicating with client: {e}");
                break;
            }
        }

        tokio::time::sleep(Duration::from_secs(5)).await;
    }

    tracing::info!("Client disconnected");
}

pub struct RpcServerHandler {
    tx: mpsc::UnboundedSender<example_proto::client_rpc::Sender>,
}

impl HandleRpcServer for RpcServerHandler {
    type ReceiveRpc = example_proto::server_rpc::Receiver<example_proto::ServerHandler>;
    type SendRpc = example_proto::client_rpc::Sender;

    async fn on_rpc_connect(&self, rpc_sender: &Self::SendRpc) -> Self::ReceiveRpc {
        self.tx.send(rpc_sender.clone()).unwrap();

        example_proto::server_rpc::Receiver::new(example_proto::ServerHandler {
            client: rpc_sender.clone(),
        })
    }
}
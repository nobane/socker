// socker/examples/rpc-client.rs
use socker::rpc::{HandleRpcClient, RpcClient};
use lockshed::SharedCounter;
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

    // Create client handler that implements ReceiveClientRpc
    let client_handler = example_proto::client_rpc::Receiver::new(example_proto::ClientHandler {
        state: SharedCounter::new(0),
    });

    // Create client with the receiver
    let client: RpcClient<example_proto::server_rpc::Sender> = RpcClient::connect_unix(
        socker::rpc::SocketAddr::r#abstract("/rpc/example"),
        client_handler,
    )
    .await
    .unwrap();

    example_proto::server_rpc::server_action1::send(&client.sender, 42, "test".to_string())
        .await
        .unwrap();

    // Use the new .send() method with type-safe messages
    match client
        .sender
        .send(example_proto::server_rpc::server_action1::Request {
            server_arg1: 42,
            server_arg2: "test".to_string(),
        })
        .await
    {
        Ok(response) => {
            tracing::info!("Server response: {:?}", response);
        }
        Err(err) => {
            tracing::error!("RPC call failed: {}", err);
        }
    }

    // Try action2 (no request params)
    match client
        .sender
        .send(example_proto::server_rpc::server_action2::Request)
        .await
    {
        Ok(response) => {
            tracing::info!("Server action2 response: {:?}", response);
        }
        Err(err) => {
            tracing::error!("RPC call failed: {}", err);
        }
    }

    // Try action3 (no response)
    match client
        .sender
        .send(example_proto::server_rpc::server_action3::Request {
            server_arg1: 100,
            server_arg2: "fire and forget".to_string(),
        })
        .await
    {
        Ok(_) => {
            tracing::info!("Server action3 completed");
        }
        Err(err) => {
            tracing::error!("RPC call failed: {}", err);
        }
    }

    tracing::info!("Client started. Press Ctrl+C to stop.");

    tokio::select! {
        // Wait for Ctrl+C
        signal = tokio::signal::ctrl_c() => {
            match signal {
                Ok(()) => {
                    tracing::info!("Shutting down client...");
                }
                Err(err) => {
                    tracing::error!("Error waiting for Ctrl+C: {}", err);
                }
            }
        }
    }
}

// Client RPC Handler to implement the HandleRpcClient trait
pub struct ClientRpcHandler {
    handler: example_proto::client_rpc::Receiver<example_proto::ClientHandler>,
}

impl HandleRpcClient for ClientRpcHandler {
    type ReceiveRpc = example_proto::client_rpc::Receiver<example_proto::ClientHandler>;

    async fn on_rpc_connect(&self) -> Self::ReceiveRpc {
        self.handler.clone()
    }

    async fn on_rpc_disconnect(&self) {
        tracing::info!("Client disconnected from server");
    }
}

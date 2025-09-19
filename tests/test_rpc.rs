// socker/tests/test_rpc.rs
#[cfg(test)]
mod test_rpc_protocol {
    use socker::rpc::{HandleRpcServer, RpcClient, RpcServer};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;
    use tokio::sync::{mpsc, oneshot};
    use kerf::{Kerf, Match, Config};
    use uuid;

    #[derive(Clone)]
    pub struct SharedCounter {
        counter: Arc<AtomicU64>,
    }

    impl SharedCounter {
        pub fn new(value: u64) -> Self {
            Self {
                counter: Arc::new(AtomicU64::new(value)),
            }
        }

        pub fn next(&self) -> u64 {
            self.counter.fetch_add(1, Ordering::SeqCst)
        }

        pub fn current(&self) -> u64 {
            self.counter.load(Ordering::Acquire)
        }

        pub fn set(&self, value: u64) -> u64 {
            self.counter.swap(value, Ordering::SeqCst)
        }

        pub fn add(&self, value: u64) -> u64 {
            self.counter.fetch_add(value, Ordering::SeqCst)
        }
    }

    socker::rpc::protocol! {
        pub mod server_rpc {
            #[derive(Debug)]
            echo {
                message: String,
                client_id: u64,
            } -> #[derive(Debug)] {
                reply: String,
                server_counter: u64,
            };

            #[derive(Debug)]
            add {
                a: i32,
                b: i32,
                multiplier: i32,
            } -> #[derive(Debug)] {
                result: i32,
                calculation_count: u64,
            };

            #[derive(Debug)]
            increment_counter {
                amount: u64,
            } -> #[derive(Debug)] {
                new_value: u64,
            };

            #[derive(Debug)]
            ping {
                timestamp: u64,
            };

            #[derive(Debug)]
            shutdown;
        }
    }

    // Define CLIENT RPC protocol (what client can receive)
    socker::rpc::protocol! {
        pub mod client_rpc {
            #[derive(Debug)]
            notify {
                notification: String,
                priority: u8,
            } -> #[derive(Debug)] {
                received: bool,
            };

            #[derive(Debug)]
            get_client_status -> #[derive(Debug)] {
                online: bool,
                client_counter: u64,
                uptime_seconds: u64,
            };

            #[derive(Debug)]
            update_client_counter {
                new_value: u64,
            };

            #[derive(Debug)]
            request_heartbeat {
                interval_ms: u64,
            } -> #[derive(Debug)] {
                accepted: bool,
            };
        }
    }

    #[derive(Clone)]
    struct TestServerHandler {
        counter: SharedCounter,
        client: client_rpc::Sender,
        calculation_count: Arc<AtomicU64>,
        start_time: Arc<std::time::Instant>,
        notifications_sent: Arc<AtomicU64>,
    }

    impl server_rpc::Receive for TestServerHandler {
        async fn echo(
            &self,
            message: String,
            client_id: u64,
        ) -> anyhow::Result<server_rpc::echo::Response> {
            let current_count = self.counter.current();
            println!(
                "Server echoing '{message}' from client {client_id}, counter: {current_count}"
            );

            // Send a notification back to client
            let notify_result = self
                .client
                .send(client_rpc::notify::Request {
                    notification: format!("Server processed echo from client {client_id}"),
                    priority: 1,
                })
                .await;

            if notify_result.is_ok() {
                self.notifications_sent.fetch_add(1, Ordering::SeqCst);
            }

            Ok(server_rpc::echo::Response {
                reply: format!("Echo: {} (processed by server)", message),
                server_counter: current_count,
            })
        }

        async fn add(
            &self,
            a: i32,
            b: i32,
            multiplier: i32,
        ) -> anyhow::Result<server_rpc::add::Response> {
            let calc_count = self.calculation_count.fetch_add(1, Ordering::SeqCst) + 1;
            let result = (a + b) * multiplier;

            println!(
                "Server calculating: ({} + {}) * {} = {}, calc #{}",
                a, b, multiplier, result, calc_count
            );

            Ok(server_rpc::add::Response {
                result,
                calculation_count: calc_count,
            })
        }

        async fn increment_counter(
            &self,
            amount: u64,
        ) -> anyhow::Result<server_rpc::increment_counter::Response> {
            let new_value = self.counter.add(amount) + amount;
            println!(
                "Server counter incremented by {}, new value: {}",
                amount, new_value
            );

            // Notify client of counter change
            let _ = self
                .client
                .send(client_rpc::update_client_counter::Request { new_value })
                .await;

            Ok(server_rpc::increment_counter::Response { new_value })
        }

        async fn ping(&self, timestamp: u64) -> anyhow::Result<()> {
            let current_time = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;

            println!(
                "Server received ping with timestamp: {}, current: {}, latency: {}ms",
                timestamp,
                current_time,
                current_time.saturating_sub(timestamp)
            );

            // Request heartbeat from client
            let heartbeat_response = self
                .client
                .send(client_rpc::request_heartbeat::Request { interval_ms: 1000 })
                .await;
            match heartbeat_response {
                Ok(response) => {
                    println!("Client heartbeat request accepted: {}", response.accepted)
                }
                Err(e) => println!("Failed to request heartbeat: {e}"),
            }

            Ok(())
        }

        async fn shutdown(&self) -> anyhow::Result<()> {
            let uptime = self.start_time.elapsed().as_secs();
            let final_count = self.counter.current();
            let total_calcs = self.calculation_count.load(Ordering::SeqCst);
            let notifications = self.notifications_sent.load(Ordering::SeqCst);

            println!(
                "Server shutting down after {uptime}s uptime. Final counter: {final_count}, calculations: {total_calcs}, notifications: {notifications}"
            );
            Ok(())
        }
    }

    #[derive(Clone)]
    struct TestClientHandler {
        counter: SharedCounter,
        start_time: Arc<std::time::Instant>,
        notifications_received: Arc<AtomicU64>,
        heartbeat_requests: Arc<AtomicU64>,
    }

    impl client_rpc::Receive for TestClientHandler {
        async fn notify(
            &self,
            notification: String,
            priority: u8,
        ) -> anyhow::Result<client_rpc::notify::Response> {
            let count = self.notifications_received.fetch_add(1, Ordering::SeqCst) + 1;
            println!(
                "Client received notification #{} (priority {}): {}",
                count, priority, notification
            );

            // Increment our counter when we receive notifications
            self.counter.next();

            Ok(client_rpc::notify::Response { received: true })
        }

        async fn get_client_status(
            &self,
        ) -> anyhow::Result<client_rpc::get_client_status::Response> {
            let uptime = self.start_time.elapsed().as_secs();
            let current_counter = self.counter.current();

            println!("Client status requested - counter: {current_counter}, uptime: {uptime}s");

            Ok(client_rpc::get_client_status::Response {
                online: true,
                client_counter: current_counter,
                uptime_seconds: uptime,
            })
        }

        async fn update_client_counter(&self, new_value: u64) -> anyhow::Result<()> {
            let old_value = self.counter.current();
            self.counter.set(new_value);
            println!("Client counter updated from {} to {}", old_value, new_value);
            Ok(())
        }

        async fn request_heartbeat(
            &self,
            interval_ms: u64,
        ) -> anyhow::Result<client_rpc::request_heartbeat::Response> {
            let count = self.heartbeat_requests.fetch_add(1, Ordering::SeqCst) + 1;
            println!(
                "Client received heartbeat request #{} with interval {}ms",
                count, interval_ms
            );

            // Accept heartbeat if interval is reasonable (between 100ms and 10s)
            let accepted = interval_ms >= 100 && interval_ms <= 10000;

            Ok(client_rpc::request_heartbeat::Response { accepted })
        }
    }

    struct TestRpcServerHandler {
        client_tx: mpsc::UnboundedSender<client_rpc::Sender>,
        start_time: Arc<std::time::Instant>,
    }

    impl HandleRpcServer for TestRpcServerHandler {
        type ReceiveRpc = server_rpc::Receiver<TestServerHandler>;
        type SendRpc = client_rpc::Sender;

        async fn on_rpc_connect(&self, rpc_sender: &Self::SendRpc) -> Self::ReceiveRpc {
            println!("New client connected to server");
            let _ = self.client_tx.send(rpc_sender.clone());

            server_rpc::Receiver::new(TestServerHandler {
                counter: SharedCounter::new(1000),
                client: rpc_sender.clone(),
                calculation_count: Arc::new(AtomicU64::new(0)),
                start_time: self.start_time.clone(),
                notifications_sent: Arc::new(AtomicU64::new(0)),
            })
        }
    }

    // Helper function to setup kerf logging
    fn setup_kerf_logging() {
        let config = Config::empty()
            .with_tab("console", Match::info().all_modules());
        if let Ok(kerf) = Kerf::init(config) {
            let _ = kerf.set_stdout_callback();
        }
    }

    // Helper function to generate temp file path
    async fn generate_temp_file() -> String {
        use std::env;
        let temp_dir = env::temp_dir();
        let file_name = format!("socker_test_{}", uuid::Uuid::new_v4());
        temp_dir.join(file_name).to_string_lossy().to_string()
    }

    #[tokio::test]
    // @flow req="rpc-protocol:type-safe-rpc client-server-architecture:connection-management packet-handling:trait-based-handlers"
    async fn test_comprehensive_bidirectional_rpc() {
        setup_kerf_logging();

        let path = generate_temp_file().await;
        let (client_tx, mut client_rx) = mpsc::unbounded_channel();
        let (ready_tx, ready_rx) = oneshot::channel();
        let server_start_time = Arc::new(std::time::Instant::now());

        // Start server
        let server_handler = TestRpcServerHandler {
            client_tx,
            start_time: server_start_time.clone(),
        };

        let server_path = path.clone();
        let server_task = tokio::spawn(async move {
            let _server =
                RpcServer::bind_unix(&socker::rpc::SocketAddr::file(&server_path), server_handler);
            let _ = ready_tx.send(());
            tokio::time::sleep(Duration::from_secs(15)).await;
        });

        // Wait for server to be ready
        ready_rx.await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let client_start_time = Arc::new(std::time::Instant::now());

        // Create client handler that implements ReceiveClientRpc
        let client_handler = client_rpc::Receiver::new(TestClientHandler {
            counter: SharedCounter::new(500),
            start_time: client_start_time.clone(),
            notifications_received: Arc::new(AtomicU64::new(0)),
            heartbeat_requests: Arc::new(AtomicU64::new(0)),
        });

        // Create client with the receiver
        let client: RpcClient<server_rpc::Sender> =
            RpcClient::connect_unix(socker::rpc::SocketAddr::file(&path), client_handler)
                .await
                .unwrap();

        println!("=== Starting comprehensive RPC test ===");

        // Test 1: Echo with client identification
        println!("\n--- Test 1: Echo functionality ---");
        let echo_response = client
            .sender
            .send(server_rpc::echo::Request {
                message: "Hello from comprehensive test!".to_string(),
                client_id: 12345,
            })
            .await
            .unwrap();

        assert_eq!(
            echo_response.reply,
            "Echo: Hello from comprehensive test! (processed by server)"
        );
        assert_eq!(echo_response.server_counter, 1000);
        println!("✓ Echo test passed");

        // Test 2: Multiple calculations
        println!("\n--- Test 2: Calculation functionality ---");
        let calculations = vec![
            (10, 5, 2, 30),  // (10 + 5) * 2 = 30
            (7, 3, 4, 40),   // (7 + 3) * 4 = 40
            (-5, 15, 3, 30), // (-5 + 15) * 3 = 30
        ];

        for (i, (a, b, multiplier, expected)) in calculations.into_iter().enumerate() {
            let add_response = client
                .sender
                .send(server_rpc::add::Request { a, b, multiplier })
                .await
                .unwrap();

            assert_eq!(add_response.result, expected);
            assert_eq!(add_response.calculation_count, (i + 1) as u64);
            println!(
                "✓ Calculation {}: ({} + {}) * {} = {}",
                i + 1,
                a,
                b,
                multiplier,
                expected
            );
        }

        // Test 3: Counter manipulation
        println!("\n--- Test 3: Counter functionality ---");
        let increment_amounts = [50, 25, 100];
        let mut expected_counter = 1000u64;

        for (i, amount) in increment_amounts.iter().enumerate() {
            expected_counter += amount;
            let counter_response = client
                .sender
                .send(server_rpc::increment_counter::Request { amount: *amount })
                .await
                .unwrap();

            assert_eq!(counter_response.new_value, expected_counter);
            println!(
                "✓ Counter increment {}: +{} = {}",
                i + 1,
                amount,
                expected_counter
            );
        }

        // Test 4: Ping with timestamp
        println!("\n--- Test 4: Ping functionality ---");
        let ping_timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        client
            .sender
            .send(server_rpc::ping::Request {
                timestamp: ping_timestamp,
            })
            .await
            .unwrap();
        println!("✓ Ping sent with timestamp: {ping_timestamp}");

        // Wait for server to get client connection for bidirectional testing
        if let Some(server_to_client) = client_rx.recv().await {
            println!("\n--- Test 5: Server -> Client communication ---");

            // Test server sending notification to client
            let notify_response = server_to_client
                .send(client_rpc::notify::Request {
                    notification: "Test notification from server".to_string(),
                    priority: 5,
                })
                .await
                .unwrap();
            assert!(notify_response.received);
            println!("✓ Server notification sent and acknowledged");

            // Test getting client status
            let status_response = server_to_client
                .send(client_rpc::get_client_status::Request)
                .await
                .unwrap();
            assert!(status_response.online);
            assert!(status_response.client_counter >= 500); // Started at 500, may have incremented
            println!(
                "✓ Client status: online={}, counter={}, uptime={}s",
                status_response.online,
                status_response.client_counter,
                status_response.uptime_seconds
            );

            // Test updating client counter
            server_to_client
                .send(client_rpc::update_client_counter::Request { new_value: 2000 })
                .await
                .unwrap();
            println!("✓ Client counter updated to 2000");

            // Verify the update took effect
            let updated_status = server_to_client
                .send(client_rpc::get_client_status::Request)
                .await
                .unwrap();
            assert_eq!(updated_status.client_counter, 2000);
            println!(
                "✓ Counter update verified: {}",
                updated_status.client_counter
            );

            // Test heartbeat request
            let heartbeat_response = server_to_client
                .send(client_rpc::request_heartbeat::Request { interval_ms: 5000 })
                .await
                .unwrap();
            assert!(heartbeat_response.accepted);
            println!("✓ Heartbeat request accepted");

            // Test invalid heartbeat request
            let invalid_heartbeat = server_to_client
                .send(client_rpc::request_heartbeat::Request { interval_ms: 50 })
                .await
                .unwrap();
            assert!(!invalid_heartbeat.accepted);
            println!("✓ Invalid heartbeat request properly rejected");
        }

        // Test 6: Fire-and-forget message
        println!("\n--- Test 6: Fire-and-forget functionality ---");
        client
            .sender
            .send(server_rpc::shutdown::Request)
            .await
            .unwrap();
        println!("✓ Shutdown signal sent");

        // Give some time for async operations to complete
        tokio::time::sleep(Duration::from_millis(500)).await;

        server_task.abort();
        println!("\n=== All tests completed successfully! ===");
    }

    #[tokio::test]
    // @flow req="async-connection-management:concurrent-client-handling client-server-architecture:connection-management"
    async fn test_multiple_concurrent_clients() {
        setup_kerf_logging();

        let path = generate_temp_file().await;
        let (client_tx, mut client_rx) = mpsc::unbounded_channel();
        let (ready_tx, ready_rx) = oneshot::channel();

        // Start server
        let server_handler = TestRpcServerHandler {
            client_tx,
            start_time: Arc::new(std::time::Instant::now()),
        };

        let server_path = path.clone();
        let server_task = tokio::spawn(async move {
            let _server =
                RpcServer::bind_unix(&socker::rpc::SocketAddr::file(&server_path), server_handler);
            let _ = ready_tx.send(());
            tokio::time::sleep(Duration::from_secs(10)).await;
        });

        ready_rx.await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        println!("=== Testing multiple concurrent clients ===");

        // Create multiple clients concurrently
        let num_clients = 3;
        let mut client_tasks = Vec::new();

        for client_id in 0..num_clients {
            let client_path = path.clone();
            let task = tokio::spawn(async move {
                let client_handler = client_rpc::Receiver::new(TestClientHandler {
                    counter: SharedCounter::new(client_id * 100),
                    start_time: Arc::new(std::time::Instant::now()),
                    notifications_received: Arc::new(AtomicU64::new(0)),
                    heartbeat_requests: Arc::new(AtomicU64::new(0)),
                });

                let client: RpcClient<server_rpc::Sender> = RpcClient::connect_unix(
                    socker::rpc::SocketAddr::file(&client_path),
                    client_handler,
                )
                .await
                .unwrap();

                // Each client sends unique messages
                let echo_response = client
                    .sender
                    .send(server_rpc::echo::Request {
                        message: format!("Hello from client {client_id}"),
                        client_id,
                    })
                    .await
                    .unwrap();

                assert!(echo_response.reply.contains(&format!("client {client_id}")));

                let calc_response = client
                    .sender
                    .send(server_rpc::add::Request {
                        a: client_id as i32 * 10,
                        b: client_id as i32 * 5,
                        multiplier: 2,
                    })
                    .await
                    .unwrap();

                let expected = (client_id as i32 * 10 + client_id as i32 * 5) * 2;
                assert_eq!(calc_response.result, expected);

                println!("✓ Client {client_id} completed successfully");
                client_id
            });
            client_tasks.push(task);
        }

        // Wait for all clients to complete
        let mut completed_clients = Vec::new();
        for task in client_tasks {
            let client_id = task.await.unwrap();
            completed_clients.push(client_id);
        }

        assert_eq!(completed_clients.len() as u64, num_clients);
        println!("✓ All {num_clients} clients completed successfully");

        // Verify server received all client connections
        let mut server_clients = Vec::new();
        for _ in 0..num_clients {
            if let Some(client) = client_rx.recv().await {
                server_clients.push(client);
            }
        }

        assert_eq!(server_clients.len() as u64, num_clients);
        println!(
            "✓ Server received {} client connections",
            server_clients.len()
        );

        server_task.abort();
        println!("=== Multiple client test completed successfully! ===");
    }
}
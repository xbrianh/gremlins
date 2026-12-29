use super::super::{accept_loop, run_registry::RunRegistry};
use crate::executor::socket::{self, GremlinsDaemonLock};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::BufReader;
use tokio::net::UnixStream;
use tokio::sync::watch;

async fn request(client: &mut BufReader<UnixStream>, request: Value) -> Value {
    socket::write_json_line(client.get_mut(), &request)
        .await
        .unwrap();
    socket::read_json_line(client).await.unwrap().unwrap()
}

#[tokio::test]
async fn idle_shutdown_serves_backlogged_clients_then_exits() {
    let _sandbox = crate::test_support::Sandbox::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        let root = tempfile::tempdir().unwrap();
        let state_root = root.path().to_path_buf();
        let lock = GremlinsDaemonLock::try_acquire(&state_root)
            .unwrap()
            .unwrap();
        let listener = socket::bind_socket(&state_root).unwrap();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown.clone()));

        // Complete connect before signalling, without ever polling the accept loop.
        let client =
            std::os::unix::net::UnixStream::connect(socket::socket_path(&state_root)).unwrap();
        client.set_nonblocking(true).unwrap();
        let mut client = BufReader::new(UnixStream::from_std(client).unwrap());
        registry.check_idle();
        let daemon_root = state_root.clone();
        let mut daemon = Box::pin(async move {
            let _lock = lock;
            accept_loop(listener, daemon_root, registry, shutdown_rx).await;
        });

        // Drive the shutdown branch through backlog collection and rebinding.
        assert!(futures::poll!(&mut daemon).is_pending());
        let daemon = tokio::spawn(daemon);
        assert_eq!(
            request(&mut client, json!({"op": "version"})).await,
            json!({"type": "ok", "version": crate::VERSION})
        );
        // An old idle notification must not disconnect an accepted client.
        shutdown.send(true).unwrap();
        let reply = request(&mut client, json!({"op": "status", "id": "missing"})).await;
        assert_eq!(reply["type"], "error");

        // The replacement listener is available while the rescued client stays open.
        let mut newcomer = BufReader::new(socket::connect_socket(&state_root).await.unwrap());
        assert_eq!(
            request(&mut newcomer, json!({"op": "version"})).await["type"],
            "ok"
        );
        drop(newcomer);
        drop(client);
        daemon.await.unwrap();
        assert!(!socket::socket_path(&state_root).exists());
        assert!(socket::connect_socket(&state_root).await.is_err());
    })
    .await
    .expect("idle daemon did not serve its clients and exit");
}

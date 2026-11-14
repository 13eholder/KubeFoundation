use std::process::ExitCode;

use kubefoundation_core::{Backend, Config};
use kubefoundation_proto::etcdserverpb::kv_server::KvServer;
use kubefoundation_proto::etcdserverpb::lease_server::LeaseServer;
use kubefoundation_proto::etcdserverpb::maintenance_server::MaintenanceServer;
use kubefoundation_proto::etcdserverpb::watch_server::WatchServer;

const VERSION: &str = env!("CARGO_PKG_VERSION");

const USAGE: &str = "usage: kubefoundation --config <toml>\n       kubefoundation --help\n       kubefoundation --version";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("--help") | Some("-h") => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        Some("--version") => {
            println!("kubefoundation {VERSION}");
            ExitCode::SUCCESS
        }
        Some("--config") => match (args.get(2), args.get(3)) {
            (Some(path), None) => match run(path) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("{error}");
                    ExitCode::FAILURE
                }
            },
            _ => {
                eprintln!("{USAGE}");
                ExitCode::FAILURE
            }
        },
        _ => {
            eprintln!("{USAGE}");
            ExitCode::FAILURE
        }
    }
}

fn run(config_path: &str) -> Result<(), String> {
    let text = std::fs::read_to_string(config_path)
        .map_err(|e| format!("failed to read config {config_path}: {e}"))?;
    let config =
        Config::load(&text).map_err(|e| format!("invalid config: {}", e.to_status().message()))?;

    tracing_subscriber::fmt()
        .json()
        .with_writer(std::io::stderr)
        .init();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to start runtime: {e}"))?;

    let result = runtime.block_on(serve(config));

    drop(runtime);
    result
}

async fn serve(config: Config) -> Result<(), String> {
    let listen = config.listen_client;
    let cluster_id = config.cluster_id;
    let mut backend = Backend::open(config)
        .await
        .map_err(|e| format!("bootstrap failed: {}", e.to_status().message()))?;

    tracing::info!(cluster_id, listen = %listen, "kubefoundation started");

    let shutdown = async {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = async {
                match sigterm.as_mut() {
                    Some(s) => { s.recv().await; },
                    None => std::future::pending::<()>().await,
                }
            } => {},
        }
    };

    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tonic::transport::Server::builder()
        .add_service(KvServer::new(backend.kv_service()))
        .add_service(LeaseServer::new(backend.lease_service()))
        .add_service(WatchServer::new(backend.watch_service()))
        .add_service(MaintenanceServer::new(backend.maintenance_service()))
        .serve_with_shutdown(listen, async {
            let _ = stopped.await;
        });
    let result = {
        tokio::pin!(server);
        tokio::select! {
            result = &mut server => result.map_err(|e| format!("server error: {e}")),
            result = backend.wait() => {
                backend.request_shutdown();
                let _ = stop.send(());
                let server_result = server.await.map_err(|e| format!("server error: {e}"));
                result
                    .map_err(|e| format!("background error: {}", e.to_status().message()))
                    .and(server_result)
            },
            _ = shutdown => {
                backend.request_shutdown();
                let _ = stop.send(());
                server.await.map_err(|e| format!("server error: {e}"))
            },
        }
    };
    let stopped = backend
        .shutdown()
        .await
        .map_err(|e| format!("shutdown failed: {}", e.to_status().message()));
    tracing::info!("kubefoundation stopped");
    result.and(stopped)
}

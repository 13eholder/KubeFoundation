use std::process::ExitCode;
use std::sync::Arc;

use kubefoundation_core::config::Config;
use kubefoundation_core::fdb;
use kubefoundation_core::service::kv::KvService;
use kubefoundation_core::store::Store;
use kubefoundation_proto::etcdserverpb::kv_server::KvServer;

const VERSION: &str = env!("CARGO_PKG_VERSION");

const USAGE: &str = "usage: kubefoundation --config <yaml>\n       kubefoundation --help\n       kubefoundation --version";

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

fn run(path: &str) -> Result<(), String> {
    let text =
        std::fs::read_to_string(path).map_err(|e| format!("failed to read config {path}: {e}"))?;
    let config =
        Config::load(&text).map_err(|e| format!("invalid config: {}", e.to_status().message()))?;

    tracing_subscriber::fmt()
        .json()
        .with_writer(std::io::stderr)
        .init();

    let (network, db) = fdb::start(&config.cluster_file)
        .map_err(|e| format!("failed to open foundationdb: {e}"))?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to start runtime: {e}"))?;

    let result = runtime.block_on(serve(&config, db));

    drop(runtime);
    drop(network);
    result
}

async fn serve(config: &Config, db: foundationdb::Database) -> Result<(), String> {
    let store = Store::open(db)
        .await
        .map_err(|e| format!("bootstrap failed: {}", e.to_status().message()))?;

    tracing::info!(
        member_id = store.member_id(),
        cluster_id = store.cluster_id(),
        listen = %config.listen_client,
        "kubefoundation started"
    );

    let service = KvService::new(Arc::new(store));
    let kv = KvServer::new(service);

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

    tonic::transport::Server::builder()
        .add_service(kv)
        .serve_with_shutdown(config.listen_client, shutdown)
        .await
        .map_err(|e| format!("server error: {e}"))?;
    tracing::info!("kubefoundation stopped");
    Ok(())
}

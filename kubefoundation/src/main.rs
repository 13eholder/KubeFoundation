use std::process::ExitCode;
use std::sync::Arc;

use kubefoundation_core::config::Config;
use kubefoundation_core::fdb;
use kubefoundation_core::service::kv::KvService;
use kubefoundation_core::store::Foundation;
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
            (Some(path), None) => run(path),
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

fn run(path: &str) -> ExitCode {
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("failed to read config {path}: {e}");
            return ExitCode::FAILURE;
        }
    };
    let config = match Config::load(&text) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("invalid config: {}", e.to_status().message());
            return ExitCode::FAILURE;
        }
    };
    tracing_subscriber::fmt()
        .json()
        .with_writer(std::io::stderr)
        .init();
    let (network, db) = match fdb::start(&config.cluster_file) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("failed to open foundationdb: {e}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(r) => r,
        Err(e) => {
            eprintln!("failed to start runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let code = runtime.block_on(serve(&config, db));
    drop(runtime);
    drop(network);
    code
}

async fn serve(config: &Config, db: foundationdb::Database) -> ExitCode {
    let foundation = match Foundation::open(config, db).await {
        Ok(f) => f,
        Err(e) => {
            eprintln!("bootstrap failed: {}", e.to_status().message());
            return ExitCode::FAILURE;
        }
    };
    tracing::info!(
        member_id = foundation.store.member_id(),
        cluster_id = foundation.store.cluster_id(),
        listen = %config.listen_client,
        "kubefoundation started"
    );
    let service = KvService::new(Arc::new(foundation.store));
    let kv = KvServer::new(service)
        .max_decoding_message_size(kubefoundation_core::service::kv::decode_limit())
        .max_encoding_message_size(config.max_response_bytes);
    let listener = match tokio::net::TcpListener::bind(config.listen_client).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("failed to bind {}: {e}", config.listen_client);
            return ExitCode::FAILURE;
        }
    };
    let incoming = futures::stream::unfold(listener, |l| async move {
        l.accept()
            .await
            .ok()
            .map(|(stream, _)| (Ok::<_, std::io::Error>(stream), l))
    });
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
    match tonic::transport::Server::builder()
        .add_service(kv)
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await
    {
        Ok(()) => {
            tracing::info!("kubefoundation stopped");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("server error: {e}");
            ExitCode::FAILURE
        }
    }
}

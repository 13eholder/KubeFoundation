// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! `kubefoundation` daemon entrypoint: CLI loading, JSON logging, Admin HTTP, active-standby
//! election, tonic gRPC serving, and graceful vs leadership-loss shutdown.

mod admin;

use std::fmt::Display;
use std::future::Future;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use kubefoundation_core::{Backend, ClusterSession, Config};
use kubefoundation_proto::etcdserverpb::kv_server::KvServer;
use kubefoundation_proto::etcdserverpb::lease_server::LeaseServer;
use kubefoundation_proto::etcdserverpb::maintenance_server::MaintenanceServer;
use kubefoundation_proto::etcdserverpb::watch_server::WatchServer;
use metrics_exporter_prometheus::PrometheusHandle;
use tokio::net::TcpListener;

const VERSION: &str = env!("CARGO_PKG_VERSION");
const HTTP2_CONNECTION_WINDOW_BYTES: u32 = 64 * 1024 * 1024;
const HTTP2_STREAM_WINDOW_BYTES: u32 = 4 * 1024 * 1024;
const HTTP2_MAX_FRAME_BYTES: u32 = 64 * 1024;
const HTTP2_MAX_CONCURRENT_STREAMS: u32 = 16_384;
const HTTP2_MAX_PENDING_ACCEPT_RESET_STREAMS: usize = 8192;
const HTTP2_MAX_LOCAL_ERROR_RESET_STREAMS: usize = 16_384;
const LOSS_DRAIN_TIMEOUT: Duration = Duration::from_millis(250);
const GRACEFUL_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
const TCP_KEEPALIVE: Duration = Duration::from_secs(30);
const HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
const HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);
const GRPC_MAX_RECV_OVERHEAD_BYTES: usize = 512 * 1024;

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
    tracing_subscriber::fmt()
        .json()
        .with_writer(std::io::stderr)
        .init();

    let text = std::fs::read_to_string(config_path)
        .map_err(|e| format!("failed to read config {config_path}: {e}"))?;
    let config = Config::load(&text).map_err(|e| format!("invalid config: {e}"))?;

    let metrics_handle = admin::init_metrics()?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to start runtime: {e}"))?;

    let result = runtime.block_on(serve(config, metrics_handle));

    drop(runtime);
    kubefoundation_core::shutdown();
    result
}

async fn serve(config: Config, metrics_handle: PrometheusHandle) -> Result<(), String> {
    let listen = config.listen_client;
    let cluster_id = config.cluster_id;
    let max_decoding_bytes = config
        .server
        .max_request_bytes
        .saturating_add(GRPC_MAX_RECV_OVERHEAD_BYTES);
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);

    let signal_tx = shutdown_tx.clone();
    tokio::spawn(async move {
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
        signal_tx.send_replace(true);
    });

    let session = {
        let mut stop_open = shutdown_rx.clone();
        tokio::select! {
            biased;
            _ = admin::wait_stop(&mut stop_open) => {
                tracing::info!(cluster_id, "kubefoundation stopped during bootstrap");
                return Ok(());
            }
            res = ClusterSession::open(&config) => {
                res.map_err(|e| format!("bootstrap failed: {e}"))?
            }
        }
    };

    let probe = session.admin_probe();
    let ready = Arc::new(AtomicBool::new(false));
    let admin_task = match config.listen_admin {
        Some(addr) => {
            let listener = TcpListener::bind(addr)
                .await
                .map_err(|e| format!("failed to bind admin {addr}: {e}"))?;
            tracing::info!(cluster_id, admin = %addr, "kubefoundation admin listening");
            Some(tokio::spawn(admin::serve(
                listener,
                metrics_handle.clone(),
                probe.clone(),
                Arc::clone(&ready),
                shutdown_rx.clone(),
            )))
        }
        None => None,
    };
    let sampler_task = tokio::spawn(admin::run_sampler(
        metrics_handle,
        probe,
        shutdown_rx.clone(),
    ));

    tracing::info!(cluster_id, "kubefoundation campaigning for leadership");

    let Some(mut backend) = session
        .campaign(shutdown_rx.clone())
        .await
        .map_err(|e| format!("election failed: {e}"))?
    else {
        shutdown_tx.send_replace(true);
        let _ = sampler_task.await;
        if let Some(task) = admin_task {
            let _ = task.await;
        }
        tracing::info!(
            cluster_id,
            "kubefoundation stopped before acquiring leadership"
        );
        return Ok(());
    };

    let result = match TcpListener::bind(listen).await {
        Err(error) => {
            backend.request_shutdown();
            Err(format!("failed to bind client {listen}: {error}"))
        }
        Ok(listener) => {
            let incoming = tonic::transport::server::TcpIncoming::from(listener)
                .with_nodelay(Some(true))
                .with_keepalive(Some(TCP_KEEPALIVE));
            ready.store(true, Ordering::Release);
            tracing::info!(cluster_id, listen = %listen, "kubefoundation started as leader");

            let shutdown = admin::wait_stop(&mut shutdown_rx);

            let (stop, stopped) = tokio::sync::oneshot::channel();
            let server = tonic::transport::Server::builder()
                .http2_adaptive_window(Some(false))
                .initial_connection_window_size(Some(HTTP2_CONNECTION_WINDOW_BYTES))
                .initial_stream_window_size(Some(HTTP2_STREAM_WINDOW_BYTES))
                .max_frame_size(Some(HTTP2_MAX_FRAME_BYTES))
                .max_concurrent_streams(Some(HTTP2_MAX_CONCURRENT_STREAMS))
                .http2_max_pending_accept_reset_streams(Some(
                    HTTP2_MAX_PENDING_ACCEPT_RESET_STREAMS,
                ))
                .http2_max_local_error_reset_streams(Some(HTTP2_MAX_LOCAL_ERROR_RESET_STREAMS))
                .http2_keepalive_interval(Some(HTTP2_KEEPALIVE_INTERVAL))
                .http2_keepalive_timeout(Some(HTTP2_KEEPALIVE_TIMEOUT))
                .add_service(
                    KvServer::new(backend.kv_service())
                        .max_decoding_message_size(max_decoding_bytes),
                )
                .add_service(
                    LeaseServer::new(backend.lease_service())
                        .max_decoding_message_size(max_decoding_bytes),
                )
                .add_service(
                    WatchServer::new(backend.watch_service())
                        .max_decoding_message_size(max_decoding_bytes),
                )
                .add_service(
                    MaintenanceServer::new(backend.maintenance_service())
                        .max_decoding_message_size(max_decoding_bytes),
                )
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = stopped.await;
                });
            tokio::pin!(server);
            supervise(&mut backend, &ready, &mut server, shutdown, stop).await
        }
    };
    shutdown_tx.send_replace(true);
    let stopped = backend
        .shutdown()
        .await
        .map_err(|e| format!("shutdown failed: {e}"));
    let _ = sampler_task.await;
    if let Some(task) = admin_task {
        let _ = task.await;
    }
    tracing::info!("kubefoundation stopped");
    combine(result, stopped)
}

fn combine(primary: Result<(), String>, cleanup: Result<(), String>) -> Result<(), String> {
    match (primary, cleanup) {
        (Err(first), Err(second)) => Err(format!("{first}; {second}")),
        (first, second) => first.and(second),
    }
}

async fn supervise<F, E>(
    backend: &mut Backend,
    ready: &AtomicBool,
    server: &mut F,
    shutdown: impl Future<Output = ()>,
    stop: tokio::sync::oneshot::Sender<()>,
) -> Result<(), String>
where
    F: Future<Output = Result<(), E>> + Unpin,
    E: Display,
{
    let failure = tokio::select! {
        biased;
        result = backend.wait() => Some(result),
        result = &mut *server => {
            ready.store(false, Ordering::Release);
            return result.map_err(|e| format!("server error: {e}"));
        }
        _ = shutdown => None,
    };
    ready.store(false, Ordering::Release);
    let _ = stop.send(());
    let result = match failure {
        Some(result) => result,
        None => {
            // Graceful shutdown: close Watch streams while keeping `publisher` and `renewer` alive
            // so in-flight unary RPCs can drain for up to `GRACEFUL_DRAIN_TIMEOUT` (5s).
            backend.start_drain();
            tokio::select! {
                biased;
                result = backend.wait() => result,
                result = drain_server(server, GRACEFUL_DRAIN_TIMEOUT) => return result,
            }
        }
    };
    // Leadership loss or worker failure: shed traffic quickly within `LOSS_DRAIN_TIMEOUT` (250ms).
    let drained = drain_server(server, LOSS_DRAIN_TIMEOUT).await;
    combine(
        result.map_err(|e| format!("background error: {e}")),
        drained,
    )
}

async fn drain_server<F, E>(server: &mut F, timeout: Duration) -> Result<(), String>
where
    F: Future<Output = Result<(), E>> + Unpin,
    E: Display,
{
    match tokio::time::timeout(timeout, server).await {
        Ok(res) => res.map_err(|e| format!("server error: {e}")),
        Err(_) => {
            tracing::warn!(?timeout, "timed out draining gRPC server");
            Ok(())
        }
    }
}

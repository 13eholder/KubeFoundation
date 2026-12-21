// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Admin HTTP/1 server (`/healthz`, `/readyz`, `/metrics`) and periodic FDB metrics sampler.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use kubefoundation_core::AdminProbe;
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;

const DURATION_BUCKETS: &[f64] = &[
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];
const BYTE_BUCKETS: &[f64] = &[
    64.0,
    256.0,
    1024.0,
    4096.0,
    16_384.0,
    65_536.0,
    262_144.0,
    1_048_576.0,
    4_194_304.0,
    10_485_760.0,
];
const ATTEMPT_BUCKETS: &[f64] = &[1.0, 2.0, 3.0, 4.0, 5.0, 6.0];

const HEALTH_TIMEOUT: Duration = Duration::from_secs(1);
const SAMPLE_INTERVAL: Duration = Duration::from_secs(2);
const SAMPLE_TIMEOUT: Duration = Duration::from_secs(1);
const ADMIN_MAX_CONNECTIONS: usize = 64;
const ADMIN_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);
const PROM_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

pub(crate) fn init_metrics() -> Result<PrometheusHandle, String> {
    let handle = PrometheusBuilder::new()
        .set_buckets_for_metric(Matcher::Suffix("_seconds".to_string()), DURATION_BUCKETS)
        .map_err(|e| format!("invalid duration buckets: {e}"))?
        .set_buckets_for_metric(Matcher::Suffix("_bytes".to_string()), BYTE_BUCKETS)
        .map_err(|e| format!("invalid byte buckets: {e}"))?
        .set_buckets_for_metric(
            Matcher::Full("kubefoundation_tx_attempts".to_string()),
            ATTEMPT_BUCKETS,
        )
        .map_err(|e| format!("invalid attempt buckets: {e}"))?
        .install_recorder()
        .map_err(|e| format!("failed to install metrics recorder: {e}"))?;
    kubefoundation_core::register_metric_descriptions();
    Ok(handle)
}

pub(crate) async fn serve(
    listener: TcpListener,
    handle: PrometheusHandle,
    probe: AdminProbe,
    ready: Arc<AtomicBool>,
    mut stop: watch::Receiver<bool>,
) {
    let mut conns = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = wait_stop(&mut stop) => break,
            Some(_) = conns.join_next(), if !conns.is_empty() => {}
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(conn) => conn,
                    Err(error) => {
                        tracing::warn!("admin accept failed: {error}");
                        continue;
                    }
                };
                if conns.len() >= ADMIN_MAX_CONNECTIONS {
                    drop(stream);
                    continue;
                }
                let io = TokioIo::new(stream);
                let handle = handle.clone();
                let probe = probe.clone();
                let ready = Arc::clone(&ready);
                conns.spawn(async move {
                    let svc = service_fn(move |req| {
                        route(req, handle.clone(), probe.clone(), Arc::clone(&ready))
                    });
                    if let Err(error) = http1::Builder::new()
                        .timer(TokioTimer::new())
                        .header_read_timeout(ADMIN_HEADER_READ_TIMEOUT)
                        .serve_connection(io, svc)
                        .await
                    {
                        tracing::debug!("admin connection closed: {error}");
                    }
                });
            }
        }
    }
    conns.abort_all();
    while conns.join_next().await.is_some() {}
}

pub(crate) async fn run_sampler(
    handle: PrometheusHandle,
    probe: AdminProbe,
    mut stop: watch::Receiver<bool>,
) {
    let mut ticks = tokio::time::interval(SAMPLE_INTERVAL);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = wait_stop(&mut stop) => return,
            _ = ticks.tick() => {}
        }
        tokio::select! {
            biased;
            _ = wait_stop(&mut stop) => return,
            _ = tokio::time::timeout(SAMPLE_TIMEOUT, probe.sample_client_metrics()) => {}
        }
        handle.run_upkeep();
    }
}

async fn route(
    req: Request<Incoming>,
    handle: PrometheusHandle,
    probe: AdminProbe,
    ready: Arc<AtomicBool>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let resp = match (req.method(), req.uri().path()) {
        (&Method::GET, "/metrics") => text_response(
            StatusCode::OK,
            PROM_CONTENT_TYPE,
            Bytes::from(handle.render()),
        ),
        (&Method::GET, "/healthz") => {
            match tokio::time::timeout(HEALTH_TIMEOUT, probe.health_check()).await {
                Ok(Ok(())) => text_response(
                    StatusCode::OK,
                    "text/plain; charset=utf-8",
                    Bytes::from_static(b"ok\n"),
                ),
                _ => text_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "text/plain; charset=utf-8",
                    Bytes::from_static(b"unhealthy\n"),
                ),
            }
        }
        (&Method::GET, "/readyz") => {
            if ready.load(Ordering::Acquire) {
                text_response(
                    StatusCode::OK,
                    "text/plain; charset=utf-8",
                    Bytes::from_static(b"ready\n"),
                )
            } else {
                text_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "text/plain; charset=utf-8",
                    Bytes::from_static(b"not ready\n"),
                )
            }
        }
        _ => text_response(
            StatusCode::NOT_FOUND,
            "text/plain; charset=utf-8",
            Bytes::from_static(b"not found\n"),
        ),
    };
    Ok(resp)
}

fn text_response(status: StatusCode, content_type: &str, body: Bytes) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .body(Full::new(body))
        .expect("valid static response")
}

pub(crate) async fn wait_stop(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|&v| v).await;
}

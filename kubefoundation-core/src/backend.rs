// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Top-level cluster session, active leader assembly, admin probing, and worker supervision.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::{JoinError, JoinSet};

use crate::cluster_meta::ClusterDb;
use crate::commit::CommitTracker;
use crate::compactor::{self, Compactor};
use crate::config::{CompactorConfig, ElectionConfig, MvccConfig, WatchConfig};
use crate::election::{self, Leadership};
use crate::fdb::{self, Fdb};
use crate::lessor::{self, Lessor};
use crate::metrics::record_main_thread_busyness;
use crate::mvcc::Mvcc;
use crate::service::{HeaderCtx, KvService, LeaseService, MaintenanceService, WatchService};
use crate::watcher::Watcher;
use crate::{Config, Error, util};

#[derive(Clone, Copy)]
struct BackendConfig {
    election: ElectionConfig,
    mvcc: MvccConfig,
    compactor: CompactorConfig,
    watch: WatchConfig,
    max_request_bytes: usize,
}

/// Lightweight FDB liveness and client-metrics handle usable before leader election completes.
#[derive(Clone)]
pub struct AdminProbe {
    db: Fdb,
}

impl AdminProbe {
    /// Performs a FoundationDB no-op health check across all database handles.
    pub async fn health_check(&self) -> Result<(), Error> {
        self.db.health_check().await.map_err(Error::from)
    }

    /// Samples maximum FDB client main-thread busyness into Prometheus metrics.
    pub async fn sample_client_metrics(&self) {
        if let Ok(busyness) = self.db.main_thread_busyness().await {
            record_main_thread_busyness(busyness);
        }
    }
}

/// Bootstrapped FDB cluster session ready to participate in active-standby leader election.
pub struct ClusterSession {
    cluster: ClusterDb,
    cluster_id: u64,
    config: BackendConfig,
}

impl ClusterSession {
    /// Returns an [`AdminProbe`] sharing the session's FDB handles.
    pub fn admin_probe(&self) -> AdminProbe {
        AdminProbe {
            db: self.cluster.db.clone(),
        }
    }

    /// Validates `config`, boots the FDB network singleton, and verifies cluster metadata.
    pub async fn open(config: &Config) -> Result<Self, Error> {
        config.validate()?;
        let databases = fdb::start(&config.fdb)?;
        let db = Fdb::new(databases);
        let cluster = ClusterDb::open(db, config.cluster_id).await?;
        Ok(Self {
            cluster,
            cluster_id: config.cluster_id,
            config: BackendConfig {
                election: config.election,
                mvcc: config.mvcc,
                compactor: config.compactor,
                watch: config.watch,
                max_request_bytes: config.server.max_request_bytes,
            },
        })
    }

    /// Campaigns until acquiring leadership and confirming the first heartbeat, returning `Ok(None)`
    /// if `stop` fires first. Steps down if cancelled or if startup confirmation fails after winning.
    pub async fn campaign(self, mut stop: watch::Receiver<bool>) -> Result<Option<Backend>, Error> {
        let Some(leadership) = election::campaign_until_leader(
            &self.cluster.db,
            &self.cluster.layout,
            self.config.election,
            stop.clone(),
        )
        .await?
        else {
            return Ok(None);
        };
        let cluster = self.cluster.clone();
        let fence = Arc::clone(&leadership.fence);
        let release_leadership = || async {
            if !fence.is_lost()
                && election::step_down(&cluster.db, &cluster.layout, &fence)
                    .await
                    .is_err()
            {
                fence.mark_lost();
            }
        };
        tokio::select! {
            biased;
            _ = util::wait_flag(&mut stop) => {
                release_leadership().await;
                Ok(None)
            }
            res = Backend::open_leader(
                self.cluster,
                self.cluster_id,
                leadership,
                self.config,
            ) => {
                if res.is_err() {
                    release_leadership().await;
                }
                res.map(Some)
            }
        }
    }
}

struct TaskGroup {
    stop: watch::Sender<bool>,
    drain: watch::Sender<bool>,
    tasks: JoinSet<TaskExit>,
}

impl TaskGroup {
    fn new(stop: watch::Sender<bool>, drain: watch::Sender<bool>) -> Self {
        Self {
            stop,
            drain,
            tasks: JoinSet::new(),
        }
    }

    fn spawn<F>(&mut self, name: &'static str, fut: F)
    where
        F: Future<Output = Result<(), Error>> + Send + 'static,
    {
        self.tasks.spawn(async move { (name, fut.await) });
    }

    fn start_drain(&self) {
        self.drain.send_replace(true);
    }

    fn request_stop(&self) {
        self.drain.send_replace(true);
        self.stop.send_replace(true);
    }

    async fn wait(&mut self, lost: &mut watch::Receiver<bool>) -> Result<(), Error> {
        let result = tokio::select! {
            biased;
            Some(joined) = self.tasks.join_next() => join_result(joined).and_then(|name| {
                Err(Error::Internal(format!("background task {name} exited unexpectedly")))
            }),
            _ = util::wait_flag(lost) => Err(Error::LeadershipLost),
        };
        self.request_stop();
        result
    }

    async fn shutdown(&mut self) -> Result<(), Error> {
        self.request_stop();
        let mut first = Ok(());
        while let Some(joined) = self.tasks.join_next().await {
            if let Err(err) = join_result(joined)
                && !matches!(err, Error::LeadershipLost)
                && first.is_ok()
            {
                first = Err(err);
            }
        }
        first
    }
}

impl Drop for TaskGroup {
    fn drop(&mut self) {
        // Fallback cancellation if `Backend::shutdown` was not awaited.
        self.request_stop();
        self.tasks.abort_all();
    }
}

/// Active leader backend exposing gRPC services and supervising the four background loops
/// (`publisher`, `reaper`, `compactor`, and `renewer`).
pub struct Backend {
    mvcc: Arc<Mvcc>,
    lessor: Arc<Lessor>,
    compactor: Arc<Compactor>,
    cluster: ClusterDb,
    header: HeaderCtx,
    max_request_bytes: usize,
    leadership: Leadership,
    watcher: Arc<Watcher>,
    tasks: TaskGroup,
}

impl Backend {
    async fn open_leader(
        cluster: ClusterDb,
        cluster_id: u64,
        mut leadership: Leadership,
        config: BackendConfig,
    ) -> Result<Self, Error> {
        let epoch = leadership.fence.epoch();
        let header = HeaderCtx::new(cluster_id, epoch);
        let self_fence = Duration::from_millis(config.election.self_fence_ms);
        let remaining = leadership.remaining_or_lost(self_fence)?;

        let (stop, receiver) = watch::channel(false);
        let (drain, drain_rx) = watch::channel(false);
        let (head, compact) = match tokio::time::timeout(remaining, Mvcc::read_head(&cluster)).await
        {
            Ok(Ok(pair)) => pair,
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                leadership.fence.mark_lost();
                return Err(Error::LeadershipLost);
            }
        };
        let commit_tracker = Arc::new(CommitTracker::new(head, config.watch.publish_buffer_bytes));
        let mvcc = Arc::new(Mvcc::open_leader(
            cluster.clone(),
            Arc::clone(&leadership.fence),
            config.mvcc,
            Arc::clone(&commit_tracker),
            compact,
        ));
        let lessor = Arc::new(Lessor::new(Arc::clone(&mvcc)));
        let compactor = Arc::new(Compactor::new(
            Arc::clone(&mvcc),
            receiver.clone(),
            config.compactor,
        ));
        let watcher = Arc::new(Watcher::new(
            Arc::clone(&mvcc),
            commit_tracker,
            head,
            receiver.clone(),
            drain_rx,
            config.watch,
        ));

        let anchor =
            election::confirm_leader(&cluster.db, &cluster.layout, &leadership, self_fence).await?;
        leadership.lease_anchor = anchor;

        let mut tasks = TaskGroup::new(stop, drain);
        tasks.spawn(
            "publisher",
            crate::watcher::run_publisher(Arc::clone(&watcher)),
        );
        tasks.spawn(
            "reaper",
            lessor::run_reaper(Arc::clone(&lessor), receiver.clone()),
        );
        tasks.spawn(
            "compactor",
            compactor::run_compactor(Arc::clone(&compactor), receiver.clone()),
        );
        tasks.spawn(
            "renewer",
            election::run_renewer(
                cluster.db.clone(),
                cluster.layout.clone(),
                leadership.clone(),
                config.election,
                receiver,
            ),
        );

        Ok(Self {
            mvcc,
            lessor,
            compactor,
            cluster,
            header,
            max_request_bytes: config.max_request_bytes,
            leadership,
            watcher,
            tasks,
        })
    }

    pub fn kv_service(&self) -> KvService {
        KvService::new(
            Arc::clone(&self.mvcc),
            Arc::clone(&self.compactor),
            self.header,
            self.max_request_bytes,
        )
    }

    pub fn lease_service(&self) -> LeaseService {
        LeaseService::new(Arc::clone(&self.lessor), self.header)
    }

    pub fn watch_service(&self) -> WatchService {
        WatchService::new(Arc::clone(&self.watcher), self.header)
    }

    pub fn maintenance_service(&self) -> MaintenanceService {
        MaintenanceService::new(Arc::clone(&self.mvcc), self.header)
    }

    /// Disconnects active Watch streams while keeping `publisher` and `renewer` alive to drain unary RPCs.
    pub fn start_drain(&self) {
        self.tasks.start_drain();
    }

    /// Signals all background workers and Watch streams to stop without awaiting termination.
    pub fn request_shutdown(&self) {
        self.tasks.request_stop();
    }

    /// Waits until leadership is lost or any background worker exits unexpectedly.
    pub async fn wait(&mut self) -> Result<(), Error> {
        let mut lost = self.leadership.fence.subscribe();
        self.tasks.wait(&mut lost).await
    }

    /// Stops all background workers and writes `LEADER_STATE_VACANT` if leadership was not already lost.
    pub async fn shutdown(mut self) -> Result<(), Error> {
        let tasks = self.tasks.shutdown().await;
        let step_down = if !self.leadership.fence.is_lost() {
            election::step_down(
                &self.cluster.db,
                &self.cluster.layout,
                &self.leadership.fence,
            )
            .await
        } else {
            Ok(())
        };
        if let Err(err) = &step_down {
            tracing::error!("leader step-down failed: {err}");
        }
        tasks.and(step_down)
    }
}

type TaskExit = (&'static str, Result<(), Error>);

fn join_result(result: Result<TaskExit, JoinError>) -> Result<&'static str, Error> {
    match result {
        Ok((name, Ok(()))) => Ok(name),
        Ok((name, Err(err))) => {
            if !matches!(err, Error::LeadershipLost) {
                tracing::error!(task = name, "background task failed: {err}");
            }
            Err(err)
        }
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(Error::Internal(format!("background task failed: {error}"))),
    }
}

#[cfg(test)]
#[path = "../tests/unit/backend.rs"]
mod tests;

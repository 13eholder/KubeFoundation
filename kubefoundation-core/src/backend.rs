use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::{JoinError, JoinSet};

use crate::cluster_meta::ClusterDb;
use crate::commit::CommitTracker;
use crate::compactor::{self, Compactor};
use crate::config::{CompactorConfig, ElectionConfig, LeaseConfig, MvccConfig, WatchConfig};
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
    lease: LeaseConfig,
    watch: WatchConfig,
    max_request_bytes: usize,
}

#[derive(Clone)]
pub struct AdminProbe {
    db: Fdb,
}

impl AdminProbe {
    pub async fn health_check(&self) -> Result<(), Error> {
        self.db.health_check().await.map_err(Error::from)
    }

    pub async fn sample_client_metrics(&self) {
        if let Ok(busyness) = self.db.main_thread_busyness().await {
            record_main_thread_busyness(busyness);
        }
    }
}

pub struct ClusterSession {
    cluster: ClusterDb,
    cluster_id: u64,
    config: BackendConfig,
}

impl ClusterSession {
    pub fn admin_probe(&self) -> AdminProbe {
        AdminProbe {
            db: self.cluster.db.clone(),
        }
    }

    pub async fn open(config: &Config) -> Result<Self, Error> {
        config.validate()?;
        let (network, databases) = fdb::start(&config.fdb)?;
        let db = Fdb::new(databases, network, config.fdb.max_attempts);
        let cluster = ClusterDb::open(db, config.cluster_id).await?;
        Ok(Self {
            cluster,
            cluster_id: config.cluster_id,
            config: BackendConfig {
                election: config.election,
                mvcc: config.mvcc,
                compactor: config.compactor,
                lease: config.lease,
                watch: config.watch,
                max_request_bytes: config.server.max_request_bytes,
            },
        })
    }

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
        let step_down_timeout = Duration::from_millis(self.config.election.step_down_timeout_ms);
        let release_leadership = || async {
            if !fence.is_lost()
                && election::step_down(&cluster.db, &cluster.layout, &fence, step_down_timeout)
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
    tasks: JoinSet<(&'static str, Result<(), Error>)>,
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
        let stop = self.stop.clone();
        let drain = self.drain.clone();
        self.tasks.spawn(async move {
            let result = fut.await;
            drain.send_replace(true);
            stop.send_replace(true);
            (name, result)
        });
    }

    fn start_drain(&self) {
        self.drain.send_replace(true);
    }

    fn request_stop(&self) {
        self.drain.send_replace(true);
        self.stop.send_replace(true);
    }

    async fn wait(&mut self, lost: &mut watch::Receiver<bool>) -> Result<(), Error> {
        let joined = tokio::select! {
            Some(joined) = self.tasks.join_next() => joined,
            _ = util::wait_flag(lost) => {
                self.request_stop();
                return Err(Error::LeadershipLost);
            }
        };
        self.request_stop();
        if *lost.borrow() {
            return Err(Error::LeadershipLost);
        }
        let (name, res) = join_result(joined)?;
        res?;
        Err(Error::Internal(format!(
            "background task {name} exited unexpectedly"
        )))
    }

    async fn shutdown(&mut self) -> Result<(), Error> {
        self.request_stop();
        let mut out = Ok(());
        while let Some(joined) = self.tasks.join_next().await {
            let step = match join_result(joined) {
                Ok((_, Err(Error::LeadershipLost))) => Ok(()),
                Ok((_, res)) => res,
                Err(err) => Err(err),
            };
            out = out.and(step);
        }
        out
    }
}

impl Drop for TaskGroup {
    fn drop(&mut self) {
        self.request_stop();
        self.tasks.abort_all();
    }
}

pub struct Backend {
    mvcc: Arc<Mvcc>,
    lessor: Arc<Lessor>,
    compactor: Arc<Compactor>,
    cluster: ClusterDb,
    header: HeaderCtx,
    max_request_bytes: usize,
    leadership: Leadership,
    step_down_timeout: Duration,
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
        let lessor = Arc::new(Lessor::new(Arc::clone(&mvcc), config.lease));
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
            step_down_timeout: Duration::from_millis(config.election.step_down_timeout_ms),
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

    pub fn start_drain(&self) {
        self.tasks.start_drain();
    }

    pub fn request_shutdown(&self) {
        self.tasks.request_stop();
    }

    pub async fn wait(&mut self) -> Result<(), Error> {
        let mut lost = self.leadership.fence.subscribe();
        self.tasks.wait(&mut lost).await
    }

    pub async fn shutdown(mut self) -> Result<(), Error> {
        let tasks = self.tasks.shutdown().await;
        let step_down = if !self.leadership.fence.is_lost() {
            election::step_down(
                &self.cluster.db,
                &self.cluster.layout,
                &self.leadership.fence,
                self.step_down_timeout,
            )
            .await
        } else {
            Ok(())
        };
        tasks.and(step_down)
    }
}

fn join_result<T>(result: Result<T, JoinError>) -> Result<T, Error> {
    match result {
        Ok(result) => Ok(result),
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(Error::Internal(format!("background task failed: {error}"))),
    }
}

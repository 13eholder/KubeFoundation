use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::{JoinError, JoinSet};
use tokio::time::MissedTickBehavior;

use crate::apply::Applier;
use crate::cluster_meta::ClusterDb;
use crate::config::{
    CompactorConfig, ElectionConfig, LeaseConfig, MvccConfig, ReceiptConfig, WatchConfig,
};
use crate::election::{self, Leadership};
use crate::fdb::{self, Fdb};
use crate::lessor::{self, Lessor};
use crate::metrics::record_main_thread_busyness;
use crate::mvcc::{Mvcc, StorageStatus};
use crate::service::HeaderCtx;
use crate::watcher::Watcher;
use crate::{
    Config, Error, KvService, LeaseService, MaintenanceService, WatchService, compactor, util,
};

#[derive(Clone, Copy, Default)]
pub(crate) struct BackendConfig {
    pub(crate) election: ElectionConfig,
    pub(crate) mvcc: MvccConfig,
    pub(crate) compactor: CompactorConfig,
    pub(crate) lease: LeaseConfig,
    pub(crate) receipt: ReceiptConfig,
    pub(crate) watch: WatchConfig,
}

#[derive(Clone)]
pub struct AdminProbe {
    storage: StorageStatus,
}

impl AdminProbe {
    pub async fn health_check(&self) -> Result<(), Error> {
        self.storage.health_check().await
    }

    pub async fn sample_client_metrics(&self) {
        if let Ok(busyness) = self.storage.main_thread_busyness().await {
            record_main_thread_busyness(busyness);
        }
    }

    pub async fn sample_storage_metrics(&self) {
        let _ = self.storage.status().await;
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
            storage: StorageStatus::new(self.cluster.clone()),
        }
    }

    pub async fn open(config: &Config) -> Result<Self, Error> {
        let (network, database) = fdb::start(&config.cluster_file)?;
        let db = Fdb::new(database, Arc::new(network), config.fdb.max_attempts);
        let cluster = ClusterDb::open(db, config.cluster_id).await?;
        Ok(Self {
            cluster,
            cluster_id: config.cluster_id,
            config: BackendConfig {
                election: config.election,
                mvcc: config.mvcc,
                compactor: config.compactor,
                lease: config.lease,
                receipt: config.receipt,
                watch: config.watch,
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
        tokio::select! {
            biased;
            _ = util::wait_flag(&mut stop) => {
                let _ = tokio::time::timeout(
                    step_down_timeout,
                    election::step_down(&cluster.db, &cluster.layout, &fence),
                )
                .await;
                Ok(None)
            }
            res = Backend::open_leader(
                self.cluster,
                self.cluster_id,
                leadership,
                self.config,
            ) => res.map(Some),
        }
    }
}

struct TaskGroup {
    stop: watch::Sender<bool>,
    tasks: JoinSet<(&'static str, Result<(), Error>)>,
}

impl TaskGroup {
    fn new(stop: watch::Sender<bool>) -> Self {
        Self {
            stop,
            tasks: JoinSet::new(),
        }
    }

    fn spawn<F>(&mut self, name: &'static str, fut: F)
    where
        F: Future<Output = Result<(), Error>> + Send + 'static,
    {
        let stop = self.stop.clone();
        self.tasks.spawn(async move {
            let result = fut.await;
            stop.send_replace(true);
            (name, result)
        });
    }

    fn request_stop(&self) {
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
    pub(crate) mvcc: Arc<Mvcc>,
    pub(crate) applier: Arc<Applier>,
    cluster: ClusterDb,
    header: HeaderCtx,
    leadership: Leadership,
    step_down_timeout: Duration,
    watcher: Arc<Watcher>,
    tasks: TaskGroup,
}

impl Backend {
    pub(crate) async fn open_leader(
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
        let (mvcc, lessor, watcher) = match tokio::time::timeout(remaining, async {
            let mvcc = Arc::new(
                Mvcc::open_leader(cluster.clone(), Arc::clone(&leadership.fence), config.mvcc)
                    .await?,
            );
            let (lessor, watcher) = futures::try_join!(
                Lessor::recover(Arc::clone(&mvcc), config.lease),
                Watcher::new(Arc::clone(&mvcc), receiver.clone(), config.watch),
            )?;
            Ok::<_, Error>((mvcc, lessor, Arc::new(watcher)))
        })
        .await
        {
            Ok(Ok((mvcc, lessor, watcher))) => (mvcc, lessor, watcher),
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                leadership.fence.mark_lost();
                return Err(Error::LeadershipLost);
            }
        };

        let anchor =
            election::confirm_leader(&cluster.db, &cluster.layout, &leadership, self_fence).await?;
        leadership.lease_anchor = anchor;

        let compactor_wake = compactor::wake_channel();
        let applier = Arc::new(
            Applier::new(
                Arc::clone(&mvcc),
                Arc::clone(&lessor),
                compactor_wake.clone(),
            )
            .with_watcher(Arc::clone(&watcher)),
        );

        let mut tasks = TaskGroup::new(stop);
        tasks.spawn("tailer", crate::watcher::run_tailer(Arc::clone(&watcher)));
        tasks.spawn(
            "reaper",
            lessor::run_reaper(Arc::clone(&lessor), receiver.clone()),
        );
        tasks.spawn(
            "reconcile",
            lessor::run_reconcile(Arc::clone(&lessor), receiver.clone()),
        );
        tasks.spawn(
            "compactor",
            compactor::run(
                Arc::clone(&mvcc),
                compactor_wake,
                config.compactor,
                receiver.clone(),
            ),
        );
        tasks.spawn(
            "receipt_gc",
            run_receipt_gc(Arc::clone(&mvcc), config.receipt, receiver.clone()),
        );
        tasks.spawn(
            "renewer",
            election::renew_loop(
                cluster.db.clone(),
                cluster.layout.clone(),
                leadership.clone(),
                config.election,
                receiver,
            ),
        );

        Ok(Self {
            mvcc,
            applier,
            cluster,
            header,
            leadership,
            step_down_timeout: Duration::from_millis(config.election.step_down_timeout_ms),
            watcher,
            tasks,
        })
    }

    pub fn kv_service(&self) -> KvService {
        KvService::new(Arc::clone(&self.applier), self.header)
    }

    pub fn lease_service(&self) -> LeaseService {
        LeaseService::new(Arc::clone(&self.applier), self.header)
    }

    pub fn watch_service(&self) -> WatchService {
        WatchService::new(Arc::clone(&self.watcher), self.header)
    }

    pub fn maintenance_service(&self) -> MaintenanceService {
        MaintenanceService::new(self.mvcc.status_handle(), self.header)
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
            match tokio::time::timeout(
                self.step_down_timeout,
                election::step_down(
                    &self.cluster.db,
                    &self.cluster.layout,
                    &self.leadership.fence,
                ),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => Err(Error::Timeout),
            }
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

async fn run_receipt_gc(
    mvcc: Arc<Mvcc>,
    config: ReceiptConfig,
    mut stop: watch::Receiver<bool>,
) -> Result<(), Error> {
    tokio::select! {
        biased;
        _ = stop.changed() => Ok(()),
        result = receipt_gc_loop(&mvcc, Duration::from_millis(config.gc_interval_ms)) => result,
    }
}

async fn receipt_gc_loop(mvcc: &Mvcc, interval: Duration) -> Result<(), Error> {
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        mvcc.clear_receipts().await?;
    }
}

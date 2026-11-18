use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::{JoinError, JoinSet};

use crate::config::{ElectionConfig, StoreConfig, WatchConfig};
use crate::election::{self, Leadership};
use crate::fdb::{self, Fdb};
use crate::layout::Layout;
use crate::metrics::record_main_thread_busyness;
use crate::rev::RevisionCodec;
use crate::service::HeaderCtx;
use crate::store::{self, Store};
use crate::watcher::Watcher;
use crate::{
    Config, Error, KvService, LeaseService, MaintenanceService, WatchService, cluster_meta, util,
};

#[derive(Clone)]
pub struct AdminProbe {
    db: Fdb,
    layout: Layout,
    codec: RevisionCodec,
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

    pub async fn sample_storage_metrics(&self) {
        let _ = store::storage_status(&self.db, &self.layout, &self.codec).await;
    }
}

pub struct ClusterSession {
    db: Fdb,
    cluster_id: u64,
    base: i64,
    layout: Layout,
    election: ElectionConfig,
    store: StoreConfig,
    watch: WatchConfig,
}

impl ClusterSession {
    pub fn admin_probe(&self) -> AdminProbe {
        AdminProbe {
            db: self.db.clone(),
            layout: self.layout.clone(),
            codec: RevisionCodec::new(self.base),
        }
    }

    pub async fn open(config: &Config) -> Result<Self, Error> {
        let (network, database) = fdb::start(&config.cluster_file)?;
        let db = Fdb::new(database, Arc::new(network), config.fdb.max_attempts);
        let layout = Layout::new(config.cluster_id);
        let base = cluster_meta::ensure_cluster_meta(&db, &layout).await?;
        Ok(Self {
            db,
            cluster_id: config.cluster_id,
            base,
            layout,
            election: config.election,
            store: config.store,
            watch: config.watch,
        })
    }

    pub async fn campaign(self, mut stop: watch::Receiver<bool>) -> Result<Option<Backend>, Error> {
        let Some(leadership) =
            election::campaign_until_leader(&self.db, &self.layout, self.election, stop.clone())
                .await?
        else {
            return Ok(None);
        };
        let db = self.db.clone();
        let layout = self.layout.clone();
        let fence = Arc::clone(&leadership.fence);
        let step_down_timeout = Duration::from_millis(self.election.step_down_timeout_ms);
        tokio::select! {
            biased;
            _ = util::wait_flag(&mut stop) => {
                let _ = tokio::time::timeout(
                    step_down_timeout,
                    election::step_down(&db, &layout, &fence),
                )
                .await;
                Ok(None)
            }
            res = Backend::open_leader(
                self.db,
                self.cluster_id,
                self.base,
                leadership,
                self.election,
                self.store,
                self.watch,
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
    pub(crate) store: Arc<Store>,
    db: Fdb,
    layout: Layout,
    codec: RevisionCodec,
    header: HeaderCtx,
    leadership: Leadership,
    step_down_timeout: Duration,
    watcher: Arc<Watcher>,
    tasks: TaskGroup,
}

impl Backend {
    pub(crate) async fn open_leader(
        db: Fdb,
        cluster_id: u64,
        base: i64,
        mut leadership: Leadership,
        election: ElectionConfig,
        store_cfg: StoreConfig,
        watch_cfg: WatchConfig,
    ) -> Result<Self, Error> {
        let layout = Layout::new(cluster_id);
        let codec = RevisionCodec::new(base);
        let epoch = leadership.fence.epoch();
        let header = HeaderCtx::new(cluster_id, epoch, epoch);
        let self_fence = Duration::from_millis(election.self_fence_ms);
        let remaining = self_fence
            .checked_sub(leadership.lease_anchor.elapsed())
            .filter(|d| !d.is_zero())
            .ok_or_else(|| {
                leadership.fence.mark_lost();
                Error::LeadershipLost
            })?;

        let store = Arc::new(Store::open_leader(
            db.clone(),
            cluster_id,
            base,
            Arc::clone(&leadership.fence),
            store_cfg,
        ));
        let (stop, receiver) = watch::channel(false);
        let watcher = match tokio::time::timeout(
            remaining,
            Watcher::new(Arc::clone(&store), receiver.clone(), watch_cfg),
        )
        .await
        {
            Ok(result) => Arc::new(result?),
            Err(_) => {
                leadership.fence.mark_lost();
                return Err(Error::LeadershipLost);
            }
        };

        let anchor = election::confirm_leader(&db, &layout, &leadership, self_fence).await?;
        leadership.lease_anchor = anchor;

        let mut tasks = TaskGroup::new(stop);
        tasks.spawn("tailer", crate::watcher::run_tailer(Arc::clone(&watcher)));
        tasks.spawn(
            "lessor",
            store::run_lessor(Arc::clone(&store), receiver.clone()),
        );
        tasks.spawn(
            "compactor",
            store::run_compactor(Arc::clone(&store), receiver.clone()),
        );
        tasks.spawn(
            "renewer",
            election::renew_loop(
                db.clone(),
                layout.clone(),
                leadership.clone(),
                election,
                receiver,
            ),
        );

        Ok(Self {
            store,
            db,
            layout,
            codec,
            header,
            leadership,
            step_down_timeout: Duration::from_millis(election.step_down_timeout_ms),
            watcher,
            tasks,
        })
    }

    pub fn kv_service(&self) -> KvService {
        KvService::new(Arc::clone(&self.store), self.header)
    }

    pub fn lease_service(&self) -> LeaseService {
        LeaseService::new(Arc::clone(&self.store), self.header)
    }

    pub fn watch_service(&self) -> WatchService {
        WatchService::new(Arc::clone(&self.watcher), self.header)
    }

    pub fn maintenance_service(&self) -> MaintenanceService {
        MaintenanceService::new(
            self.db.clone(),
            self.layout.clone(),
            self.codec,
            self.header,
        )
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
                election::step_down(&self.db, &self.layout, &self.leadership.fence),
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

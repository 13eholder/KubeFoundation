use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::{JoinError, JoinHandle};

use crate::bg_worker::{compactor, lessor, renewer, tailer};
use crate::config::{ElectionConfig, StoreConfig, WatchConfig};
use crate::election::{self, Leadership};
use crate::fdb::{self, Fdb};
use crate::layout::Layout;
use crate::metrics::{TxOp, record_main_thread_busyness, record_storage_status};
use crate::rev::RevisionCodec;
use crate::store::Store;
use crate::watcher::Watcher;
use crate::{Config, Error, KvService, LeaseService, MaintenanceService, WatchService};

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
        let (begin, end) = self.layout.cluster_range();
        let res = self
            .db
            .read(TxOp::StorageStatus, |tx| {
                let (begin, end) = (&begin, &end);
                async move {
                    let (rv, size) = futures::try_join!(
                        tx.get_read_version(),
                        tx.get_estimated_range_size_bytes(begin, end),
                    )?;
                    Ok((self.codec.rv_upper(rv), size))
                }
            })
            .await;
        if let Ok((revision, size)) = res {
            record_storage_status(revision, size);
        }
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
        let base = election::ensure_cluster_meta(&db, &layout).await?;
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
        let epoch = leadership.epoch;
        let owner = leadership.owner;
        let step_down_timeout = Duration::from_millis(self.election.step_down_timeout_ms);
        tokio::select! {
            biased;
            _ = election::wait_flag(&mut stop) => {
                let _ = tokio::time::timeout(
                    step_down_timeout,
                    election::step_down(&db, &layout, epoch, owner),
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

pub struct Backend {
    store: Arc<Store>,
    db: Fdb,
    layout: Layout,
    leadership: Leadership,
    step_down_timeout: Duration,
    stop: watch::Sender<bool>,
    lessor: Option<JoinHandle<Result<(), Error>>>,
    compactor: Option<JoinHandle<Result<(), Error>>>,
    watcher: Arc<Watcher>,
    watch_tailer: Option<JoinHandle<Result<(), Error>>>,
    renew: Option<JoinHandle<Result<(), Error>>>,
}

impl Backend {
    #[allow(dead_code)]
    pub(crate) async fn bootstrap(db: Fdb, cluster_id: u64) -> Result<Self, Error> {
        let layout = Layout::new(cluster_id);
        let base = election::ensure_cluster_meta(&db, &layout).await?;
        let (_stop_tx, stop_rx) = watch::channel(false);
        let election = ElectionConfig::default();
        let leadership = election::campaign_until_leader(&db, &layout, election, stop_rx)
            .await?
            .ok_or_else(|| Error::Internal("election canceled during bootstrap".into()))?;
        Self::open_leader(
            db,
            cluster_id,
            base,
            leadership,
            election,
            StoreConfig::default(),
            WatchConfig::default(),
        )
        .await
    }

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
        let self_fence = Duration::from_millis(election.self_fence_ms);
        let remaining = self_fence
            .checked_sub(leadership.lease_anchor.elapsed())
            .filter(|d| !d.is_zero())
            .ok_or_else(|| {
                leadership.mark_lost();
                Error::LeadershipLost
            })?;

        let store = Arc::new(Store::open_leader(
            db.clone(),
            cluster_id,
            base,
            &leadership,
            store_cfg,
            watch_cfg,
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
                leadership.mark_lost();
                return Err(Error::LeadershipLost);
            }
        };

        let anchor = election::confirm_leader(&db, &layout, &leadership, self_fence).await?;
        leadership.lease_anchor = anchor;

        let runtime = Arc::clone(&watcher);
        let stopped = stop.clone();
        let tailer = tokio::spawn(async move {
            let result = tailer::run(runtime).await;
            stopped.send_replace(true);
            result
        });
        let lessor = tokio::spawn(lessor::run(Arc::clone(&store), receiver.clone()));
        let compactor = tokio::spawn(compactor::run(Arc::clone(&store), receiver.clone()));
        let renew = tokio::spawn(renewer::run(
            db.clone(),
            layout.clone(),
            leadership.clone(),
            election,
            receiver,
        ));
        Ok(Self {
            store,
            db,
            layout,
            leadership,
            step_down_timeout: Duration::from_millis(election.step_down_timeout_ms),
            stop,
            lessor: Some(lessor),
            compactor: Some(compactor),
            watcher,
            watch_tailer: Some(tailer),
            renew: Some(renew),
        })
    }

    #[allow(dead_code)]
    pub(crate) fn store(&self) -> &Arc<Store> {
        &self.store
    }

    pub fn kv_service(&self) -> KvService {
        KvService::new(Arc::clone(&self.store))
    }

    pub fn lease_service(&self) -> LeaseService {
        LeaseService::new(Arc::clone(&self.store))
    }

    pub fn watch_service(&self) -> WatchService {
        WatchService::new(Arc::clone(&self.watcher))
    }

    pub fn maintenance_service(&self) -> MaintenanceService {
        MaintenanceService::new(Arc::clone(&self.store))
    }

    pub fn request_shutdown(&self) {
        self.stop.send_replace(true);
    }

    pub async fn wait(&mut self) -> Result<(), Error> {
        let mut lost = self.leadership.lost.subscribe();
        let result = tokio::select! {
            result = self.lessor.as_mut().expect("lessor already joined") => {
                self.lessor.take();
                result
            },
            result = self.compactor.as_mut().expect("compactor already joined") => {
                self.compactor.take();
                result
            },
            result = self.watch_tailer.as_mut().expect("tailer already joined") => {
                self.watch_tailer.take();
                result
            },
            result = self.renew.as_mut().expect("renew already joined") => {
                self.renew.take();
                result
            },
            _ = election::wait_flag(&mut lost) => {
                self.request_shutdown();
                return Err(Error::LeadershipLost);
            },
        };
        self.request_shutdown();
        if self.leadership.is_lost() {
            return Err(Error::LeadershipLost);
        }
        join_result(result)?;
        Err(Error::Internal(
            "background task exited unexpectedly".into(),
        ))
    }

    pub async fn shutdown(mut self) -> Result<(), Error> {
        self.request_shutdown();
        let (lessor, compactor, tailer, renew) = tokio::join!(
            join_shutdown(self.lessor.take()),
            join_shutdown(self.compactor.take()),
            join_shutdown(self.watch_tailer.take()),
            join_shutdown(self.renew.take()),
        );
        let step_down = if !self.leadership.is_lost() {
            match tokio::time::timeout(
                self.step_down_timeout,
                election::step_down(
                    &self.db,
                    &self.layout,
                    self.leadership.epoch,
                    self.leadership.owner,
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
        lessor.and(compactor).and(tailer).and(renew).and(step_down)
    }
}

impl Drop for Backend {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        if let Some(task) = self.lessor.take() {
            task.abort();
        }
        if let Some(task) = self.compactor.take() {
            task.abort();
        }
        if let Some(task) = self.watch_tailer.take() {
            task.abort();
        }
        if let Some(task) = self.renew.take() {
            task.abort();
        }
    }
}

async fn join_shutdown(task: Option<JoinHandle<Result<(), Error>>>) -> Result<(), Error> {
    match task {
        Some(task) => match join_result(task.await) {
            Err(Error::LeadershipLost) => Ok(()),
            result => result,
        },
        None => Ok(()),
    }
}

fn join_result(result: Result<Result<(), Error>, JoinError>) -> Result<(), Error> {
    match result {
        Ok(result) => result,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(Error::Internal(format!("background task failed: {error}"))),
    }
}

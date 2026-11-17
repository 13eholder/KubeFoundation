use std::sync::Arc;

use tokio::sync::watch;
use tokio::task::{JoinError, JoinHandle};

use crate::fdb::{self, Fdb};
use crate::store::Store;
use crate::watcher::{self, Watcher};
use crate::{
    Config, Error, KvService, LeaseService, MaintenanceService, WatchService, compactor, lessor,
};

pub struct Backend {
    store: Arc<Store>,
    stop: watch::Sender<bool>,
    lessor: Option<JoinHandle<Result<(), Error>>>,
    compactor: Option<JoinHandle<Result<(), Error>>>,
    watcher: Arc<Watcher>,
    watch_tailer: Option<JoinHandle<Result<(), Error>>>,
}

impl Backend {
    pub async fn open(config: Config) -> Result<Self, Error> {
        let (network, database) = fdb::start(&config.cluster_file)?;
        Self::bootstrap(Fdb::new(database, Arc::new(network)), config.cluster_id).await
    }

    pub(crate) async fn bootstrap(db: Fdb, cluster_id: u64) -> Result<Self, Error> {
        let store = Arc::new(Store::bootstrap(db, cluster_id).await?);
        let (stop, receiver) = watch::channel(false);
        let watcher = Arc::new(
            Watcher::new(Arc::clone(&store), receiver.clone(), watcher::CACHE_BYTES).await?,
        );
        let runtime = Arc::clone(&watcher);
        let stopped = stop.clone();
        let tailer = tokio::spawn(async move {
            let result = runtime.run().await;
            stopped.send_replace(true);
            result
        });
        let lessor = tokio::spawn(lessor::run(Arc::clone(&store), receiver.clone()));
        let compactor = tokio::spawn(compactor::run(Arc::clone(&store), receiver));
        Ok(Self {
            store,
            stop,
            lessor: Some(lessor),
            compactor: Some(compactor),
            watcher,
            watch_tailer: Some(tailer),
        })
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
        };
        self.request_shutdown();
        join_result(result)?;
        Err(Error::Internal(
            "background task exited unexpectedly".into(),
        ))
    }

    pub async fn shutdown(mut self) -> Result<(), Error> {
        self.request_shutdown();
        let (lessor, compactor, tailer) = tokio::join!(
            join_task(self.lessor.take()),
            join_task(self.compactor.take()),
            join_task(self.watch_tailer.take()),
        );
        lessor.and(compactor).and(tailer)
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
    }
}

async fn join_task(task: Option<JoinHandle<Result<(), Error>>>) -> Result<(), Error> {
    match task {
        Some(task) => join_result(task.await),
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

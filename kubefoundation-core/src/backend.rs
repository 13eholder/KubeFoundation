use std::sync::Arc;

use tokio::sync::watch;
use tokio::task::{JoinError, JoinHandle};

use crate::config::Config;
use crate::error::Error;
use crate::fdb::{self, FDB};
use crate::lessor;
use crate::service::kv::KvService;
use crate::service::lease::LeaseService;
use crate::store::Store;

pub struct Backend {
    store: Arc<Store>,
    stop: watch::Sender<bool>,
    lessor: Option<JoinHandle<Result<(), Error>>>,
}

impl Backend {
    pub async fn open(config: Config) -> Result<Self, Error> {
        let (network, database) = fdb::start(&config.cluster_file)?;
        Self::bootstrap(FDB::new(database, Arc::new(network)), config.cluster_id).await
    }

    pub(crate) async fn bootstrap(db: FDB, cluster_id: u64) -> Result<Self, Error> {
        let store = Arc::new(Store::bootstrap(db, cluster_id).await?);
        let (stop, receiver) = watch::channel(false);
        let lessor = tokio::spawn(lessor::run(Arc::clone(&store), receiver));
        Ok(Self {
            store,
            stop,
            lessor: Some(lessor),
        })
    }

    pub fn kv_service(&self) -> KvService {
        KvService::new(Arc::clone(&self.store))
    }

    pub fn lease_service(&self) -> LeaseService {
        LeaseService::new(Arc::clone(&self.store))
    }

    pub async fn wait(&mut self) -> Result<(), Error> {
        let result = self.lessor.as_mut().expect("lessor already joined").await;
        self.lessor.take();
        join_result(result)?;
        Err(Error::Internal("lessor exited unexpectedly".into()))
    }

    pub async fn shutdown(mut self) -> Result<(), Error> {
        self.stop.send_replace(true);
        if let Some(task) = self.lessor.as_mut() {
            let result = task.await;
            self.lessor.take();
            join_result(result)?;
        }
        Ok(())
    }
}

impl Drop for Backend {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        if let Some(task) = self.lessor.take() {
            task.abort();
        }
    }
}

fn join_result(result: Result<Result<(), Error>, JoinError>) -> Result<(), Error> {
    match result {
        Ok(result) => result,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(Error::Internal(format!("lessor task failed: {error}"))),
    }
}

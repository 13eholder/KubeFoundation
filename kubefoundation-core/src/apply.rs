use std::sync::Arc;

use crate::Error;
use crate::command::{CasTxn, RangeQuery, RangeResult, TxnOutcome};
use crate::compactor::CompactorWake;
use crate::lessor::Lessor;
use crate::mvcc::Mvcc;

pub(crate) struct Applier {
    mvcc: Arc<Mvcc>,
    lessor: Arc<Lessor>,
    compactor: CompactorWake,
}

impl Applier {
    pub(crate) fn new(mvcc: Arc<Mvcc>, lessor: Arc<Lessor>, compactor: CompactorWake) -> Self {
        Self {
            mvcc,
            lessor,
            compactor,
        }
    }

    pub(crate) async fn range(&self, query: RangeQuery) -> Result<RangeResult, Error> {
        self.mvcc.range(query).await
    }

    pub(crate) async fn txn(&self, cas: CasTxn) -> Result<TxnOutcome, Error> {
        self.mvcc.cas_txn(cas).await
    }

    pub(crate) async fn grant(&self, ttl: i64) -> Result<(i64, i64), Error> {
        self.lessor.grant(ttl).await
    }

    pub(crate) async fn compact(&self, revision: i64, physical: bool) -> Result<i64, Error> {
        let rev = self.mvcc.compact(revision).await?;
        if physical {
            self.compactor.notify();
        }
        Ok(rev)
    }
}

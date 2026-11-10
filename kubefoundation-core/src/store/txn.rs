use bytes::Bytes;
use foundationdb::{RangeOption, Transaction};
use kubefoundation_proto::mvccpb;

use crate::error::Error;
use crate::fdb::{Attempt, Resolution};
use crate::layout::{LRecord, Layout, M_COMPACT_REV, V_HEADER_LEN, VHeader};
use crate::rev::RevisionCodec;
use crate::store::mutate::{check_write_bytes, stage_delete, stage_put};
use crate::store::range::read_value_at;
use crate::store::{Store, new_req_id, read_m};
use crate::value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Compare {
    Mod(i64),
    Version(i64),
}

#[derive(Debug, Clone)]
pub enum Mutation {
    Put { value: Bytes },
    Delete,
}

#[derive(Debug, Clone)]
pub struct CasTxn {
    pub key: Bytes,
    pub compare: Compare,
    pub then: Mutation,
    pub get_on_failure: bool,
}

#[derive(Debug, Clone)]
pub struct TxnOutcome {
    pub succeeded: bool,
    pub revision: i64,
    pub deleted: i64,
    pub else_kv: Option<mvccpb::KeyValue>,
}

pub(super) async fn resolve_unknown(
    tx: &Transaction,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    req_id: &[u8; 16],
    attempt_read_version: i64,
) -> Result<Resolution, Error> {
    let raw = tx
        .get(&layout.l_key(key), true)
        .await
        .map_err(Error::from)?;
    if let Some(bytes) = raw {
        let rec = LRecord::decode(&bytes)?;
        if rec.req_id == *req_id {
            return Ok(Resolution::Committed(rec.mod_commit));
        }
    }
    let (begin, stop) = layout.v_after_bound(key, attempt_read_version);
    let mut end = stop;
    loop {
        let opt = RangeOption {
            mode: foundationdb::options::StreamingMode::WantAll,
            ..RangeOption::from((begin.clone(), end)).rev()
        };
        let kvs = tx.get_range(&opt, 1, true).await.map_err(Error::from)?;
        let mut last_key: Option<Vec<u8>> = None;
        for kv in kvs.iter() {
            last_key = Some(kv.key().to_vec());
            let (_, vs, chunk) = layout.unpack_v_key(kv.key())?;
            if chunk != 0 {
                continue;
            }
            let raw = kv.value();
            if raw.len() < V_HEADER_LEN {
                return Err(Error::data_loss("short chunk0", key));
            }
            let header = VHeader::decode(raw)?;
            if header.req_id == *req_id {
                let mut vs10 = [0u8; 10];
                vs10.copy_from_slice(vs.transaction_version());
                return Ok(Resolution::Committed(vs10));
            }
        }
        match (kvs.more(), last_key) {
            (true, Some(k)) => {
                end = k;
            }
            _ => break,
        }
    }
    let compact = read_m(tx, layout, M_COMPACT_REV)
        .await?
        .ok_or_else(|| Error::data_loss("missing compact_rev", key))?;
    if compact <= codec.read_upper(attempt_read_version)? {
        Ok(Resolution::NotCommitted)
    } else {
        Err(Error::CommitUnknown)
    }
}

impl Store {
    pub async fn cas_txn(&self, txn: CasTxn) -> Result<TxnOutcome, Error> {
        self.cas_txn_with_req_id(txn, new_req_id()).await
    }

    pub async fn cas_txn_with_req_id(
        &self,
        txn: CasTxn,
        req_id: [u8; 16],
    ) -> Result<TxnOutcome, Error> {
        let key = txn.key;
        let compare = txn.compare;
        let then = txn.then;
        let get_on_failure = txn.get_on_failure;
        let layout = self.layout.clone();
        let codec = self.codec;
        self.runner
            .write(
                |tx| {
                    let layout = layout.clone();
                    let key = key.clone();
                    let compare = compare.clone();
                    let then = then.clone();
                    Box::pin(async move {
                        let rv = tx.get_read_version().await.map_err(Error::from)?;
                        let raw = tx
                            .get(&layout.l_key(&key), false)
                            .await
                            .map_err(Error::from)?;
                        let l = raw.as_ref().map(|b| LRecord::decode(b)).transpose()?;
                        let live = l.as_ref().is_some_and(|rec| !rec.tombstone);
                        let cur_mod = match &l {
                            Some(rec) if !rec.tombstone => codec.from_commit(&rec.mod_commit)?,
                            _ => 0,
                        };
                        let cur_ver = if live { l.as_ref().unwrap().version } else { 0 };
                        let matched = match &compare {
                            Compare::Mod(v) => cur_mod == *v,
                            Compare::Version(v) => cur_ver == *v,
                        };
                        if !matched {
                            let else_kv = if get_on_failure && live {
                                let rec = l.as_ref().unwrap();
                                let mod_rev = codec.from_commit(&rec.mod_commit)?;
                                let plan = value::plan(rec.raw_len as usize)?;
                                let value =
                                    read_value_at(tx, &layout, &key, rec.mod_commit, plan).await?;
                                Some(mvccpb::KeyValue {
                                    key: key.clone(),
                                    value,
                                    mod_revision: mod_rev,
                                    create_revision: if rec.create_self {
                                        mod_rev
                                    } else {
                                        rec.create_rev
                                    },
                                    version: rec.version,
                                    lease: 0,
                                })
                            } else {
                                None
                            };
                            return Ok(Attempt::ReadOnly(TxnOutcome {
                                succeeded: false,
                                revision: codec.read_upper(rv)?,
                                deleted: 0,
                                else_kv,
                            }));
                        }
                        match &then {
                            Mutation::Delete if !live => Ok(Attempt::ReadOnly(TxnOutcome {
                                succeeded: true,
                                revision: codec.read_upper(rv)?,
                                deleted: 0,
                                else_kv: None,
                            })),
                            Mutation::Delete => {
                                stage_delete(tx, &layout, &key, &req_id, l.as_ref().unwrap())?;
                                Ok(Attempt::Commit {
                                    attempt_read_version: rv,
                                    finish: Box::new(move |vs| {
                                        Ok(TxnOutcome {
                                            succeeded: true,
                                            revision: codec.from_commit(vs)?,
                                            deleted: 1,
                                            else_kv: None,
                                        })
                                    }),
                                })
                            }
                            Mutation::Put { value } => {
                                check_write_bytes(&layout, &key, value.len())?;
                                stage_put(tx, &layout, &key, value, &req_id, codec, l.as_ref())?;
                                Ok(Attempt::Commit {
                                    attempt_read_version: rv,
                                    finish: Box::new(move |vs| {
                                        Ok(TxnOutcome {
                                            succeeded: true,
                                            revision: codec.from_commit(vs)?,
                                            deleted: 0,
                                            else_kv: None,
                                        })
                                    }),
                                })
                            }
                        }
                    })
                },
                |tx, attempt_rv| {
                    let layout = layout.clone();
                    let key = key.clone();
                    Box::pin(async move {
                        resolve_unknown(tx, &layout, codec, &key, &req_id, attempt_rv).await
                    })
                },
            )
            .await
    }
}

use bytes::Bytes;

use crate::command::{CasTxn, Compare, KeyValue, Mutation, TxnOutcome};
use crate::error::Error;
use crate::fdb::{Attempt, Read, Resolution, Tx};
use crate::layout::{LRecord, Layout, Meta, VHeader, continue_key};
use crate::rev::RevisionCodec;
use crate::store::range::read_value;
use crate::store::{MAX_WRITE_TX_BYTES, SCAN_BATCH, Store, new_req_id, read_meta_required};

pub(super) async fn resolve_unknown(
    tx: &Tx<'_>,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    req_id: &[u8; 16],
    attempt_read_version: i64,
) -> Result<Resolution, Error> {
    let raw = tx.get(&layout.l_key(key), Read::Snapshot).await?;
    if let Some(bytes) = raw {
        let rec = LRecord::decode(&bytes)?;
        if rec.req_id == *req_id {
            return Ok(Resolution::Committed(rec.mod_commit));
        }
    }
    let (mut begin, stop) = layout.v_after_bound(key, attempt_read_version);
    loop {
        let batch = tx
            .range((begin.clone(), stop.clone()), Some(SCAN_BATCH), false)
            .await?;
        let mut last_key: Option<Vec<u8>> = None;
        for (k, v) in batch.iter() {
            last_key = Some(k.to_vec());
            let (_, cv, chunk) = layout.unpack_v_key(k)?;
            if chunk != 0 {
                continue;
            }
            let (header, _) = VHeader::split_chunk0(v)?;
            if header.req_id == *req_id {
                return Ok(Resolution::Committed(cv));
            }
        }
        match (batch.more(), last_key) {
            (true, Some(k)) => begin = continue_key(&k).to_vec(),
            _ => break,
        }
    }
    let compact = read_meta_required(tx, layout, Meta::CompactRev, Read::Snapshot).await?;
    if compact <= codec.read_upper(attempt_read_version)? {
        Ok(Resolution::NotCommitted)
    } else {
        Err(Error::CommitUnknown)
    }
}

pub(super) fn check_write_size(writes: &[crate::fdb::Mutation]) -> Result<(), Error> {
    if writes.iter().map(|w| w.size()).sum::<usize>() > MAX_WRITE_TX_BYTES {
        return Err(Error::RequestTooLarge);
    }
    Ok(())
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
        self.runner
            .write(
                (self, txn, req_id),
                |tx, (store, txn, req_id)| {
                    Box::pin(async move {
                        let key = &txn.key;
                        let layout = &store.layout;
                        let codec = store.codec;
                        let rv = tx.read_version().await?;
                        let raw = tx.get(&layout.l_key(key), Read::Tracked).await?;
                        let l = raw.as_deref().map(LRecord::decode).transpose()?;
                        let live = l.as_ref().is_some_and(|rec| !rec.tombstone);
                        let cur_mod = match &l {
                            Some(rec) if !rec.tombstone => codec.from_commit(rec.mod_commit)?,
                            _ => 0,
                        };
                        let cur_ver = if live { l.as_ref().unwrap().version } else { 0 };
                        let matched = match &txn.compare {
                            Compare::Mod(v) => cur_mod == *v,
                            Compare::Version(v) => cur_ver == *v,
                        };
                        if !matched {
                            let else_kv = if txn.get_on_failure && live {
                                let rec = l.as_ref().unwrap();
                                let visible = rec.live_view(codec)?.ok_or_else(|| {
                                    Error::data_loss("live record without view", key)
                                })?;
                                let value = read_value(tx, layout, key, &visible, None).await?;
                                Some(KeyValue {
                                    key: key.clone(),
                                    value,
                                    mod_revision: visible.mod_rev,
                                    create_revision: visible.create_rev,
                                    version: visible.version,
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
                        match &txn.then {
                            Mutation::Delete if !live => Ok(Attempt::ReadOnly(TxnOutcome {
                                succeeded: true,
                                revision: codec.read_upper(rv)?,
                                deleted: 0,
                                else_kv: None,
                            })),
                            Mutation::Delete => {
                                let writes =
                                    layout.stage_delete(key, req_id, l.as_ref().unwrap())?;
                                check_write_size(&writes)?;
                                tx.stage(&writes);
                                Ok(Attempt::Commit {
                                    attempt_read_version: rv,
                                    finish: Box::new(move |cv| {
                                        Ok(TxnOutcome {
                                            succeeded: true,
                                            revision: codec.from_commit(cv)?,
                                            deleted: 1,
                                            else_kv: None,
                                        })
                                    }),
                                })
                            }
                            Mutation::Put { value } => {
                                let writes =
                                    layout.stage_put(key, value, req_id, l.as_ref(), codec)?;
                                check_write_size(&writes)?;
                                tx.stage(&writes);
                                Ok(Attempt::Commit {
                                    attempt_read_version: rv,
                                    finish: Box::new(move |cv| {
                                        Ok(TxnOutcome {
                                            succeeded: true,
                                            revision: codec.from_commit(cv)?,
                                            deleted: 0,
                                            else_kv: None,
                                        })
                                    }),
                                })
                            }
                        }
                    })
                },
                |tx, attempt_rv, (store, txn, req_id)| {
                    Box::pin(async move {
                        resolve_unknown(
                            tx,
                            &store.layout,
                            store.codec,
                            &txn.key,
                            req_id,
                            attempt_rv,
                        )
                        .await
                    })
                },
            )
            .await
    }
}

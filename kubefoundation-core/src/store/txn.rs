use bytes::Bytes;
use foundationdb::Transaction;
use foundationdb::options::MutationType;

use crate::command::{CasTxn, Compare, KeyValue, Mutation, TxnOutcome};
use crate::error::Error;
use crate::fdb::{Read, Tx};
use crate::layout::{
    CRecord, LRecord, Layout, Meta, OP_DELETE, OP_PUT, V_HEADER_LEN, VHeader, c_bucket,
    continue_key, counter_shard, ensure_key_size, resource_of,
};
use crate::rev::{CommitVersion, RevisionCodec};
use crate::store::range::read_value;
use crate::store::{SCAN_BATCH, Store, new_req_id, read_meta_required, write};
use crate::value::{self, CHUNK_SIZE, ValueLayout};

pub(super) async fn resolve_unknown(
    tx: &Tx<'_>,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    req_id: &[u8; 16],
    attempt_read_version: i64,
) -> Result<Option<CommitVersion>, Error> {
    let raw = tx.get(&layout.l_key(key), Read::Snapshot).await?;
    if let Some(bytes) = raw {
        let rec = LRecord::decode(&bytes)?;
        if rec.req_id == *req_id {
            return Ok(Some(rec.mod_commit));
        }
    }
    let (mut begin, stop) = layout.v_after_bound(key, attempt_read_version);
    loop {
        let batch = tx
            .range((begin.clone(), stop.clone()), Some(SCAN_BATCH), false)
            .await?;
        for row in batch.iter() {
            let (_, cv, chunk) = layout.unpack_v_key(row.key())?;
            if chunk != 0 {
                continue;
            }
            let (header, _) = VHeader::split_chunk0(row.value())?;
            if header.req_id == *req_id {
                return Ok(Some(cv));
            }
        }
        match (batch.more(), batch.last()) {
            (true, Some(row)) => begin = continue_key(row.key()).to_vec(),
            _ => break,
        }
    }
    let compact = read_meta_required(tx, layout, Meta::CompactRev, Read::Snapshot).await?;
    if compact <= codec.read_upper(attempt_read_version) {
        Ok(None)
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
        let l_key = self.layout.l_key(&txn.key);
        let txn_ref = &txn;
        let ((rv, succeeded, else_value), commit_version) =
            write(&self.runner, |mut write| async move {
                loop {
                    let tx = write.transaction()?;
                    let wrapped = Tx::new(&tx);
                    if let Some(attempt_rv) = write.uncertain() {
                        match resolve_unknown(
                            &wrapped,
                            &self.layout,
                            self.codec,
                            &txn_ref.key,
                            &req_id,
                            attempt_rv,
                        )
                        .await
                        {
                            Ok(Some(cv)) => return Ok(((attempt_rv, true, None), Some(cv))),
                            Ok(None) => write.not_found(),
                            Err(e @ Error::DataLoss(_)) => return Err(e),
                            Err(e) => {
                                write.retry(e)?;
                                continue;
                            }
                        }
                    }
                    let result = async {
                        let key = &txn_ref.key;
                        let layout = &self.layout;
                        let codec = self.codec;
                        let rv = wrapped.read_version().await?;
                        let raw = wrapped.get(&l_key, Read::Tracked).await?;
                        let l = raw.as_deref().map(LRecord::decode).transpose()?;
                        let live = l.as_ref().is_some_and(|rec| !rec.tombstone);
                        let cur_mod = match &l {
                            Some(rec) if !rec.tombstone => codec.from_commit(rec.mod_commit),
                            _ => 0,
                        };
                        let cur_ver = if live { l.as_ref().unwrap().version } else { 0 };
                        let matched = match &txn_ref.compare {
                            Compare::Mod(v) => cur_mod == *v,
                            Compare::Version(v) => cur_ver == *v,
                        };
                        if !matched {
                            let else_value = if txn_ref.get_on_failure && live {
                                let rec = l.as_ref().unwrap();
                                let visible = rec.live_view(codec)?.ok_or_else(|| {
                                    Error::data_loss("live record without view", key)
                                })?;
                                let value =
                                    read_value(&wrapped, layout, key, &visible, None).await?;
                                Some((visible, value))
                            } else {
                                None
                            };
                            return Ok(((rv, false, else_value), false));
                        }
                        match &txn_ref.then {
                            Mutation::Delete if !live => {
                                return Ok(((rv, true, None), false));
                            }
                            Mutation::Delete => {
                                self.write_delete(&tx, key, &req_id, l.as_ref().unwrap())?
                            }
                            Mutation::Put { value } => {
                                self.write_put(&tx, key, value, &req_id, l.as_ref())?
                            }
                        }
                        Ok::<_, Error>(((rv, true, None), true))
                    }
                    .await;
                    let ((rv, succeeded, else_value), needs_commit) = match result {
                        Ok(result) => result,
                        Err(e) => {
                            write.retry(e)?;
                            continue;
                        }
                    };
                    if !needs_commit {
                        return write.complete(((rv, succeeded, else_value), None));
                    }
                    if let Some(cv) = write.commit(tx, rv).await? {
                        return Ok(((rv, succeeded, else_value), Some(cv)));
                    }
                }
            })
            .await?;
        let revision = match commit_version {
            Some(cv) => self.codec.from_commit(cv),
            None => self.codec.read_upper(rv),
        };
        let else_kv = else_value.map(|(visible, value)| KeyValue {
            key: txn.key,
            value,
            mod_revision: visible.mod_rev,
            create_revision: visible.create_rev,
            version: visible.version,
            lease: 0,
        });
        Ok(TxnOutcome {
            succeeded,
            revision,
            deleted: i64::from(commit_version.is_some() && matches!(txn.then, Mutation::Delete)),
            else_kv,
        })
    }

    fn write_put(
        &self,
        tx: &Transaction,
        key: &Bytes,
        value: &Bytes,
        req_id: &[u8; 16],
        old: Option<&LRecord>,
    ) -> Result<(), Error> {
        let was_live = old.is_some_and(|o| !o.tombstone);
        let plan = value::plan(value.len())?;
        let version = match old {
            Some(o) if !o.tombstone => o
                .version
                .checked_add(1)
                .ok_or_else(|| Error::data_loss("version overflow", key))?,
            _ => 1,
        };
        let create_rev = match old {
            Some(o) if !o.tombstone => {
                if o.create_self {
                    self.codec.from_commit(o.mod_commit)
                } else {
                    o.create_rev
                }
            }
            _ => 0,
        };
        let header = VHeader {
            chunks: plan.chunks as u16,
            raw_len: value.len() as u32,
            create_self: !was_live,
            create_rev,
            version,
            lease: 0,
            req_id: *req_id,
        };
        self.write_chunks(tx, key, &plan, value, &header)?;
        let record = LRecord {
            tombstone: false,
            create_self: !was_live,
            mod_commit: CommitVersion::PLACEHOLDER,
            create_rev,
            version,
            lease: 0,
            req_id: *req_id,
            raw_len: value.len() as u32,
        };
        let change = CRecord {
            op: OP_PUT,
            prev_tombstone: old.is_some_and(|o| o.tombstone),
            prev_commit: old.map(|o| o.mod_commit).unwrap_or(CommitVersion::ZERO),
            key: key.clone(),
        };
        self.write_records(tx, key, &record, &change)?;
        if !was_live {
            self.counter_add(tx, key, 1)?;
        }
        Ok(())
    }

    fn write_delete(
        &self,
        tx: &Transaction,
        key: &Bytes,
        req_id: &[u8; 16],
        old: &LRecord,
    ) -> Result<(), Error> {
        let plan = value::plan(0)?;
        let mut header = VHeader::tombstone();
        header.req_id = *req_id;
        self.write_chunks(tx, key, &plan, &[], &header)?;
        let record = LRecord {
            tombstone: true,
            create_self: false,
            mod_commit: CommitVersion::PLACEHOLDER,
            create_rev: 0,
            version: 0,
            lease: 0,
            req_id: *req_id,
            raw_len: 0,
        };
        let change = CRecord {
            op: OP_DELETE,
            prev_tombstone: false,
            prev_commit: old.mod_commit,
            key: key.clone(),
        };
        self.write_records(tx, key, &record, &change)?;
        self.counter_add(tx, key, -1)
    }

    fn write_records(
        &self,
        tx: &Transaction,
        key: &[u8],
        record: &LRecord,
        change: &CRecord,
    ) -> Result<(), Error> {
        let l_key = self.layout.l_key(key);
        ensure_key_size(&l_key)?;
        tx.atomic_op(
            &l_key,
            &record.encode_versionstamped_param(),
            MutationType::SetVersionstampedValue,
        );
        let c_key = self.layout.c_versionstamped_param(c_bucket(key));
        ensure_key_size(&c_key)?;
        tx.atomic_op(&c_key, &change.encode(), MutationType::SetVersionstampedKey);
        Ok(())
    }

    fn write_chunks(
        &self,
        tx: &Transaction,
        key: &[u8],
        plan: &ValueLayout,
        value: &[u8],
        header: &VHeader,
    ) -> Result<(), Error> {
        for chunk in 0..plan.chunks {
            let param = self.layout.v_versionstamped_param(key, chunk as i64);
            ensure_key_size(&param)?;
            let start = chunk * CHUNK_SIZE;
            let payload = &value[start..start + plan.payload_len(chunk)];
            if chunk == 0 {
                let mut data = Vec::with_capacity(V_HEADER_LEN + payload.len());
                data.extend_from_slice(&header.encode());
                data.extend_from_slice(payload);
                tx.atomic_op(&param, &data, MutationType::SetVersionstampedKey);
            } else {
                tx.atomic_op(&param, payload, MutationType::SetVersionstampedKey);
            }
        }
        Ok(())
    }

    fn counter_add(&self, tx: &Transaction, key: &[u8], delta: i64) -> Result<(), Error> {
        if let Some(resource) = resource_of(key) {
            let key = self.layout.counter_key(resource, counter_shard(key));
            ensure_key_size(&key)?;
            tx.atomic_op(&key, &delta.to_le_bytes(), MutationType::Add);
        }
        Ok(())
    }
}

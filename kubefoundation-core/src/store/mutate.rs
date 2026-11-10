use bytes::Bytes;
use foundationdb::Transaction;
use foundationdb::options::MutationType;

use crate::error::Error;
use crate::layout::{
    CRecord, L_MUTATION_PARAM_LEN, LRecord, Layout, OP_DELETE, OP_PUT, V_HEADER_LEN, VHeader,
    c_bucket, counter_shard, ensure_key_size,
};
use crate::store::MAX_WRITE_TX_BYTES;
use crate::store::counter::resource_of;
use crate::value::{self, ValueLayout};

pub fn estimate_write_bytes(layout: &Layout, key: &[u8], value_len: usize) -> Result<usize, Error> {
    let plan = value::plan(value_len)?;
    let v_param_len = layout
        .v_versionstamped_param(key, plan.chunks as i64 - 1)
        .len();
    let mut total = layout.l_key(key).len() + L_MUTATION_PARAM_LEN;
    total += layout.c_versionstamped_param(c_bucket(key)).len() + 17 + key.len();
    total += v_param_len * plan.chunks + V_HEADER_LEN + value_len;
    if let Some(resource) = resource_of(key) {
        total += layout.counter_key(&resource, counter_shard(key)).len() + 8;
    }
    Ok(total)
}

pub fn check_write_bytes(layout: &Layout, key: &[u8], value_len: usize) -> Result<(), Error> {
    if estimate_write_bytes(layout, key, value_len)? > MAX_WRITE_TX_BYTES {
        return Err(Error::RequestTooLarge);
    }
    Ok(())
}

pub fn stage_put(
    tx: &Transaction,
    layout: &Layout,
    key: &Bytes,
    value: &Bytes,
    req_id: &[u8; 16],
    codec: crate::rev::RevisionCodec,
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
                codec.from_commit(&o.mod_commit)?
            } else {
                o.create_rev
            }
        }
        _ => 0,
    };
    let create_self = !was_live;
    let header = VHeader {
        chunks: plan.chunks as u16,
        raw_len: value.len() as u32,
        create_self,
        create_rev,
        version,
        lease: 0,
        req_id: *req_id,
    };
    stage_v_chunks(tx, layout, key, &plan, value, &header)?;
    let l_key = layout.l_key(key);
    ensure_key_size(&l_key)?;
    let l = LRecord {
        tombstone: false,
        create_self,
        mod_commit: [0xFF; 10],
        create_rev,
        version,
        lease: 0,
        req_id: *req_id,
        raw_len: value.len() as u32,
    };
    tx.atomic_op(
        &l_key,
        &l.encode_versionstamped_param(),
        MutationType::SetVersionstampedValue,
    );
    let c = CRecord {
        op: OP_PUT,
        prev_tombstone: old.is_some_and(|o| o.tombstone),
        prev_commit: old.map(|o| o.mod_commit).unwrap_or([0; 10]),
        key: key.clone(),
    };
    tx.atomic_op(
        &layout.c_versionstamped_param(c_bucket(key)),
        &c.encode(),
        MutationType::SetVersionstampedKey,
    );
    if !was_live {
        stage_counter_add(tx, layout, key, 1);
    }
    Ok(())
}

pub fn stage_delete(
    tx: &Transaction,
    layout: &Layout,
    key: &Bytes,
    req_id: &[u8; 16],
    old: &LRecord,
) -> Result<(), Error> {
    let plan = value::plan(0)?;
    let mut header = VHeader::tombstone();
    header.req_id = *req_id;
    stage_v_chunks(tx, layout, key, &plan, &Bytes::new(), &header)?;
    let l_key = layout.l_key(key);
    ensure_key_size(&l_key)?;
    let l = LRecord {
        tombstone: true,
        create_self: false,
        mod_commit: [0xFF; 10],
        create_rev: 0,
        version: 0,
        lease: 0,
        req_id: *req_id,
        raw_len: 0,
    };
    tx.atomic_op(
        &l_key,
        &l.encode_versionstamped_param(),
        MutationType::SetVersionstampedValue,
    );
    let c = CRecord {
        op: OP_DELETE,
        prev_tombstone: false,
        prev_commit: old.mod_commit,
        key: key.clone(),
    };
    tx.atomic_op(
        &layout.c_versionstamped_param(c_bucket(key)),
        &c.encode(),
        MutationType::SetVersionstampedKey,
    );
    stage_counter_add(tx, layout, key, -1);
    Ok(())
}

fn stage_v_chunks(
    tx: &Transaction,
    layout: &Layout,
    key: &Bytes,
    plan: &ValueLayout,
    value: &Bytes,
    header: &VHeader,
) -> Result<(), Error> {
    for chunk in 0..plan.chunks {
        let param = layout.v_versionstamped_param(key, chunk as i64);
        ensure_key_size(&param)?;
        let payload_range = chunk_payload_range(plan, chunk);
        let mut data = Vec::with_capacity(V_HEADER_LEN + payload_range.len());
        if chunk == 0 {
            data.extend_from_slice(&header.encode());
        }
        data.extend_from_slice(&value[payload_range]);
        tx.atomic_op(&param, &data, MutationType::SetVersionstampedKey);
    }
    Ok(())
}

fn chunk_payload_range(plan: &ValueLayout, chunk: usize) -> std::ops::Range<usize> {
    let start = chunk * crate::value::CHUNK_SIZE;
    start..start + plan.payload_len(chunk)
}

fn stage_counter_add(tx: &Transaction, layout: &Layout, key: &Bytes, delta: i64) {
    if let Some(resource) = resource_of(key) {
        let shard = counter_shard(key);
        tx.atomic_op(
            &layout.counter_key(&resource, shard),
            &delta.to_le_bytes(),
            MutationType::Add,
        );
    }
}

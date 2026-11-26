use crate::Error;
use crate::command::{KeySpan, RangeQuery};
use crate::fdb::{MutationType, RangeOption, StreamingMode, Tx};
use crate::layout::{Layout, decode_i64, encode_i64};
use crate::util::continue_key;

const REGISTRY_PREFIX: &[u8] = b"/registry/";
const REGISTRY_END: &[u8] = b"/registry0";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CounterTarget<'a> {
    Prefix(&'a str),
    Root,
}

fn valid_counter_prefix(prefix: &str) -> bool {
    !prefix.is_empty() && prefix.is_ascii() && !prefix.split('/').any(str::is_empty)
}

pub(crate) fn counter_target(query: &RangeQuery) -> Option<CounterTarget<'_>> {
    if query.revision != 0 {
        return None;
    }
    let KeySpan::Range { start, end } = &query.span else {
        return None;
    };
    let start = start.as_ref();
    let end = end.as_ref();
    if start == REGISTRY_PREFIX && end == REGISTRY_END {
        return Some(CounterTarget::Root);
    }
    let prefix = start.strip_suffix(b"/")?;
    if end.strip_suffix(&[b'/' + 1])? != prefix {
        return None;
    }
    let target = std::str::from_utf8(prefix.strip_prefix(REGISTRY_PREFIX)?).ok()?;
    valid_counter_prefix(target).then_some(CounterTarget::Prefix(target))
}

pub(super) async fn read_counter(
    tx: &Tx,
    layout: &Layout,
    target: CounterTarget<'_>,
) -> Result<i64, Error> {
    match target {
        CounterTarget::Prefix(prefix) => {
            let key = layout.pack_counter_key(prefix);
            let raw = tx.get(&key, true).await?;
            let count = raw
                .as_deref()
                .map(|raw| decode_i64(raw, &key))
                .transpose()?
                .unwrap_or(0);
            if count < 0 {
                return Err(Error::data_loss("negative counter value", &key));
            }
            Ok(count)
        }
        CounterTarget::Root => {
            let (mut cursor, end) = layout.counter_range();
            let mut total = 0i64;
            loop {
                let batch = tx
                    .get_range(
                        &RangeOption {
                            mode: StreamingMode::WantAll,
                            ..RangeOption::from((cursor.as_slice(), end.as_slice()))
                        },
                        1,
                        true,
                    )
                    .await?;
                for row in batch.iter() {
                    let prefix = layout.unpack_counter_key(row.key())?;
                    if !prefix.contains('/') {
                        let count = decode_i64(row.value(), row.key())?;
                        if count < 0 {
                            return Err(Error::data_loss("negative counter value", row.key()));
                        }
                        total = total
                            .checked_add(count)
                            .ok_or_else(|| Error::data_loss("counter overflow", row.key()))?;
                    }
                }
                if !batch.more() {
                    break;
                }
                cursor = continue_key(
                    batch
                        .last()
                        .ok_or_else(|| Error::data_loss("empty counter batch with more", &cursor))?
                        .key(),
                )
                .to_vec();
            }
            Ok(total)
        }
    }
}

pub(super) fn counter_add(tx: &Tx, layout: &Layout, key: &[u8], delta: i64) -> Result<(), Error> {
    let Some(rest) = key
        .strip_prefix(REGISTRY_PREFIX)
        .and_then(|rest| std::str::from_utf8(rest).ok())
    else {
        return Ok(());
    };
    if rest.is_empty() {
        return Ok(());
    }
    let value = encode_i64(delta);
    match rest.rsplit_once('/') {
        None => {
            let key = layout.pack_counter_key("");
            tx.atomic_op(&key, &value, MutationType::Add);
        }
        Some((parent, name)) => {
            if name.is_empty() || !valid_counter_prefix(parent) {
                return Ok(());
            }
            for (idx, _) in parent.match_indices('/') {
                let key = layout.pack_counter_key(&parent[..idx]);
                tx.atomic_op(&key, &value, MutationType::Add);
            }
            let key = layout.pack_counter_key(parent);
            tx.atomic_op(&key, &value, MutationType::Add);
        }
    }
    Ok(())
}

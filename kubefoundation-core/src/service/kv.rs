use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use kubefoundation_proto::etcdserverpb::{self, range_request, request_op};
use tonic::Status;

use crate::command::{
    CompactionCommand, Compare, DeleteCommand, KeyRange, PutCommand, RangeCommand, RangeOption,
    TxnCommand, TxnOp,
};

const MAX_TXN_OPS: usize = 128;

fn reject(reason: &str) -> Status {
    Status::invalid_argument(format!("etcdserver: {reason}"))
}

fn to_key_range(key: Bytes, range_end: Bytes) -> Result<KeyRange, Status> {
    if key.is_empty() {
        return Err(reject("key is not provided"));
    }
    if range_end.is_empty() {
        return Ok(KeyRange::Point(key));
    }
    if range_end == Bytes::from_static(b"\x00") {
        return Err(reject("open-ended range is not supported"));
    }
    if range_end <= key {
        return Err(reject("range_end must be greater than key"));
    }
    Ok(KeyRange::Interval {
        start: key,
        end: range_end,
    })
}

impl TryFrom<etcdserverpb::RangeRequest> for RangeCommand {
    type Error = Status;

    fn try_from(request: etcdserverpb::RangeRequest) -> Result<Self, Self::Error> {
        if request.sort_order != range_request::SortOrder::None as i32 {
            return Err(reject("sort is not supported"));
        }
        if request.serializable {
            return Err(reject("serializable read is not supported"));
        }
        if request.min_mod_revision != 0
            || request.max_mod_revision != 0
            || request.min_create_revision != 0
            || request.max_create_revision != 0
        {
            return Err(reject("revision filter is not supported"));
        }
        if request.revision < 0 {
            return Err(reject("revision must not be negative"));
        }
        if request.limit < 0 {
            return Err(reject("limit must not be negative"));
        }
        let range = to_key_range(request.key, request.range_end)?;
        Ok(Self {
            range,
            option: RangeOption {
                at_revision: request.revision,
                limit: usize::try_from(request.limit)
                    .ok()
                    .filter(|limit| *limit > 0),
                count_only: request.count_only,
                keys_only: request.keys_only,
            },
        })
    }
}

impl TryFrom<etcdserverpb::PutRequest> for PutCommand {
    type Error = Status;

    fn try_from(request: etcdserverpb::PutRequest) -> Result<Self, Self::Error> {
        if request.key.is_empty() {
            return Err(reject("key is not provided"));
        }
        if request.lease != 0 {
            return Err(reject("lease is not supported"));
        }
        if request.prev_kv {
            return Err(reject("prev_kv is not supported"));
        }
        if request.ignore_value {
            return Err(reject("ignore_value is not supported"));
        }
        if request.ignore_lease {
            return Err(reject("ignore_lease is not supported"));
        }
        Ok(Self {
            key: request.key,
            value: request.value,
        })
    }
}

impl TryFrom<etcdserverpb::DeleteRangeRequest> for DeleteCommand {
    type Error = Status;

    fn try_from(request: etcdserverpb::DeleteRangeRequest) -> Result<Self, Self::Error> {
        if request.prev_kv {
            return Err(reject("prev_kv is not supported"));
        }
        Ok(Self {
            range: to_key_range(request.key, request.range_end)?,
        })
    }
}

fn to_compare(request: etcdserverpb::Compare) -> Result<Compare, Status> {
    if request.result != CompareResult::Equal as i32 {
        return Err(reject("only equal compare is supported"));
    }
    if !request.range_end.is_empty() {
        return Err(reject("compare range is not supported"));
    }
    if request.key.is_empty() {
        return Err(reject("key is not provided"));
    }
    let expect =
        |target: &str| -> Status { reject(&format!("compare target_union must set {target}")) };
    let target = match (request.target, request.target_union) {
        (target, Some(TargetUnion::Version(version)))
            if target == CompareTarget::Version as i32 =>
        {
            crate::command::CompareTarget::Version(version)
        }
        (target, Some(TargetUnion::CreateRevision(revision)))
            if target == CompareTarget::Create as i32 =>
        {
            crate::command::CompareTarget::CreateRevision(revision)
        }
        (target, Some(TargetUnion::ModRevision(revision)))
            if target == CompareTarget::Mod as i32 =>
        {
            crate::command::CompareTarget::ModRevision(revision)
        }
        (target, _) if target == CompareTarget::Version as i32 => return Err(expect("version")),
        (target, _) if target == CompareTarget::Create as i32 => {
            return Err(expect("create_revision"));
        }
        (target, _) if target == CompareTarget::Mod as i32 => return Err(expect("mod_revision")),
        _ => return Err(reject("compare target is not supported")),
    };
    Ok(Compare {
        key: request.key,
        target,
    })
}

fn to_txn_op(request: etcdserverpb::RequestOp) -> Result<TxnOp, Status> {
    match request.request {
        Some(request_op::Request::RequestRange(range)) => Ok(TxnOp::Range(range.try_into()?)),
        Some(request_op::Request::RequestPut(put)) => Ok(TxnOp::Put(put.try_into()?)),
        Some(request_op::Request::RequestDeleteRange(delete)) => {
            Ok(TxnOp::Delete(delete.try_into()?))
        }
        Some(request_op::Request::RequestTxn(_)) => Err(reject("nested txn is not supported")),
        None => Err(reject("txn op is required")),
    }
}

impl TryFrom<etcdserverpb::TxnRequest> for TxnCommand {
    type Error = Status;

    fn try_from(request: etcdserverpb::TxnRequest) -> Result<Self, Self::Error> {
        if request.compare.len() + request.success.len() + request.failure.len() > MAX_TXN_OPS {
            return Err(reject("too many ops in txn request"));
        }
        let compares = request
            .compare
            .into_iter()
            .map(to_compare)
            .collect::<Result<Vec<_>, _>>()?;
        let success = request
            .success
            .into_iter()
            .map(to_txn_op)
            .collect::<Result<Vec<_>, _>>()?;
        let failure = request
            .failure
            .into_iter()
            .map(to_txn_op)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            compares,
            success,
            failure,
        })
    }
}

impl TryFrom<etcdserverpb::CompactionRequest> for CompactionCommand {
    type Error = Status;

    fn try_from(request: etcdserverpb::CompactionRequest) -> Result<Self, Self::Error> {
        if request.revision <= 0 {
            return Err(reject("compaction revision must be positive"));
        }
        if request.physical {
            return Err(reject("physical compaction is not supported"));
        }
        Ok(Self {
            revision: request.revision,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(key: &[u8]) -> etcdserverpb::RangeRequest {
        etcdserverpb::RangeRequest {
            key: Bytes::copy_from_slice(key),
            ..Default::default()
        }
    }

    #[test]
    fn point_range() {
        let command = RangeCommand::try_from(range(b"/registry/pods/default/p")).unwrap();
        assert_eq!(
            command.range,
            KeyRange::Point(Bytes::copy_from_slice(b"/registry/pods/default/p"))
        );
        assert_eq!(command.option, RangeOption::default());
    }

    #[test]
    fn prefix_range_with_limit() {
        let command = RangeCommand::try_from(etcdserverpb::RangeRequest {
            range_end: Bytes::from_static(b"/registry/pods0"),
            limit: 500,
            revision: 42,
            keys_only: true,
            ..range(b"/registry/pods/")
        })
        .unwrap();
        assert_eq!(
            command.range,
            KeyRange::Interval {
                start: Bytes::from_static(b"/registry/pods/"),
                end: Bytes::from_static(b"/registry/pods0")
            }
        );
        assert_eq!(command.option.limit, Some(500));
        assert_eq!(command.option.at_revision, 42);
        assert!(command.option.keys_only);
    }

    #[test]
    fn range_rejects_subset_violations() {
        let cases = [
            range(b""),
            etcdserverpb::RangeRequest {
                sort_order: range_request::SortOrder::Ascend as i32,
                ..range(b"k")
            },
            etcdserverpb::RangeRequest {
                serializable: true,
                ..range(b"k")
            },
            etcdserverpb::RangeRequest {
                min_mod_revision: 3,
                ..range(b"k")
            },
            etcdserverpb::RangeRequest {
                revision: -1,
                ..range(b"k")
            },
            etcdserverpb::RangeRequest {
                limit: -1,
                ..range(b"k")
            },
            etcdserverpb::RangeRequest {
                range_end: Bytes::from_static(b"\x00"),
                ..range(b"k")
            },
            etcdserverpb::RangeRequest {
                range_end: Bytes::from_static(b"a"),
                ..range(b"b")
            },
        ];
        for case in cases {
            let error = RangeCommand::try_from(case).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert!(error.message().starts_with("etcdserver: "), "{}", error);
        }
    }

    #[test]
    fn put_accepts_plain_and_rejects_extensions() {
        let plain = PutCommand::try_from(etcdserverpb::PutRequest {
            key: Bytes::from_static(b"k"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(plain.value, Bytes::from_static(b"v"));
        for request in [
            etcdserverpb::PutRequest::default(),
            etcdserverpb::PutRequest {
                lease: 7,
                ..Default::default()
            },
            etcdserverpb::PutRequest {
                prev_kv: true,
                ..Default::default()
            },
            etcdserverpb::PutRequest {
                ignore_value: true,
                ..Default::default()
            },
            etcdserverpb::PutRequest {
                ignore_lease: true,
                ..Default::default()
            },
        ] {
            assert_eq!(
                PutCommand::try_from(request).unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    fn create_revision_equal(revision: i64) -> etcdserverpb::Compare {
        etcdserverpb::Compare {
            target: CompareTarget::Create as i32,
            target_union: Some(TargetUnion::CreateRevision(revision)),
            key: Bytes::from_static(b"k"),
            ..Default::default()
        }
    }

    fn put_op(key: &[u8]) -> etcdserverpb::RequestOp {
        etcdserverpb::RequestOp {
            request: Some(request_op::Request::RequestPut(etcdserverpb::PutRequest {
                key: Bytes::copy_from_slice(key),
                value: Bytes::from_static(b"v"),
                ..Default::default()
            })),
        }
    }

    #[test]
    fn txn_create_guard() {
        let command = TxnCommand::try_from(etcdserverpb::TxnRequest {
            compare: vec![create_revision_equal(0)],
            success: vec![put_op(b"k")],
            failure: vec![],
        })
        .unwrap();
        assert_eq!(command.compares.len(), 1);
        assert_eq!(command.success.len(), 1);
        assert!(command.failure.is_empty());
    }

    #[test]
    fn txn_rejects_subset_violations() {
        let mut value_compare = create_revision_equal(0);
        value_compare.target = CompareTarget::Value as i32;
        let greater = etcdserverpb::Compare {
            result: CompareResult::Greater as i32,
            ..create_revision_equal(0)
        };
        let range_compare = etcdserverpb::Compare {
            range_end: Bytes::from_static(b"m"),
            ..create_revision_equal(0)
        };
        let mismatched_union = etcdserverpb::Compare {
            target_union: Some(TargetUnion::Version(3)),
            ..create_revision_equal(0)
        };
        let nested = etcdserverpb::RequestOp {
            request: Some(request_op::Request::RequestTxn(
                etcdserverpb::TxnRequest::default(),
            )),
        };
        for txn in [
            etcdserverpb::TxnRequest {
                compare: vec![value_compare],
                ..Default::default()
            },
            etcdserverpb::TxnRequest {
                compare: vec![greater],
                ..Default::default()
            },
            etcdserverpb::TxnRequest {
                compare: vec![range_compare],
                ..Default::default()
            },
            etcdserverpb::TxnRequest {
                compare: vec![mismatched_union],
                ..Default::default()
            },
            etcdserverpb::TxnRequest {
                success: vec![nested],
                ..Default::default()
            },
            etcdserverpb::TxnRequest {
                success: vec![etcdserverpb::RequestOp { request: None }],
                ..Default::default()
            },
            etcdserverpb::TxnRequest {
                success: vec![put_op(b"k"); MAX_TXN_OPS + 1],
                ..Default::default()
            },
        ] {
            assert_eq!(
                TxnCommand::try_from(txn).unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    #[test]
    fn compaction_bounds() {
        assert_eq!(
            CompactionCommand::try_from(etcdserverpb::CompactionRequest {
                revision: 100,
                ..Default::default()
            })
            .unwrap()
            .revision,
            100
        );
        assert!(CompactionCommand::try_from(etcdserverpb::CompactionRequest::default()).is_err());
        assert!(
            CompactionCommand::try_from(etcdserverpb::CompactionRequest {
                physical: true,
                revision: 100,
            })
            .is_err()
        );
    }
}

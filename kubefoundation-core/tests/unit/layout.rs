use super::{
    LEADER_EPOCH_RECORD_LEN, LEADER_HEARTBEAT_RECORD_LEN, LEADER_STATE_ACTIVE, LEADER_STATE_VACANT,
    LEASE_RECORD_LEN, LeaderEpochRecord, LeaderHeartbeatRecord, LeaseRecord, Meta,
};
use crate::Error;

#[test]
fn test_lease_record_codec() {
    assert_eq!(LEASE_RECORD_LEN, 17);
    let key = b"lease-key";
    for (revoking, flag) in [(false, 0u8), (true, 1u8)] {
        let record = LeaseRecord {
            ttl_secs: 60,
            expire_at_ms: 1_700_000_060_000,
            revoking,
        };
        let encoded = record.encode();
        let mut expected = [0u8; 17];
        expected[..8].copy_from_slice(&60i64.to_le_bytes());
        expected[8..16].copy_from_slice(&1_700_000_060_000i64.to_le_bytes());
        expected[16] = flag;
        assert_eq!(encoded, expected);
        assert_eq!(LeaseRecord::decode(&encoded, key).unwrap(), record);
    }
    assert!(LeaseRecord::decode(&[0u8; 16], key).is_err());
    assert!(LeaseRecord::decode(&[0u8; 9], key).is_err());
    let mut bad_flag = [0u8; 17];
    bad_flag[16] = 2;
    assert!(LeaseRecord::decode(&bad_flag, key).is_err());
}

#[test]
fn test_election_record_codec() {
    let epoch_key = Meta::LeaderEpoch.name().as_bytes();
    let hb_key = Meta::LeaderHeartbeat.name().as_bytes();
    let epoch = LeaderEpochRecord {
        epoch: 0x0102_0304_0506_0708,
        owner: [7; 16],
        lease_ms: 6000,
        state: LEADER_STATE_ACTIVE,
    };
    let encoded_epoch = epoch.encode();
    assert_eq!(encoded_epoch.len(), LEADER_EPOCH_RECORD_LEN);
    assert_eq!(
        LeaderEpochRecord::decode(&encoded_epoch, epoch_key).unwrap(),
        epoch
    );
    let vacant = LeaderEpochRecord {
        state: LEADER_STATE_VACANT,
        ..epoch
    };
    assert_eq!(
        LeaderEpochRecord::decode(&vacant.encode(), epoch_key).unwrap(),
        vacant
    );
    assert!(matches!(
        LeaderEpochRecord::decode(&encoded_epoch[..LEADER_EPOCH_RECORD_LEN - 1], epoch_key),
        Err(Error::DataLoss(_))
    ));
    let mut bad_state = encoded_epoch;
    bad_state[LEADER_EPOCH_RECORD_LEN - 1] = 2;
    assert!(matches!(
        LeaderEpochRecord::decode(&bad_state, epoch_key),
        Err(Error::DataLoss(_))
    ));

    let hb = LeaderHeartbeatRecord { epoch: 5, seq: 9 };
    let encoded_hb = hb.encode();
    assert_eq!(encoded_hb.len(), LEADER_HEARTBEAT_RECORD_LEN);
    assert_eq!(
        LeaderHeartbeatRecord::decode(&encoded_hb, hb_key).unwrap(),
        hb
    );
    assert!(matches!(
        LeaderHeartbeatRecord::decode(&encoded_hb[..LEADER_HEARTBEAT_RECORD_LEN - 1], hb_key),
        Err(Error::DataLoss(_))
    ));
}

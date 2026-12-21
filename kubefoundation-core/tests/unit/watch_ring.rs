// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;

use super::super::publisher::publish_batches;
use super::*;
use crate::command::{Event, EventType, KeyValue};
use crate::commit::CommitBatch;

fn event_at(rev: i64, payload_len: usize) -> Event {
    Event {
        kind: EventType::Put,
        kv: KeyValue {
            key: Bytes::from_static(b"/registry/pods/p1"),
            create_revision: rev,
            mod_revision: rev,
            version: 1,
            value: Bytes::from(vec![b'v'; payload_len]),
            lease: 0,
        },
        prev_kv: None,
    }
}

fn page_at(rev: i64, events: Vec<Event>) -> ChangePage {
    ChangePage {
        events,
        revision: rev,
        compact_revision: 0,
        compacted: false,
    }
}

#[test]
fn test_page_ring_oversized_page() {
    let ring = PageRing::new(10, 256);
    let (_, seq, _) = ring.subscribe();

    ring.push(page_at(20, vec![event_at(20, 1024)]));
    let first = ring.poll_seq(seq);
    ring.push(page_at(30, vec![event_at(30, 1024)]));

    assert!(matches!(first, RingPoll::Page(page) if page.events == [event_at(20, 1024)]));
    assert!(
        matches!(ring.poll_seq(seq), RingPoll::Evicted {new_seq, new_head: 30, ring_start_rev: 21} if new_seq == seq + 2)
    );
    assert!(
        matches!(ring.poll_seq(seq + 1), RingPoll::Page(page) if page.events == [event_at(30, 1024)])
    );
    assert!(matches!(ring.poll_seq(seq + 2), RingPoll::CaughtUp));
}

#[tokio::test]
async fn test_page_ring_subscriber_notification() {
    let ring = PageRing::new(10, 1024);
    let (mut rx, seq, _) = ring.subscribe();
    let mut changed = Box::pin(rx.changed());
    assert!(futures::poll!(&mut changed).is_pending());

    ring.push(page_at(20, vec![event_at(20, 10)]));

    assert!(matches!(
        futures::poll!(&mut changed),
        std::task::Poll::Ready(Ok(()))
    ));
    drop(changed);
    assert_eq!(*rx.borrow(), seq + 1);
    assert!(matches!(ring.poll_seq(seq), RingPoll::Page(page) if page.revision == 20));
}

#[test]
fn test_page_ring_replay() {
    let ring = PageRing::new(100, 4096);
    let expected = vec![event_at(105, 100), event_at(110, 100)];
    ring.push(page_at(110, expected.clone()));
    ring.push(page_at(110, vec![]));

    let ReplayStart::FromSeq(seq) = ring.locate_replay(105, 110, 0) else {
        panic!("expected replay")
    };
    let ReplayStep::Page(page) = ring.poll_replay(seq, 105, 110, 0) else {
        panic!("missing event page")
    };
    let next = ring.poll_replay(seq + 1, 111, 110, 0);

    assert_eq!(page.revision, 110);
    assert_eq!(page.events, expected);
    assert!(matches!(next, ReplayStep::Done));
}

#[test]
fn test_page_ring_replay_eviction() {
    let ring = PageRing::new(100, 1024);
    ring.push(page_at(110, vec![event_at(105, 1024)]));
    let ReplayStart::FromSeq(seq) = ring.locate_replay(105, 110, 0) else {
        panic!("expected replay")
    };

    ring.push(page_at(120, vec![event_at(115, 100)]));
    let previous = ring.poll_replay(seq, 110, 120, 0);
    let ReplayStart::FromSeq(tail) = ring.locate_replay(111, 120, 0) else {
        panic!("expected tail")
    };
    let replay = ring.poll_replay(tail, 111, 120, 0);

    assert_eq!(ring.start_rev(), 111);
    assert_eq!(ring.locate_replay(110, 120, 0), ReplayStart::Miss);
    assert!(matches!(previous, ReplayStep::Evicted));
    assert!(
        matches!(replay, ReplayStep::Page(page) if page.revision == 120 && page.events == [event_at(115, 100)])
    );
}

#[test]
fn test_page_ring_compaction_during_replay() {
    let ring = PageRing::new(100, 1024);
    ring.push(page_at(120, vec![event_at(115, 100)]));
    let ReplayStart::FromSeq(seq) = ring.locate_replay(111, 120, 0) else {
        panic!("expected replay")
    };

    let stale = ring.poll_replay(seq, 111, 120, 115);
    let boundary = ring.poll_replay(seq, 115, 120, 115);

    assert_eq!(
        ring.locate_replay(111, 120, 115),
        ReplayStart::Compacted(115)
    );
    assert!(matches!(stale, ReplayStep::Compacted(115)));
    assert!(matches!(boundary, ReplayStep::Page(page) if page.events == [event_at(115, 100)]));
}

#[test]
fn test_page_ring_zero_capacity() {
    let ring = PageRing::new(5, 0);
    ring.push(page_at(8, vec![event_at(8, 16)]));
    assert_eq!(ring.head(), 8);
    assert_eq!(ring.start_rev(), 9);
    assert!(matches!(
        ring.poll_seq(0),
        RingPoll::Evicted {
            new_seq: 1,
            new_head: 8,
            ring_start_rev: 9
        }
    ));
    assert_eq!(ring.locate_replay(6, 8, 0), ReplayStart::Miss);
}

#[test]
fn test_page_ring_resident_bytes() {
    let ring = PageRing::new(0, 1024);
    let mut events = Vec::with_capacity(8);
    events.push(event_at(10, 1));
    let capacity_bytes = events.capacity() * size_of::<Event>();
    ring.push(page_at(10, events));
    assert!(ring.stats().0 >= capacity_bytes);
    ring.push(page_at(11, vec![event_at(11, 1)]));
    assert!(matches!(ring.poll_seq(0), RingPoll::Evicted { .. }));
    let single = ring.stats().0;

    let live = PageRing::new(0, 1024);
    let batch = CommitBatch::for_test(11, Instant::now(), vec![event_at(11, 1)]);
    assert_eq!(publish_batches(&live, vec![batch], 0), 11);
    assert_eq!(live.stats().0, single);
    live.push(page_at(12, vec![event_at(12, 1)]));
    assert!(matches!(live.poll_seq(0), RingPoll::Page(_)));
}

#[test]
fn test_page_ring_compact_handoff() {
    let ring = PageRing::new(0, 1024);
    let batch = |rev| CommitBatch::for_test(rev, Instant::now(), vec![event_at(rev, 1)]);
    assert_eq!(
        publish_batches(&ring, vec![batch(5), batch(8), batch(10)], 8),
        10
    );
    let RingPoll::Page(marker) = ring.poll_seq(0) else {
        panic!("expected compact boundary")
    };
    assert!(marker.compacted);
    assert_eq!((marker.revision, marker.compact_revision), (7, 8));
    let RingPoll::Page(page) = ring.poll_seq(1) else {
        panic!("expected merged live events")
    };
    assert_eq!(page.events, [event_at(8, 1), event_at(10, 1)]);
    assert_eq!(page.revision, 10);
    assert_eq!(publish_batches(&ring, vec![batch(12)], 20), 19);
    assert_eq!(ring.head(), 19);
    assert_eq!(ring.locate_replay(12, 19, 0), ReplayStart::Compacted(20));
    assert!(matches!(ring.poll_seq(3), RingPoll::CaughtUp));
}

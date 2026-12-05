use bytes::Bytes;

use super::*;
use crate::command::{Event, EventType, KeyValue};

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
        periodic_progress: false,
    }
}

#[test]
fn test_page_ring_oversized_page() {
    let ring = PageRing::new(10, 256);
    let (_rx, seq0, head0) = ring.subscribe();
    assert_eq!(seq0, 0);
    assert_eq!(head0, 10);

    ring.push(page_at(20, vec![event_at(20, 1024)]));
    assert_eq!(ring.head(), 20);
    assert_eq!(ring.start_rev(), 11);
    match ring.poll_seq(0) {
        RingPoll::Page(page) => assert_eq!(page.revision, 20),
        _ => panic!("oversized newest page must not self-evict"),
    }
    assert!(matches!(ring.poll_seq(1), RingPoll::CaughtUp));

    ring.push(page_at(30, vec![event_at(30, 1024)]));
    assert_eq!(ring.head(), 30);
    assert_eq!(ring.start_rev(), 21);
    match ring.poll_seq(0) {
        RingPoll::Evicted {
            new_seq,
            new_head,
            ring_start_rev,
        } => {
            assert_eq!(new_seq, 2);
            assert_eq!(new_head, 30);
            assert_eq!(ring_start_rev, 21);
        }
        _ => panic!("expected first page to be evicted once second arrives"),
    }
    match ring.poll_seq(1) {
        RingPoll::Page(page) => assert_eq!(page.revision, 30),
        _ => panic!("second page must remain available"),
    }
}

#[test]
fn test_page_ring_replay() {
    let ring = PageRing::new(100, 800);
    ring.push(page_at(110, vec![event_at(105, 100), event_at(110, 100)]));
    ring.push(ChangePage {
        events: Vec::new(),
        revision: 110,
        compact_revision: 0,
        compacted: false,
        periodic_progress: true,
    });

    let hit = ring.replay_range(105, 110, 0).unwrap().unwrap();
    assert_eq!(hit.len(), 1);
    assert_eq!(hit[0].revision, 110);

    ring.push(page_at(120, vec![event_at(115, 100)]));
    assert_eq!(ring.start_rev(), 111);
    assert!(ring.replay_range(110, 120, 0).is_none());

    let tail_hit = ring.replay_range(111, 120, 0).unwrap().unwrap();
    assert_eq!(tail_hit.len(), 1);
    assert_eq!(tail_hit[0].revision, 120);

    assert!(matches!(ring.replay_range(111, 120, 115), Some(Err(115))));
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
    assert!(ring.replay_range(6, 8, 0).is_none());
}

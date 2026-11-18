use std::collections::BTreeSet;
use std::sync::Mutex;

struct SeqState {
    next_seq: u64,
    inflight: BTreeSet<u64>,
}

pub(super) struct SeqTracker {
    state: Mutex<SeqState>,
}

impl SeqTracker {
    pub(super) fn new() -> Self {
        Self {
            state: Mutex::new(SeqState {
                next_seq: 0,
                inflight: BTreeSet::new(),
            }),
        }
    }

    pub(crate) fn acquire(&self) -> SeqGuard<'_> {
        let mut state = self.state.lock().expect("seq tracker mutex poisoned");
        let seq = state.next_seq;
        state.next_seq += 1;
        state.inflight.insert(seq);
        SeqGuard { tracker: self, seq }
    }

    pub(crate) fn safe_seq(&self) -> u64 {
        let state = self.state.lock().expect("seq tracker mutex poisoned");
        state.inflight.first().copied().unwrap_or(state.next_seq)
    }

    pub(crate) fn inflight_len(&self) -> usize {
        self.state
            .lock()
            .expect("seq tracker mutex poisoned")
            .inflight
            .len()
    }

    fn release(&self, seq: u64) {
        let mut state = self.state.lock().expect("seq tracker mutex poisoned");
        state.inflight.remove(&seq);
    }
}

pub(crate) struct SeqGuard<'a> {
    tracker: &'a SeqTracker,
    seq: u64,
}

impl SeqGuard<'_> {
    pub(crate) fn seq(&self) -> u64 {
        self.seq
    }
}

impl Drop for SeqGuard<'_> {
    fn drop(&mut self) {
        self.tracker.release(self.seq);
    }
}

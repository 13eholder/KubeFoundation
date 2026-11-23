use std::collections::{BTreeSet, HashMap, VecDeque};

pub(super) type LeaseId = i64;

const RECENTLY_DELETED_CAP: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    Active,
    Revoking,
}

pub(super) struct LeaseState {
    pub(super) phase: Phase,
    pub(super) expire_at_ms: i64,
    pub(super) generation: u64,
}

pub(super) struct LeaseTable {
    pub(super) leases: HashMap<LeaseId, LeaseState>,
    pub(super) expiry: BTreeSet<(i64, LeaseId)>,
    pub(super) next_gen: u64,
    pub(super) recently_deleted: VecDeque<(LeaseId, i64)>,
}

impl LeaseTable {
    pub(super) fn new() -> Self {
        Self {
            leases: HashMap::new(),
            expiry: BTreeSet::new(),
            next_gen: 0,
            recently_deleted: VecDeque::new(),
        }
    }

    pub(super) fn alloc_gen(&mut self) -> u64 {
        self.next_gen += 1;
        self.next_gen
    }

    pub(super) fn trim_recently_deleted(&mut self, min_deleted_at_ms: i64) {
        while let Some(&(_, deleted_at)) = self.recently_deleted.front() {
            if deleted_at >= min_deleted_at_ms {
                break;
            }
            self.recently_deleted.pop_front();
        }
    }

    pub(super) fn is_recently_deleted(&self, id: LeaseId) -> bool {
        self.recently_deleted
            .iter()
            .any(|(deleted_id, _)| *deleted_id == id)
    }

    pub(super) fn insert_active(&mut self, id: LeaseId, expire_at_ms: i64) -> bool {
        if self.is_recently_deleted(id) || self.leases.contains_key(&id) {
            return false;
        }
        let generation = self.alloc_gen();
        self.leases.insert(
            id,
            LeaseState {
                phase: Phase::Active,
                expire_at_ms,
                generation,
            },
        );
        self.expiry.insert((expire_at_ms, id));
        true
    }

    pub(super) fn insert_revoking(&mut self, id: LeaseId) -> bool {
        if self.is_recently_deleted(id) || self.leases.contains_key(&id) {
            return false;
        }
        let generation = self.alloc_gen();
        self.leases.insert(
            id,
            LeaseState {
                phase: Phase::Revoking,
                expire_at_ms: i64::MIN,
                generation,
            },
        );
        self.expiry.insert((i64::MIN, id));
        true
    }

    pub(super) fn promote_revoking(&mut self, id: LeaseId) -> bool {
        let Some(state) = self.leases.get_mut(&id) else {
            return false;
        };
        if state.phase == Phase::Revoking {
            return false;
        }
        self.expiry.remove(&(state.expire_at_ms, id));
        state.phase = Phase::Revoking;
        state.expire_at_ms = i64::MIN;
        self.expiry.insert((i64::MIN, id));
        true
    }

    pub(super) fn record_deleted(
        &mut self,
        id: LeaseId,
        deleted_at_ms: i64,
        min_deleted_at_ms: i64,
    ) {
        if let Some(state) = self.leases.remove(&id) {
            self.expiry.remove(&(state.expire_at_ms, id));
        }
        self.trim_recently_deleted(min_deleted_at_ms);
        if self.recently_deleted.len() >= RECENTLY_DELETED_CAP {
            self.recently_deleted.pop_front();
        }
        self.recently_deleted.push_back((id, deleted_at_ms));
    }

    pub(super) fn take_expired(&mut self, now_ms: i64) -> Vec<LeaseId> {
        let mut expired = Vec::new();
        while let Some(&(exp, id)) = self.expiry.first() {
            if exp > now_ms {
                break;
            }
            self.expiry.remove(&(exp, id));
            if let Some(state) = self.leases.get_mut(&id) {
                state.phase = Phase::Revoking;
                expired.push(id);
            }
        }
        expired
    }
}

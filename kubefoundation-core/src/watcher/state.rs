// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use super::Watcher;
use crate::command::WatchFilter;
use crate::mvcc::ChangeCursor;

pub(super) enum WatcherMode {
    Synced,
    Replaying { seq: u64, cancel_rev: i64 },
    Syncing,
}

pub(super) struct WatcherEntry {
    pub(super) min_rev: i64,
    pub(super) cur_rev: i64,
    pub(super) filter: WatchFilter,
    progress_notify: bool,
    pub(super) min_periodic_seq: u64,
    pub(super) notified_in_window: bool,
    mode: WatcherMode,
    pub(super) change_cursor: ChangeCursor,
}

impl WatcherEntry {
    pub(super) fn new(
        min_rev: i64,
        cur_rev: i64,
        filter: WatchFilter,
        progress_notify: bool,
        min_periodic_seq: u64,
        mode: WatcherMode,
    ) -> Self {
        Self {
            min_rev,
            cur_rev,
            filter,
            progress_notify,
            min_periodic_seq,
            notified_in_window: false,
            mode,
            change_cursor: ChangeCursor::default(),
        }
    }

    pub(super) fn next_rev(&self) -> i64 {
        self.cur_rev.saturating_add(1).max(self.min_rev)
    }

    pub(super) fn progress_notify(&self) -> bool {
        self.progress_notify
    }

    pub(super) fn is_synced(&self) -> bool {
        matches!(self.mode, WatcherMode::Synced)
    }

    pub(super) fn is_syncing(&self) -> bool {
        matches!(self.mode, WatcherMode::Syncing)
    }

    pub(super) fn replay_state(&self) -> Option<(u64, i64)> {
        match self.mode {
            WatcherMode::Replaying { seq, cancel_rev } => Some((seq, cancel_rev)),
            WatcherMode::Synced | WatcherMode::Syncing => None,
        }
    }
}

pub(super) struct StreamState {
    pub(super) watcher: Arc<Watcher>,
    pub(super) watchers: HashMap<i64, WatcherEntry>,
    next_watch_id: i64,
    pub(super) local_head: i64,
    progress_notify_count: usize,
}

impl StreamState {
    pub(super) fn new(watcher: Arc<Watcher>, local_head: i64) -> Self {
        watcher.enter_session();
        Self {
            watcher,
            watchers: HashMap::new(),
            next_watch_id: 0,
            local_head,
            progress_notify_count: 0,
        }
    }

    pub(super) fn alloc_watch_id(&mut self) -> i64 {
        let watch_id = self.next_watch_id;
        self.next_watch_id += 1;
        watch_id
    }

    pub(super) fn progress_notify_count(&self) -> usize {
        self.progress_notify_count
    }

    pub(super) fn insert(&mut self, watch_id: i64, entry: WatcherEntry) {
        let (syncing, synced) = if entry.is_synced() { (0, 1) } else { (1, 0) };
        if entry.progress_notify {
            self.progress_notify_count += 1;
        }
        self.watcher
            .adjust_watchers(syncing, synced, isize::from(entry.progress_notify));
        if let Some(prev) = self.watchers.insert(watch_id, entry) {
            if prev.progress_notify {
                self.progress_notify_count -= 1;
            }
            account_removed(&self.watcher, prev);
        }
    }

    pub(super) fn set_mode(&mut self, watch_id: i64, mode: WatcherMode) {
        let Some(entry) = self.watchers.get_mut(&watch_id) else {
            return;
        };
        apply_mode(&self.watcher, entry, mode);
    }

    pub(super) fn sync_to_head(&mut self, watch_id: i64, head: i64) {
        let Some(entry) = self.watchers.get_mut(&watch_id) else {
            return;
        };
        entry.cur_rev = entry.cur_rev.max(head);
        apply_mode(&self.watcher, entry, WatcherMode::Synced);
    }

    pub(super) fn set_mode_at(&mut self, watch_id: i64, cur_rev: i64, mode: WatcherMode) {
        let Some(entry) = self.watchers.get_mut(&watch_id) else {
            return;
        };
        entry.cur_rev = cur_rev;
        apply_mode(&self.watcher, entry, mode);
    }

    pub(super) fn finish_replay_page(
        &mut self,
        watch_id: i64,
        page_rev: i64,
        handoff_head: i64,
        sent: bool,
        next_seq: u64,
        cancel_rev: i64,
    ) -> bool {
        let Some(entry) = self.watchers.get_mut(&watch_id) else {
            return false;
        };
        if entry.replay_state().is_none() {
            return false;
        }
        if sent {
            entry.notified_in_window = true;
        }
        entry.cur_rev = entry.cur_rev.max(page_rev.min(handoff_head));
        if entry.next_rev() > handoff_head {
            apply_mode(&self.watcher, entry, WatcherMode::Synced);
            false
        } else {
            apply_mode(
                &self.watcher,
                entry,
                WatcherMode::Replaying {
                    seq: next_seq,
                    cancel_rev,
                },
            );
            true
        }
    }

    pub(super) fn remove(&mut self, watch_id: i64) -> bool {
        if let Some(entry) = self.watchers.remove(&watch_id) {
            if entry.progress_notify {
                self.progress_notify_count -= 1;
            }
            account_removed(&self.watcher, entry);
            true
        } else {
            false
        }
    }
}

impl Drop for StreamState {
    fn drop(&mut self) {
        for (_, entry) in self.watchers.drain() {
            account_removed(&self.watcher, entry);
        }
        self.watcher.exit_session();
    }
}

fn apply_mode(watcher: &Watcher, entry: &mut WatcherEntry, mode: WatcherMode) {
    if !matches!(mode, WatcherMode::Syncing) {
        entry.change_cursor = ChangeCursor::default();
    }
    let prev = std::mem::replace(&mut entry.mode, mode);
    match (
        matches!(prev, WatcherMode::Synced),
        matches!(entry.mode, WatcherMode::Synced),
    ) {
        (false, true) => watcher.adjust_watchers(-1, 1, 0),
        (true, false) => watcher.adjust_watchers(1, -1, 0),
        (true, true) | (false, false) => {}
    }
}

fn account_removed(watcher: &Watcher, entry: WatcherEntry) {
    let progress_notify = -isize::from(entry.progress_notify);
    if entry.is_synced() {
        watcher.adjust_watchers(0, -1, progress_notify);
    } else {
        watcher.adjust_watchers(-1, 0, progress_notify);
    }
}

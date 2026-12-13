use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::future::BoxFuture;

use super::SessionError;
use super::state::{StreamState, WatcherMode};
use crate::Error;
use crate::command::{ChangePage, WatchCreate};
use crate::metrics::record_watch_session_killed;
use crate::mvcc::ChangeCursor;

const SYNC_CONCURRENCY: usize = 8;

pub(super) enum ReadyCmd {
    Create {
        request: WatchCreate,
        current: i64,
        compact: i64,
    },
    Cancel(i64),
    Progress(i64),
}

#[derive(Default)]
pub(super) struct ReplayQueue {
    queue: VecDeque<i64>,
    set: HashSet<i64>,
}

impl ReplayQueue {
    pub(super) fn enqueue(&mut self, watch_id: i64) {
        if self.set.insert(watch_id) {
            self.queue.push_back(watch_id);
        }
    }

    pub(super) fn pop(&mut self) -> Option<i64> {
        let id = self.queue.pop_front()?;
        self.set.remove(&id);
        Some(id)
    }

    pub(super) fn remove(&mut self, watch_id: i64) {
        if self.set.remove(&watch_id) {
            self.queue.retain(|&id| id != watch_id);
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }
}

enum SyncSlotState {
    Pending(BoxFuture<'static, Result<(ChangePage, ChangeCursor), Error>>),
    Ready(ChangePage, ChangeCursor),
}

struct SyncSlot {
    watch_id: i64,
    start_rev: i64,
    state: SyncSlotState,
}

pub(super) struct SyncPool {
    slots: [Option<SyncSlot>; SYNC_CONCURRENCY],
    wait_queue: VecDeque<i64>,
    wait_set: HashSet<i64>,
    poll_cursor: usize,
    ready_cursor: usize,
}

impl SyncPool {
    pub(super) fn new() -> Self {
        Self {
            slots: [const { None }; SYNC_CONCURRENCY],
            wait_queue: VecDeque::new(),
            wait_set: HashSet::new(),
            poll_cursor: 0,
            ready_cursor: 0,
        }
    }

    pub(super) fn enqueue(&mut self, watch_id: i64) {
        if self.wait_set.contains(&watch_id)
            || self
                .slots
                .iter()
                .any(|slot| slot.as_ref().is_some_and(|s| s.watch_id == watch_id))
        {
            return;
        }
        self.wait_set.insert(watch_id);
        self.wait_queue.push_back(watch_id);
    }

    pub(super) fn remove(&mut self, watch_id: i64) {
        if self.wait_set.remove(&watch_id) {
            self.wait_queue.retain(|&id| id != watch_id);
        }
        for slot in &mut self.slots {
            if slot.as_ref().is_some_and(|s| s.watch_id == watch_id) {
                *slot = None;
            }
        }
    }

    pub(super) fn has_pending(&self) -> bool {
        self.slots.iter().any(|slot| {
            matches!(
                slot,
                Some(SyncSlot {
                    state: SyncSlotState::Pending(_),
                    ..
                })
            )
        })
    }

    pub(super) fn has_ready(&self) -> bool {
        self.slots.iter().any(|slot| {
            matches!(
                slot,
                Some(SyncSlot {
                    state: SyncSlotState::Ready(..),
                    ..
                })
            )
        })
    }

    pub(super) fn take_ready(&mut self) -> Option<(i64, i64, ChangePage, ChangeCursor)> {
        let start = self.ready_cursor;
        for offset in 0..SYNC_CONCURRENCY {
            let idx = (start + offset) % SYNC_CONCURRENCY;
            if matches!(
                self.slots[idx],
                Some(SyncSlot {
                    state: SyncSlotState::Ready(..),
                    ..
                })
            ) {
                let entry = self.slots[idx].take().expect("ready sync slot missing");
                let SyncSlotState::Ready(page, cursor) = entry.state else {
                    unreachable!("checked ready state");
                };
                self.ready_cursor = (idx + 1) % SYNC_CONCURRENCY;
                return Some((entry.watch_id, entry.start_rev, page, cursor));
            }
        }
        None
    }

    pub(super) fn poll_slots_cx(&mut self, cx: &mut Context<'_>) -> Result<bool, Error> {
        let start = self.poll_cursor;
        let mut progressed = false;
        let mut next_cursor = start;
        for offset in 0..SYNC_CONCURRENCY {
            let idx = (start + offset) % SYNC_CONCURRENCY;
            let Some(entry) = &mut self.slots[idx] else {
                continue;
            };
            let SyncSlotState::Pending(fut) = &mut entry.state else {
                continue;
            };
            if let Poll::Ready(res) = fut.as_mut().poll(cx) {
                next_cursor = (idx + 1) % SYNC_CONCURRENCY;
                match res {
                    Ok((page, cursor)) => {
                        entry.state = SyncSlotState::Ready(page, cursor);
                        progressed = true;
                    }
                    Err(err) => {
                        self.slots[idx] = None;
                        return Err(err);
                    }
                }
            }
        }
        self.poll_cursor = next_cursor;
        Ok(progressed)
    }

    pub(super) fn pump(&mut self, state: &mut StreamState) {
        while let Some(free) = self.slots.iter_mut().find(|slot| slot.is_none()) {
            let Some(watch_id) = self.wait_queue.pop_front() else {
                break;
            };
            self.wait_set.remove(&watch_id);
            let Some(entry) = state.watchers.get_mut(&watch_id) else {
                continue;
            };
            if !entry.is_syncing() {
                continue;
            }
            let start_rev = entry.next_rev();
            if start_rev > state.local_head {
                state.set_mode(watch_id, WatcherMode::Synced);
                continue;
            }
            let head = state.watcher.head().max(state.local_head);
            let ring_start = state.watcher.ring().start_rev();
            let scan_target = if start_rev < ring_start && ring_start <= head {
                (ring_start - 1).max(start_rev)
            } else {
                head
            };
            let mut cursor = std::mem::take(&mut entry.change_cursor);
            let watcher = Arc::clone(&state.watcher);
            let sem = Arc::clone(watcher.sync_semaphore());
            let keys = entry.filter.keys.clone();
            let need_prev_kv = entry.filter.prev_kv;
            let fut = Box::pin(async move {
                let _permit = sem
                    .acquire_owned()
                    .await
                    .expect("watcher sync semaphore never closed");
                let page = watcher
                    .mvcc
                    .sync_change_page(
                        start_rev,
                        scan_target,
                        &keys,
                        need_prev_kv,
                        super::WATCH_PAGE_BYTES,
                        &mut cursor,
                    )
                    .await?;
                Ok((page, cursor))
            });
            *free = Some(SyncSlot {
                watch_id,
                start_rev,
                state: SyncSlotState::Pending(fut),
            });
        }
    }
}

pub(super) fn poll_background_cx<E>(
    cx: &mut Context<'_>,
    pending_cmd: &mut Option<BoxFuture<'static, Result<ReadyCmd, SessionError<E>>>>,
    ready_cmd: &mut Option<ReadyCmd>,
    sync_pool: &mut SyncPool,
) -> Poll<Result<(), SessionError<E>>> {
    let mut ready = false;
    if ready_cmd.is_none()
        && let Some(fut) = pending_cmd.as_mut()
        && let Poll::Ready(res) = fut.as_mut().poll(cx)
    {
        *pending_cmd = None;
        match res {
            Ok(cmd) => {
                *ready_cmd = Some(cmd);
                ready = true;
            }
            Err(err) => {
                if matches!(err, SessionError::Core(_)) {
                    record_watch_session_killed("snapshot_error");
                }
                return Poll::Ready(Err(err));
            }
        }
    }
    match sync_pool.poll_slots_cx(cx) {
        Ok(progressed) => {
            if progressed {
                ready = true;
            }
        }
        Err(err) => {
            record_watch_session_killed("sync_error");
            return Poll::Ready(Err(SessionError::Core(err)));
        }
    }
    if ready {
        Poll::Ready(Ok(()))
    } else {
        Poll::Pending
    }
}

pub(super) async fn step_background<E>(
    pending_cmd: &mut Option<BoxFuture<'static, Result<ReadyCmd, SessionError<E>>>>,
    ready_cmd: &mut Option<ReadyCmd>,
    sync_pool: &mut SyncPool,
) -> Result<(), SessionError<E>> {
    let poll_cmd = pending_cmd.is_some() && ready_cmd.is_none();
    let poll_sync = sync_pool.has_pending();
    if !poll_cmd && !poll_sync {
        return std::future::pending().await;
    }
    std::future::poll_fn(|cx| poll_background_cx(cx, pending_cmd, ready_cmd, sync_pool)).await
}

#[cfg(test)]
impl SyncPool {
    pub(super) fn set_pending_slot(
        &mut self,
        idx: usize,
        watch_id: i64,
        start_rev: i64,
        fut: BoxFuture<'static, Result<(ChangePage, ChangeCursor), Error>>,
    ) {
        self.slots[idx] = Some(SyncSlot {
            watch_id,
            start_rev,
            state: SyncSlotState::Pending(fut),
        });
    }

    pub(super) fn set_ready_slot(
        &mut self,
        idx: usize,
        watch_id: i64,
        start_rev: i64,
        page: ChangePage,
        cursor: ChangeCursor,
    ) {
        self.slots[idx] = Some(SyncSlot {
            watch_id,
            start_rev,
            state: SyncSlotState::Ready(page, cursor),
        });
    }
}

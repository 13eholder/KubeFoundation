use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;

use super::progress::ProgressTracker;
use super::ring::{ReplayStart, ReplayStep, RingPoll};
use super::{StreamMsg, Watcher};
use crate::Error;
use crate::command::{ChangePage, Event, WatchCreate, WatchFilter};
use crate::metrics::{
    record_watch_events_sent, record_watch_lagged_resync, record_watch_recent_lookup,
    record_watch_session_killed,
};
use crate::mvcc::ChangeCursor;
use crate::util::wait_flag;

const SYNC_CONCURRENCY: usize = 8;
const RING_TURN_BUDGET: usize = 16;
const MAX_WATCHERS_PER_SESSION: usize = 1024;
const SEND_OUT_STALL_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub(crate) enum SessionError<E> {
    Core(Error),
    Inbound(E),
}

pub(super) enum WatcherMode {
    Synced,
    Replaying { seq: u64, cancel_rev: i64 },
    Syncing,
}

pub(super) struct WatcherEntry {
    pub(super) min_rev: i64,
    pub(super) cur_rev: i64,
    pub(super) filter: WatchFilter,
    pub(super) progress_notify: bool,
    pub(super) min_periodic_seq: u64,
    pub(super) notified_in_window: bool,
    pub(super) mode: WatcherMode,
    pub(super) change_cursor: ChangeCursor,
}

impl WatcherEntry {
    pub(super) fn next_rev(&self) -> i64 {
        self.cur_rev.saturating_add(1).max(self.min_rev)
    }

    pub(super) fn is_synced(&self) -> bool {
        matches!(self.mode, WatcherMode::Synced)
    }

    pub(super) fn is_syncing(&self) -> bool {
        matches!(self.mode, WatcherMode::Syncing)
    }
}

pub(crate) enum StreamCmd {
    Create(WatchCreate),
    Cancel(i64),
    Progress,
}

enum ReadyCmd {
    Create {
        request: WatchCreate,
        current: i64,
        compact: i64,
    },
    Cancel(i64),
    Progress(i64),
}

struct OutQueueInner {
    queue: VecDeque<StreamMsg>,
    closed: bool,
    aborted: bool,
}

struct OutQueue {
    capacity: usize,
    inner: Mutex<OutQueueInner>,
    space: Notify,
    data: Notify,
}

enum TryPush {
    Pushed,
    Full(StreamMsg),
    Closed,
}

impl OutQueue {
    fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity,
            inner: Mutex::new(OutQueueInner {
                queue: VecDeque::with_capacity(capacity.min(64)),
                closed: false,
                aborted: false,
            }),
            space: Notify::new(),
            data: Notify::new(),
        })
    }

    fn try_push(&self, msg: StreamMsg) -> TryPush {
        let mut inner = self.inner.lock().expect("watch out queue poisoned");
        if inner.closed {
            return TryPush::Closed;
        }
        if inner.queue.len() >= self.capacity {
            return TryPush::Full(msg);
        }
        inner.queue.push_back(msg);
        drop(inner);
        self.data.notify_one();
        TryPush::Pushed
    }

    fn close(&self) {
        let mut inner = self.inner.lock().expect("watch out queue poisoned");
        inner.closed = true;
        drop(inner);
        self.data.notify_waiters();
        self.space.notify_waiters();
    }

    fn abort(&self) {
        let mut inner = self.inner.lock().expect("watch out queue poisoned");
        inner.queue.clear();
        inner.closed = true;
        inner.aborted = true;
        drop(inner);
        self.data.notify_waiters();
        self.space.notify_waiters();
    }

    fn close_and_clear(&self) {
        let mut inner = self.inner.lock().expect("watch out queue poisoned");
        inner.queue.clear();
        inner.closed = true;
        drop(inner);
        self.space.notify_waiters();
    }

    async fn closed(&self) {
        loop {
            let notified = self.space.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inner.lock().expect("watch out queue poisoned").closed {
                return;
            }
            notified.await;
        }
    }

    async fn pop(&self) -> Option<StreamMsg> {
        loop {
            let notified = self.data.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut inner = self.inner.lock().expect("watch out queue poisoned");
                if inner.aborted {
                    inner.queue.clear();
                    return None;
                }
                if let Some(msg) = inner.queue.pop_front() {
                    drop(inner);
                    self.space.notify_one();
                    return Some(msg);
                }
                if inner.closed {
                    return None;
                }
            }
            notified.await;
        }
    }
}

struct OutQueueSender(Arc<OutQueue>);

impl Drop for OutQueueSender {
    fn drop(&mut self) {
        self.0.close();
    }
}

impl Watcher {
    pub(crate) fn stream_with<S, E>(self: &Arc<Self>, inbound: S) -> WatchStreamReceiver<E>
    where
        S: Stream<Item = Result<StreamCmd, E>> + Send + Unpin + 'static,
        E: Send + 'static,
    {
        self.open_stream(inbound, self.config.event_queue)
    }

    fn open_stream<S, E>(self: &Arc<Self>, inbound: S, capacity: usize) -> WatchStreamReceiver<E>
    where
        S: Stream<Item = Result<StreamCmd, E>> + Send + Unpin + 'static,
        E: Send + 'static,
    {
        let queue = OutQueue::new(capacity);
        let mut session = WatchSession::new(
            Arc::clone(self),
            inbound,
            OutQueueSender(Arc::clone(&queue)),
        );
        let task = tokio::spawn(async move {
            let res = session.run().await;
            if res.is_err() {
                session.out_tx.0.abort();
            }
            res
        });
        WatchStreamReceiver {
            queue,
            task: Some(task),
        }
    }
}

pub(crate) struct WatchStreamReceiver<E> {
    queue: Arc<OutQueue>,
    task: Option<JoinHandle<Result<(), SessionError<E>>>>,
}

impl<E> WatchStreamReceiver<E> {
    pub(crate) async fn recv(&mut self) -> Result<Option<StreamMsg>, SessionError<E>> {
        if let Some(msg) = self.queue.pop().await {
            return Ok(Some(msg));
        }
        let Some(task) = self.task.as_mut() else {
            return Ok(None);
        };
        let res = task.await;
        self.task = None;
        match res {
            Ok(Ok(())) => Ok(None),
            Ok(Err(err)) => Err(err),
            Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
            Err(err) => Err(SessionError::Core(Error::Internal(format!(
                "watch stream task failed: {err}"
            )))),
        }
    }
}

impl<E> Drop for WatchStreamReceiver<E> {
    fn drop(&mut self) {
        self.queue.close_and_clear();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

struct StreamState {
    watcher: Arc<Watcher>,
    watchers: HashMap<i64, WatcherEntry>,
    next_watch_id: i64,
    local_head: i64,
    progress_notify_count: usize,
}

impl StreamState {
    fn new(watcher: Arc<Watcher>, local_head: i64) -> Self {
        watcher.enter_session();
        Self {
            watcher,
            watchers: HashMap::new(),
            next_watch_id: 0,
            local_head,
            progress_notify_count: 0,
        }
    }

    fn insert(&mut self, watch_id: i64, entry: WatcherEntry) {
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

    fn set_mode(&mut self, watch_id: i64, mode: WatcherMode) {
        let Some(entry) = self.watchers.get_mut(&watch_id) else {
            return;
        };
        if !matches!(mode, WatcherMode::Syncing) {
            entry.change_cursor = ChangeCursor::default();
        }
        let prev = std::mem::replace(&mut entry.mode, mode);
        match (
            matches!(prev, WatcherMode::Synced),
            matches!(entry.mode, WatcherMode::Synced),
        ) {
            (false, true) => self.watcher.adjust_watchers(-1, 1, 0),
            (true, false) => self.watcher.adjust_watchers(1, -1, 0),
            (true, true) | (false, false) => {}
        }
    }

    fn remove(&mut self, watch_id: i64) -> bool {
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

fn account_removed(watcher: &Watcher, entry: WatcherEntry) {
    let progress_notify = -isize::from(entry.progress_notify);
    if entry.is_synced() {
        watcher.adjust_watchers(0, -1, progress_notify);
    } else {
        watcher.adjust_watchers(-1, 0, progress_notify);
    }
}

#[derive(Default)]
struct ReplayQueue {
    queue: VecDeque<i64>,
    set: HashSet<i64>,
}

impl ReplayQueue {
    fn enqueue(&mut self, watch_id: i64) {
        if self.set.insert(watch_id) {
            self.queue.push_back(watch_id);
        }
    }

    fn pop(&mut self) -> Option<i64> {
        let id = self.queue.pop_front()?;
        self.set.remove(&id);
        Some(id)
    }

    fn remove(&mut self, watch_id: i64) {
        if self.set.remove(&watch_id) {
            self.queue.retain(|&id| id != watch_id);
        }
    }

    fn is_empty(&self) -> bool {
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

struct SyncPool {
    slots: [Option<SyncSlot>; SYNC_CONCURRENCY],
    wait_queue: VecDeque<i64>,
    wait_set: HashSet<i64>,
    poll_cursor: usize,
}

impl SyncPool {
    fn new() -> Self {
        Self {
            slots: [const { None }; SYNC_CONCURRENCY],
            wait_queue: VecDeque::new(),
            wait_set: HashSet::new(),
            poll_cursor: 0,
        }
    }

    fn enqueue(&mut self, watch_id: i64) {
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

    fn remove(&mut self, watch_id: i64) {
        if self.wait_set.remove(&watch_id) {
            self.wait_queue.retain(|&id| id != watch_id);
        }
        for slot in &mut self.slots {
            if slot.as_ref().is_some_and(|s| s.watch_id == watch_id) {
                *slot = None;
            }
        }
    }

    fn has_pending(&self) -> bool {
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

    fn has_ready(&self) -> bool {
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

    fn take_ready(&mut self) -> Option<(i64, i64, ChangePage, ChangeCursor)> {
        for slot in &mut self.slots {
            if matches!(
                slot,
                Some(SyncSlot {
                    state: SyncSlotState::Ready(..),
                    ..
                })
            ) {
                let entry = slot.take().expect("ready sync slot missing");
                let SyncSlotState::Ready(page, cursor) = entry.state else {
                    unreachable!("checked ready state");
                };
                return Some((entry.watch_id, entry.start_rev, page, cursor));
            }
        }
        None
    }

    fn poll_slots_cx(&mut self, cx: &mut std::task::Context<'_>) -> Result<bool, Error> {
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

    fn pump(&mut self, state: &mut StreamState) {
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
            let page_bytes = watcher.page_bytes();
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
                        page_bytes,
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

enum CatchUpOutcome {
    Synced,
    Replaying,
    Syncing,
    Canceled,
    Closed,
}

struct CatchUpSpec {
    watch_id: i64,
    min_rev: i64,
    next_rev: i64,
    handoff_head: i64,
    filter: WatchFilter,
    progress_notify: bool,
    cancel_rev: i64,
    existing: bool,
}

struct WatchSession<S, E> {
    state: StreamState,
    progress: ProgressTracker,
    inbound: S,
    inbound_eof: bool,
    pending_cmd: Option<BoxFuture<'static, Result<ReadyCmd, SessionError<E>>>>,
    ready_cmd: Option<ReadyCmd>,
    replay_queue: ReplayQueue,
    sync_pool: SyncPool,
    out_tx: OutQueueSender,
    seq_rx: watch::Receiver<u64>,
    cursor_seq: u64,
    periodic_rx: watch::Receiver<(u64, i64)>,
    completed_periodic_seq: u64,
    drain: watch::Receiver<bool>,
}

impl<S, E> WatchSession<S, E>
where
    S: Stream<Item = Result<StreamCmd, E>> + Unpin,
    E: Send + 'static,
{
    fn new(watcher: Arc<Watcher>, inbound: S, out_tx: OutQueueSender) -> Self {
        let drain = watcher.subscribe_drain();
        let mut periodic_rx = watcher.subscribe_periodic();
        let (completed_periodic_seq, _) = *periodic_rx.borrow_and_update();
        let (seq_rx, cursor_seq, local_head) = watcher.ring().subscribe();
        let state = StreamState::new(watcher, local_head);
        Self {
            state,
            progress: ProgressTracker::new(),
            inbound,
            inbound_eof: false,
            pending_cmd: None,
            ready_cmd: None,
            replay_queue: ReplayQueue::default(),
            sync_pool: SyncPool::new(),
            out_tx,
            seq_rx,
            cursor_seq,
            periodic_rx,
            completed_periodic_seq,
            drain,
        }
    }

    fn has_ready_periodic(&self) -> bool {
        let (tick_seq, target) = *self.periodic_rx.borrow();
        tick_seq > self.completed_periodic_seq && self.state.local_head >= target
    }

    async fn poll_interleaved_once(&mut self) -> Result<(), SessionError<E>> {
        self.sync_pool.pump(&mut self.state);
        std::future::poll_fn(|cx| {
            if !self.inbound_eof
                && self.pending_cmd.is_none()
                && self.ready_cmd.is_none()
                && let Poll::Ready(res) = self.inbound.poll_next_unpin(cx)
            {
                match res {
                    Some(Ok(cmd)) => {
                        if let Err(err) = self.start_cmd(cmd) {
                            return Poll::Ready(Err(err));
                        }
                    }
                    Some(Err(err)) => return Poll::Ready(Err(SessionError::Inbound(err))),
                    None => self.inbound_eof = true,
                }
            }
            match poll_background_cx(
                cx,
                &mut self.pending_cmd,
                &mut self.ready_cmd,
                &mut self.sync_pool,
            ) {
                Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
                Poll::Ready(Ok(())) | Poll::Pending => Poll::Ready(Ok(())),
            }
        })
        .await
    }

    async fn checkpoint_turn(&mut self, turn_steps: &mut usize) -> Result<(), SessionError<E>> {
        if *turn_steps >= RING_TURN_BUDGET {
            *turn_steps = 0;
            self.poll_interleaved_once().await?;
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    async fn run(&mut self) -> Result<(), SessionError<E>> {
        if *self.drain.borrow() {
            return Ok(());
        }
        let mut turn_steps = 0usize;
        loop {
            if *self.drain.borrow() {
                return Ok(());
            }
            if let Some(cmd) = self.ready_cmd.take() {
                if !self.handle_ready_cmd(cmd).await? {
                    return Ok(());
                }
                turn_steps += 1;
                self.checkpoint_turn(&mut turn_steps).await?;
                continue;
            }
            if let Some((watch_id, start_rev, page, cursor)) = self.sync_pool.take_ready() {
                if !self
                    .handle_sync_page(watch_id, start_rev, page, cursor)
                    .await?
                {
                    return Ok(());
                }
                turn_steps += 1;
                self.checkpoint_turn(&mut turn_steps).await?;
                continue;
            }
            if !self.replay_queue.is_empty() {
                let rem = RING_TURN_BUDGET.saturating_sub(turn_steps).max(1);
                let replay_budget = if *self.seq_rx.borrow() > self.cursor_seq {
                    rem.min(RING_TURN_BUDGET / 2)
                } else {
                    rem
                };
                let (keep_running, replay_steps) = self.drain_replay_turn(replay_budget).await?;
                if !keep_running {
                    return Ok(());
                }
                turn_steps += replay_steps;
                if self.ready_cmd.is_some() || turn_steps >= RING_TURN_BUDGET {
                    self.sync_pool.pump(&mut self.state);
                    if !self.flush_progress().await? {
                        return Ok(());
                    }
                    self.checkpoint_turn(&mut turn_steps).await?;
                    continue;
                }
            }
            let ring_budget = RING_TURN_BUDGET.saturating_sub(turn_steps).max(1);
            let (keep_running, ring_steps) = self.drain_ring_turn(ring_budget).await?;
            if !keep_running {
                return Ok(());
            }
            turn_steps += ring_steps;
            self.sync_pool.pump(&mut self.state);
            if !self.flush_progress().await? {
                return Ok(());
            }
            if self.ready_cmd.is_some()
                || self.sync_pool.has_ready()
                || !self.replay_queue.is_empty()
                || *self.seq_rx.borrow_and_update() > self.cursor_seq
                || (self.state.progress_notify_count > 0 && self.has_ready_periodic())
            {
                self.checkpoint_turn(&mut turn_steps).await?;
                continue;
            }
            turn_steps = 0;
            if self.inbound_eof
                && self.pending_cmd.is_none()
                && self.ready_cmd.is_none()
                && self.state.watchers.is_empty()
                && !self.progress.has_pending_manual()
            {
                return Ok(());
            }

            tokio::select! {
                _ = wait_flag(&mut self.drain) => return Ok(()),
                _ = self.out_tx.0.closed() => return Ok(()),
                res = self.inbound.next(),
                    if !self.inbound_eof && self.pending_cmd.is_none() && self.ready_cmd.is_none() => {
                    match res {
                        Some(Ok(cmd)) => self.start_cmd(cmd)?,
                        Some(Err(err)) => return Err(SessionError::Inbound(err)),
                        None => self.inbound_eof = true,
                    }
                }
                bg = step_background(&mut self.pending_cmd, &mut self.ready_cmd, &mut self.sync_pool) => bg?,
                changed = self.seq_rx.changed() => {
                    if changed.is_err() {
                        return Ok(());
                    }
                }
                changed = self.periodic_rx.changed(), if self.state.progress_notify_count > 0 => {
                    if changed.is_err() {
                        return Ok(());
                    }
                }
            }
        }
    }

    async fn drain_replay_turn(&mut self, budget: usize) -> Result<(bool, usize), SessionError<E>> {
        let mut steps = 0usize;
        for _ in 0..budget {
            if self.ready_cmd.is_some() {
                break;
            }
            let Some(watch_id) = self.replay_queue.pop() else {
                break;
            };
            let (seq, cancel_rev, next_rev) = {
                let Some(entry) = self.state.watchers.get(&watch_id) else {
                    continue;
                };
                let WatcherMode::Replaying { seq, cancel_rev } = entry.mode else {
                    continue;
                };
                (seq, cancel_rev, entry.next_rev())
            };
            let handoff_head = self.state.local_head;
            if next_rev > handoff_head {
                if let Some(entry) = self.state.watchers.get_mut(&watch_id) {
                    entry.cur_rev = entry.cur_rev.max(handoff_head);
                }
                self.state.set_mode(watch_id, WatcherMode::Synced);
                continue;
            }
            let cached_compact = self.state.watcher.mvcc.cached_compact_revision();
            match self
                .state
                .watcher
                .ring()
                .poll_replay(seq, next_rev, handoff_head, cached_compact)
            {
                ReplayStep::Compacted(compact_revision) => {
                    steps += 1;
                    self.remove_watcher(watch_id);
                    if !self
                        .send_out(StreamMsg::Canceled {
                            watch_id,
                            revision: cancel_rev.max(handoff_head),
                            compact_revision,
                        })
                        .await?
                    {
                        return Ok((false, steps));
                    }
                }
                ReplayStep::Done => {
                    if let Some(entry) = self.state.watchers.get_mut(&watch_id) {
                        entry.cur_rev = entry.cur_rev.max(handoff_head);
                    }
                    self.state.set_mode(watch_id, WatcherMode::Synced);
                }
                ReplayStep::Evicted => {
                    steps += 1;
                    self.state.set_mode(watch_id, WatcherMode::Syncing);
                    self.sync_pool.enqueue(watch_id);
                    record_watch_lagged_resync(1);
                }
                ReplayStep::Page(page) => {
                    steps += 1;
                    let matched: Vec<_> = {
                        let Some(entry) = self.state.watchers.get(&watch_id) else {
                            continue;
                        };
                        page.events
                            .iter()
                            .filter(|event| {
                                event.kv.mod_revision <= handoff_head
                                    && entry.filter.matches(event, next_rev)
                            })
                            .map(|event| entry.filter.project(event))
                            .collect()
                    };
                    let sent = !matched.is_empty();
                    if sent {
                        let count = matched.len();
                        if !self
                            .send_out(StreamMsg::Event {
                                watch_id,
                                revision: page.revision.min(handoff_head),
                                events: matched,
                            })
                            .await?
                        {
                            return Ok((false, steps));
                        }
                        record_watch_events_sent(count);
                    }
                    let done = if let Some(entry) = self.state.watchers.get_mut(&watch_id)
                        && matches!(entry.mode, WatcherMode::Replaying { .. })
                    {
                        if sent {
                            entry.notified_in_window = true;
                        }
                        entry.cur_rev = entry.cur_rev.max(page.revision.min(handoff_head));
                        if entry.next_rev() > handoff_head {
                            true
                        } else {
                            entry.mode = WatcherMode::Replaying {
                                seq: seq + 1,
                                cancel_rev,
                            };
                            self.replay_queue.enqueue(watch_id);
                            false
                        }
                    } else {
                        false
                    };
                    if done {
                        self.state.set_mode(watch_id, WatcherMode::Synced);
                    }
                }
            }
        }
        Ok((true, steps))
    }

    async fn drain_ring_turn(&mut self, budget: usize) -> Result<(bool, usize), SessionError<E>> {
        let mut steps = 0usize;
        for _ in 0..budget {
            if self.ready_cmd.is_some() {
                break;
            }
            let poll = self.state.watcher.ring().poll_seq(self.cursor_seq);
            match poll {
                RingPoll::CaughtUp => break,
                RingPoll::Page(page) => {
                    self.cursor_seq += 1;
                    steps += 1;
                    if !self.handle_page(&page).await? {
                        return Ok((false, steps));
                    }
                }
                RingPoll::Evicted {
                    new_seq,
                    new_head,
                    ring_start_rev,
                } => {
                    steps += 1;
                    if !self
                        .handle_evicted(new_seq, new_head, ring_start_rev)
                        .await?
                    {
                        return Ok((false, steps));
                    }
                    break;
                }
            }
        }
        Ok((true, steps))
    }

    fn start_cmd(&mut self, cmd: StreamCmd) -> Result<(), SessionError<E>> {
        match cmd {
            StreamCmd::Create(request) => {
                if self.state.watchers.len() >= MAX_WATCHERS_PER_SESSION {
                    return Err(SessionError::Core(Error::Invalid(
                        "watch session watcher limit exceeded",
                    )));
                }
                let watcher = Arc::clone(&self.state.watcher);
                self.pending_cmd = Some(Box::pin(async move {
                    let (current, compact) = watcher
                        .mvcc
                        .watch_create_snapshot()
                        .await
                        .map_err(SessionError::Core)?;
                    Ok(ReadyCmd::Create {
                        request,
                        current,
                        compact,
                    })
                }));
            }
            StreamCmd::Cancel(watch_id) => {
                self.ready_cmd = Some(ReadyCmd::Cancel(watch_id));
            }
            StreamCmd::Progress => {
                let watcher = Arc::clone(&self.state.watcher);
                self.pending_cmd = Some(Box::pin(async move {
                    let target = watcher
                        .mvcc
                        .current_revision()
                        .await
                        .map_err(SessionError::Core)?;
                    watcher.request_progress(target);
                    Ok(ReadyCmd::Progress(target))
                }));
            }
        }
        Ok(())
    }

    async fn handle_ready_cmd(&mut self, cmd: ReadyCmd) -> Result<bool, SessionError<E>> {
        match cmd {
            ReadyCmd::Create {
                request,
                current,
                compact,
            } => self.create_watch(request, current, compact).await,
            ReadyCmd::Cancel(watch_id) => {
                if self.remove_watcher(watch_id) {
                    self.send_out(StreamMsg::Canceled {
                        watch_id,
                        revision: self.state.local_head,
                        compact_revision: 0,
                    })
                    .await
                } else {
                    Ok(true)
                }
            }
            ReadyCmd::Progress(target) => {
                self.progress.request_manual(target);
                Ok(true)
            }
        }
    }

    fn remove_watcher(&mut self, watch_id: i64) -> bool {
        self.replay_queue.remove(watch_id);
        self.sync_pool.remove(watch_id);
        self.state.remove(watch_id)
    }

    async fn send_out(&mut self, mut msg: StreamMsg) -> Result<bool, SessionError<E>> {
        let stall = tokio::time::sleep(SEND_OUT_STALL_TIMEOUT);
        tokio::pin!(stall);
        loop {
            let new_cmd = {
                let space = self.out_tx.0.space.notified();
                tokio::pin!(space);
                space.as_mut().enable();
                match self.out_tx.0.try_push(msg) {
                    TryPush::Pushed => return Ok(true),
                    TryPush::Closed => return Ok(false),
                    TryPush::Full(pending) => msg = pending,
                }
                tokio::select! {
                    biased;
                    _ = wait_flag(&mut self.drain) => return Ok(false),
                    _ = &mut space => None,
                    _ = &mut stall => {
                        record_watch_session_killed("slow_consumer");
                        return Err(SessionError::Core(Error::Timeout));
                    }
                    res = self.inbound.next(),
                        if !self.inbound_eof && self.pending_cmd.is_none() && self.ready_cmd.is_none() => {
                        match res {
                            Some(Ok(cmd)) => Some(cmd),
                            Some(Err(err)) => return Err(SessionError::Inbound(err)),
                            None => {
                                self.inbound_eof = true;
                                None
                            }
                        }
                    }
                    bg = step_background(&mut self.pending_cmd, &mut self.ready_cmd, &mut self.sync_pool) => {
                        bg?;
                        None
                    }
                }
            };
            if let Some(cmd) = new_cmd {
                self.start_cmd(cmd)?;
            }
        }
    }

    async fn flush_progress(&mut self) -> Result<bool, SessionError<E>> {
        let msgs = self.progress.collect_ready(&self.state.watchers);
        for msg in msgs {
            if !self.send_out(msg).await? {
                return Ok(false);
            }
        }
        let (tick_seq, target) = *self.periodic_rx.borrow_and_update();
        if tick_seq > self.completed_periodic_seq && self.state.local_head >= target {
            self.completed_periodic_seq = tick_seq;
            if self.state.progress_notify_count > 0 {
                let mut periodic = Vec::new();
                for (&watch_id, entry) in &mut self.state.watchers {
                    if !entry.progress_notify || tick_seq < entry.min_periodic_seq {
                        continue;
                    }
                    if !entry.is_synced()
                        || entry.cur_rev < target
                        || entry.cur_rev.saturating_add(1) < entry.min_rev
                    {
                        continue;
                    }
                    if entry.notified_in_window {
                        entry.notified_in_window = false;
                    } else {
                        periodic.push((watch_id, entry.cur_rev));
                    }
                }
                periodic.sort_unstable_by_key(|(watch_id, _)| *watch_id);
                for (watch_id, revision) in periodic {
                    if !self
                        .send_out(StreamMsg::Progress { watch_id, revision })
                        .await?
                    {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }

    fn apply_catch_up_state(
        &mut self,
        spec: CatchUpSpec,
        cur_rev: i64,
        notified_in_window: bool,
        mode: WatcherMode,
    ) {
        if spec.existing {
            if let Some(entry) = self.state.watchers.get_mut(&spec.watch_id) {
                entry.cur_rev = match mode {
                    WatcherMode::Synced => entry.cur_rev.max(cur_rev),
                    WatcherMode::Replaying { .. } | WatcherMode::Syncing => cur_rev,
                };
                if notified_in_window {
                    entry.notified_in_window = true;
                }
            }
            self.state.set_mode(spec.watch_id, mode);
        } else {
            let (cur_periodic_seq, _) = *self.periodic_rx.borrow_and_update();
            if self.state.progress_notify_count == 0 && spec.progress_notify {
                self.completed_periodic_seq = self.completed_periodic_seq.max(cur_periodic_seq);
            }
            self.state.insert(
                spec.watch_id,
                WatcherEntry {
                    min_rev: spec.min_rev,
                    cur_rev,
                    filter: spec.filter,
                    progress_notify: spec.progress_notify,
                    min_periodic_seq: cur_periodic_seq.saturating_add(1),
                    notified_in_window,
                    mode,
                    change_cursor: ChangeCursor::default(),
                },
            );
        }
    }

    async fn catch_up_or_sync(
        &mut self,
        spec: CatchUpSpec,
    ) -> Result<CatchUpOutcome, SessionError<E>> {
        if spec.next_rev > spec.handoff_head {
            let cur_rev = spec.handoff_head;
            self.apply_catch_up_state(spec, cur_rev, false, WatcherMode::Synced);
            return Ok(CatchUpOutcome::Synced);
        }
        let cached_compact = self.state.watcher.mvcc.cached_compact_revision();
        match self.state.watcher.ring().locate_replay(
            spec.next_rev,
            spec.handoff_head,
            cached_compact,
        ) {
            ReplayStart::Compacted(compact_revision) => {
                self.remove_watcher(spec.watch_id);
                if !self
                    .send_out(StreamMsg::Canceled {
                        watch_id: spec.watch_id,
                        revision: spec.cancel_rev.max(spec.handoff_head),
                        compact_revision,
                    })
                    .await?
                {
                    return Ok(CatchUpOutcome::Closed);
                }
                Ok(CatchUpOutcome::Canceled)
            }
            ReplayStart::Done => {
                record_watch_recent_lookup(true);
                let cur_rev = spec.handoff_head;
                self.apply_catch_up_state(spec, cur_rev, false, WatcherMode::Synced);
                Ok(CatchUpOutcome::Synced)
            }
            ReplayStart::FromSeq(seq) => {
                record_watch_recent_lookup(true);
                let watch_id = spec.watch_id;
                let cancel_rev = spec.cancel_rev;
                let cur_rev = spec.next_rev.saturating_sub(1);
                self.apply_catch_up_state(
                    spec,
                    cur_rev,
                    false,
                    WatcherMode::Replaying { seq, cancel_rev },
                );
                self.replay_queue.enqueue(watch_id);
                Ok(CatchUpOutcome::Replaying)
            }
            ReplayStart::Miss => {
                record_watch_recent_lookup(false);
                let watch_id = spec.watch_id;
                let cur_rev = spec.next_rev.saturating_sub(1);
                self.apply_catch_up_state(spec, cur_rev, false, WatcherMode::Syncing);
                self.sync_pool.enqueue(watch_id);
                Ok(CatchUpOutcome::Syncing)
            }
        }
    }

    async fn create_watch(
        &mut self,
        request: WatchCreate,
        current: i64,
        compact: i64,
    ) -> Result<bool, SessionError<E>> {
        let min_rev = if request.start_revision == 0 {
            current + 1
        } else {
            request.start_revision
        };
        let watch_id = self.state.next_watch_id;
        self.state.next_watch_id += 1;
        if !self
            .send_out(StreamMsg::Created {
                watch_id,
                revision: current,
            })
            .await?
        {
            return Ok(false);
        }
        if min_rev < compact {
            return self
                .send_out(StreamMsg::Canceled {
                    watch_id,
                    revision: current,
                    compact_revision: compact,
                })
                .await;
        }
        let outcome = self
            .catch_up_or_sync(CatchUpSpec {
                watch_id,
                min_rev,
                next_rev: min_rev,
                handoff_head: self.state.local_head,
                filter: request.filter,
                progress_notify: request.progress_notify,
                cancel_rev: current,
                existing: false,
            })
            .await?;
        Ok(!matches!(outcome, CatchUpOutcome::Closed))
    }

    async fn handle_sync_page(
        &mut self,
        watch_id: i64,
        start_rev: i64,
        page: ChangePage,
        next_cursor: ChangeCursor,
    ) -> Result<bool, SessionError<E>> {
        let Some(entry) = self.state.watchers.get(&watch_id) else {
            return Ok(true);
        };
        if !entry.is_syncing() || entry.next_rev() != start_rev {
            return Ok(true);
        }
        if page.compacted && start_rev < page.compact_revision {
            self.remove_watcher(watch_id);
            return self
                .send_out(StreamMsg::Canceled {
                    watch_id,
                    revision: page.revision,
                    compact_revision: page.compact_revision,
                })
                .await;
        }
        if page.revision < start_rev {
            record_watch_session_killed("sync_error");
            return Err(SessionError::Core(Error::Internal(
                "watch sync page made no progress".into(),
            )));
        }
        let events: Vec<Event> = page
            .events
            .into_iter()
            .filter(|event| entry.filter.matches(event, start_rev))
            .map(|event| entry.filter.project_owned(event))
            .collect();
        let sent_events = !events.is_empty();
        if sent_events {
            let count = events.len();
            if !self
                .send_out(StreamMsg::Event {
                    watch_id,
                    revision: page.revision,
                    events,
                })
                .await?
            {
                return Ok(false);
            }
            record_watch_events_sent(count);
        }
        let Some(entry) = self.state.watchers.get_mut(&watch_id) else {
            return Ok(true);
        };
        if !entry.is_syncing() || entry.next_rev() != start_rev {
            return Ok(true);
        }
        if sent_events {
            entry.notified_in_window = true;
        }
        entry.change_cursor = next_cursor;
        entry.cur_rev = entry.cur_rev.max(page.revision);
        let next_rev = entry.next_rev();
        if next_rev > self.state.local_head {
            self.state.set_mode(watch_id, WatcherMode::Synced);
            return Ok(true);
        }
        if next_rev >= self.state.watcher.ring().start_rev() {
            let spec = CatchUpSpec {
                watch_id,
                min_rev: entry.min_rev,
                next_rev,
                handoff_head: self.state.local_head,
                filter: entry.filter.clone(),
                progress_notify: entry.progress_notify,
                cancel_rev: self.state.local_head,
                existing: true,
            };
            let outcome = self.catch_up_or_sync(spec).await?;
            return Ok(!matches!(outcome, CatchUpOutcome::Closed));
        }
        self.sync_pool.enqueue(watch_id);
        Ok(true)
    }

    async fn handle_page(&mut self, page: &ChangePage) -> Result<bool, SessionError<E>> {
        let mut compacted = Vec::new();
        let mut targets = Vec::new();

        for (&watch_id, entry) in &self.state.watchers {
            if !entry.is_synced() {
                continue;
            }
            let next_rev = entry.next_rev();
            if page.compacted && next_rev < page.compact_revision {
                compacted.push(watch_id);
            } else {
                targets.push((watch_id, next_rev));
            }
        }

        for watch_id in compacted {
            self.remove_watcher(watch_id);
            if !self
                .send_out(StreamMsg::Canceled {
                    watch_id,
                    revision: page.revision,
                    compact_revision: page.compact_revision,
                })
                .await?
            {
                return Ok(false);
            }
        }

        for &(watch_id, next_rev) in &targets {
            let Some(entry) = self.state.watchers.get(&watch_id) else {
                continue;
            };
            if !entry.is_synced() {
                continue;
            }
            let matched: Vec<_> = page
                .events
                .iter()
                .filter(|event| entry.filter.matches(event, next_rev))
                .map(|event| entry.filter.project(event))
                .collect();
            if !matched.is_empty() {
                let count = matched.len();
                if !self
                    .send_out(StreamMsg::Event {
                        watch_id,
                        revision: page.revision,
                        events: matched,
                    })
                    .await?
                {
                    return Ok(false);
                }
                if let Some(entry) = self.state.watchers.get_mut(&watch_id) {
                    entry.notified_in_window = true;
                }
                record_watch_events_sent(count);
            }
        }

        for (watch_id, _) in targets {
            if let Some(entry) = self.state.watchers.get_mut(&watch_id)
                && entry.is_synced()
            {
                entry.cur_rev = entry.cur_rev.max(page.revision);
            }
        }
        self.state.local_head = self.state.local_head.max(page.revision);
        Ok(true)
    }

    async fn handle_evicted(
        &mut self,
        new_seq: u64,
        new_head: i64,
        ring_start_rev: i64,
    ) -> Result<bool, SessionError<E>> {
        self.cursor_seq = new_seq;
        self.state.local_head = self.state.local_head.max(new_head);
        let handoff_head = self.state.local_head;

        let mut from_ring = Vec::new();
        let mut to_sync = Vec::new();
        let mut lagged_resync_count = 0usize;
        for (&watch_id, entry) in &mut self.state.watchers {
            if !entry.is_synced() {
                continue;
            }
            let next_rev = entry.next_rev();
            if next_rev > handoff_head {
                entry.cur_rev = entry.cur_rev.max(handoff_head);
            } else if next_rev >= ring_start_rev {
                from_ring.push((
                    watch_id,
                    entry.min_rev,
                    next_rev,
                    entry.filter.clone(),
                    entry.progress_notify,
                ));
            } else {
                entry.cur_rev = next_rev.saturating_sub(1);
                to_sync.push(watch_id);
                lagged_resync_count += 1;
            }
        }

        for watch_id in to_sync {
            self.state.set_mode(watch_id, WatcherMode::Syncing);
            self.sync_pool.enqueue(watch_id);
        }

        for (watch_id, min_rev, next_rev, filter, progress_notify) in from_ring {
            match self
                .catch_up_or_sync(CatchUpSpec {
                    watch_id,
                    min_rev,
                    next_rev,
                    handoff_head,
                    filter,
                    progress_notify,
                    cancel_rev: handoff_head,
                    existing: true,
                })
                .await?
            {
                CatchUpOutcome::Synced | CatchUpOutcome::Replaying | CatchUpOutcome::Canceled => {}
                CatchUpOutcome::Syncing => lagged_resync_count += 1,
                CatchUpOutcome::Closed => {
                    record_watch_lagged_resync(lagged_resync_count);
                    return Ok(false);
                }
            }
        }
        record_watch_lagged_resync(lagged_resync_count);
        Ok(true)
    }
}

fn poll_background_cx<E>(
    cx: &mut std::task::Context<'_>,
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

async fn step_background<E>(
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
#[path = "../../tests/unit/watch_stream.rs"]
mod tests;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{Notify, broadcast, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant as TokioInstant;

use super::progress::ProgressTracker;
use super::{StreamMsg, Watcher};
use crate::Error;
use crate::command::{ChangePage, Event, WatchCreate, WatchFilter};
use crate::metrics::{
    record_watch_events_sent, record_watch_lagged_resync, record_watch_recent_lookup,
    record_watch_session_killed,
};
use crate::util::wait_stop;

const SYNC_CONCURRENCY: usize = 8;
const MAX_WATCHERS_PER_SESSION: usize = 1024;
const SEND_OUT_STALL_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub(crate) enum SessionError<E> {
    Core(Error),
    Inbound(E),
}

pub(super) enum WatcherMode {
    Synced,
    Syncing,
}

pub(super) struct WatcherEntry {
    pub(super) min_rev: i64,
    pub(super) cur_rev: i64,
    pub(super) filter: WatchFilter,
    pub(super) progress_notify: bool,
    pub(super) mode: WatcherMode,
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
}

impl StreamState {
    fn new(watcher: Arc<Watcher>, local_head: i64) -> Self {
        watcher.enter_session();
        Self {
            watcher,
            watchers: HashMap::new(),
            next_watch_id: 0,
            local_head,
        }
    }

    fn insert(&mut self, watch_id: i64, entry: WatcherEntry) {
        let (syncing, synced) = if entry.is_syncing() { (1, 0) } else { (0, 1) };
        self.watcher
            .adjust_watchers(syncing, synced, isize::from(entry.progress_notify));
        if let Some(prev) = self.watchers.insert(watch_id, entry) {
            account_removed(&self.watcher, prev);
        }
    }

    fn set_mode(&mut self, watch_id: i64, mode: WatcherMode) {
        let Some(entry) = self.watchers.get_mut(&watch_id) else {
            return;
        };
        let prev = std::mem::replace(&mut entry.mode, mode);
        match (prev, &entry.mode) {
            (WatcherMode::Syncing, WatcherMode::Synced) => {
                self.watcher.adjust_watchers(-1, 1, 0);
            }
            (WatcherMode::Synced, WatcherMode::Syncing) => {
                self.watcher.adjust_watchers(1, -1, 0);
            }
            (WatcherMode::Synced, WatcherMode::Synced)
            | (WatcherMode::Syncing, WatcherMode::Syncing) => {}
        }
    }

    fn remove(&mut self, watch_id: i64) -> bool {
        if let Some(entry) = self.watchers.remove(&watch_id) {
            account_removed(&self.watcher, entry);
            true
        } else {
            false
        }
    }

    fn has_progress_notify(&self) -> bool {
        self.watchers.values().any(|entry| entry.progress_notify)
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
    match entry.mode {
        WatcherMode::Syncing => watcher.adjust_watchers(-1, 0, progress_notify),
        WatcherMode::Synced => watcher.adjust_watchers(0, -1, progress_notify),
    }
}

enum SyncSlotState {
    Pending(BoxFuture<'static, Result<ChangePage, Error>>),
    Ready(ChangePage),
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
                    state: SyncSlotState::Ready(_),
                    ..
                })
            )
        })
    }

    fn take_ready(&mut self) -> Option<(i64, i64, ChangePage)> {
        for slot in &mut self.slots {
            if matches!(
                slot,
                Some(SyncSlot {
                    state: SyncSlotState::Ready(_),
                    ..
                })
            ) {
                let entry = slot.take().expect("ready sync slot missing");
                let SyncSlotState::Ready(page) = entry.state else {
                    unreachable!("checked ready state");
                };
                return Some((entry.watch_id, entry.start_rev, page));
            }
        }
        None
    }

    async fn poll_pending(&mut self) -> Option<Error> {
        std::future::poll_fn(|cx| {
            let start = self.poll_cursor;
            for offset in 0..SYNC_CONCURRENCY {
                let idx = (start + offset) % SYNC_CONCURRENCY;
                let Some(entry) = &mut self.slots[idx] else {
                    continue;
                };
                let SyncSlotState::Pending(fut) = &mut entry.state else {
                    continue;
                };
                if let Poll::Ready(res) = fut.as_mut().poll(cx) {
                    self.poll_cursor = (idx + 1) % SYNC_CONCURRENCY;
                    match res {
                        Ok(page) => {
                            entry.state = SyncSlotState::Ready(page);
                            return Poll::Ready(None);
                        }
                        Err(err) => {
                            self.slots[idx] = None;
                            return Poll::Ready(Some(err));
                        }
                    }
                }
            }
            Poll::Pending
        })
        .await
    }

    fn pump(&mut self, state: &mut StreamState) {
        while let Some(free) = self.slots.iter_mut().find(|slot| slot.is_none()) {
            let Some(watch_id) = self.wait_queue.pop_front() else {
                break;
            };
            self.wait_set.remove(&watch_id);
            let Some(entry) = state.watchers.get(&watch_id) else {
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
            let target = state.watcher.head().max(state.local_head);
            let watcher = Arc::clone(&state.watcher);
            let keys = entry.filter.keys.clone();
            let need_prev_kv = entry.filter.prev_kv;
            let limit = watcher.sync_page_limit();
            let fut = Box::pin(async move {
                watcher
                    .mvcc
                    .sync_change_page(start_rev, target, &keys, need_prev_kv, limit)
                    .await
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
    sync_pool: SyncPool,
    out_tx: OutQueueSender,
    page_rx: broadcast::Receiver<Arc<ChangePage>>,
    stop: watch::Receiver<bool>,
}

impl<S, E> WatchSession<S, E>
where
    S: Stream<Item = Result<StreamCmd, E>> + Unpin,
    E: Send + 'static,
{
    fn new(watcher: Arc<Watcher>, inbound: S, out_tx: OutQueueSender) -> Self {
        let stop = watcher.subscribe_stop();
        let (page_rx, local_head) = watcher.subscribe();
        let progress =
            ProgressTracker::new(Duration::from_millis(watcher.config.progress_interval_ms));
        let state = StreamState::new(watcher, local_head);
        Self {
            state,
            progress,
            inbound,
            inbound_eof: false,
            pending_cmd: None,
            ready_cmd: None,
            sync_pool: SyncPool::new(),
            out_tx,
            page_rx,
            stop,
        }
    }

    async fn run(&mut self) -> Result<(), SessionError<E>> {
        if *self.stop.borrow() {
            return Ok(());
        }
        loop {
            if *self.stop.borrow() {
                return Ok(());
            }
            if let Some(cmd) = self.ready_cmd.take() {
                if !self.handle_ready_cmd(cmd).await? {
                    return Ok(());
                }
                continue;
            }
            if let Some((watch_id, start_rev, page)) = self.sync_pool.take_ready() {
                if !self.handle_sync_page(watch_id, start_rev, page).await? {
                    return Ok(());
                }
                continue;
            }
            self.sync_pool.pump(&mut self.state);
            if !self.flush_progress().await? {
                return Ok(());
            }
            if self.ready_cmd.is_some() || self.sync_pool.has_ready() {
                continue;
            }
            if self.inbound_eof
                && self.pending_cmd.is_none()
                && self.ready_cmd.is_none()
                && self.state.watchers.is_empty()
                && !self.progress.has_pending_manual()
            {
                return Ok(());
            }

            let next_periodic = self
                .progress
                .next_periodic_deadline(self.state.has_progress_notify());
            tokio::select! {
                _ = wait_stop(&mut self.stop) => return Ok(()),
                _ = self.out_tx.0.closed() => return Ok(()),
                res = self.inbound.next(),
                    if !self.inbound_eof && self.pending_cmd.is_none() && self.ready_cmd.is_none() => {
                    match res {
                        Some(Ok(cmd)) => self.start_cmd(cmd)?,
                        Some(Err(err)) => return Err(SessionError::Inbound(err)),
                        None => self.inbound_eof = true,
                    }
                }
                res = poll_pending_cmd(&mut self.pending_cmd),
                    if self.pending_cmd.is_some() && self.ready_cmd.is_none() => {
                    self.pending_cmd = None;
                    match res {
                        Ok(cmd) => self.ready_cmd = Some(cmd),
                        Err(err) => {
                            if matches!(err, SessionError::Core(_)) {
                                record_watch_session_killed("snapshot_error");
                            }
                            return Err(err);
                        }
                    }
                }
                slot_err = self.sync_pool.poll_pending(), if self.sync_pool.has_pending() => {
                    if let Some(err) = slot_err {
                        record_watch_session_killed("sync_error");
                        return Err(SessionError::Core(err));
                    }
                }
                page = self.page_rx.recv() => {
                    match page {
                        Ok(page) => {
                            if !self.handle_page(&page).await? {
                                return Ok(());
                            }
                        }
                        Err(RecvError::Lagged(_)) => {
                            if !self.handle_lagged().await? {
                                return Ok(());
                            }
                        }
                        Err(RecvError::Closed) => return Ok(()),
                    }
                }
                _ = async {
                    if let Some(deadline) = next_periodic {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {}
            }
        }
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
        self.sync_pool.remove(watch_id);
        self.state.remove(watch_id)
    }

    async fn send_out(&mut self, mut msg: StreamMsg) -> Result<bool, SessionError<E>> {
        let stall = tokio::time::sleep(SEND_OUT_STALL_TIMEOUT);
        tokio::pin!(stall);
        loop {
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
                _ = wait_stop(&mut self.stop) => return Ok(false),
                _ = &mut space => {}
                _ = &mut stall => {
                    record_watch_session_killed("slow_consumer");
                    return Err(SessionError::Core(Error::Timeout));
                }
                res = poll_pending_cmd(&mut self.pending_cmd),
                    if self.pending_cmd.is_some() && self.ready_cmd.is_none() => {
                    self.pending_cmd = None;
                    match res {
                        Ok(cmd) => self.ready_cmd = Some(cmd),
                        Err(err) => {
                            if matches!(err, SessionError::Core(_)) {
                                record_watch_session_killed("snapshot_error");
                            }
                            return Err(err);
                        }
                    }
                }
                slot_err = self.sync_pool.poll_pending(), if self.sync_pool.has_pending() => {
                    if let Some(err) = slot_err {
                        record_watch_session_killed("sync_error");
                        return Err(SessionError::Core(err));
                    }
                }
            }
        }
    }

    async fn flush_progress(&mut self) -> Result<bool, SessionError<E>> {
        let msgs = self.progress.collect_ready(
            self.state.local_head,
            TokioInstant::now(),
            &self.state.watchers,
        );
        for msg in msgs {
            if !self.send_out(msg).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn apply_catch_up_state(&mut self, spec: CatchUpSpec, cur_rev: i64, mode: WatcherMode) {
        if spec.existing {
            if let Some(entry) = self.state.watchers.get_mut(&spec.watch_id) {
                entry.cur_rev = match mode {
                    WatcherMode::Synced => entry.cur_rev.max(cur_rev),
                    WatcherMode::Syncing => cur_rev,
                };
            }
            self.state.set_mode(spec.watch_id, mode);
        } else {
            self.state.insert(
                spec.watch_id,
                WatcherEntry {
                    min_rev: spec.min_rev,
                    cur_rev,
                    filter: spec.filter,
                    progress_notify: spec.progress_notify,
                    mode,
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
            self.apply_catch_up_state(spec, cur_rev, WatcherMode::Synced);
            return Ok(CatchUpOutcome::Synced);
        }
        let cached_compact = self.state.watcher.mvcc.cached_compact_revision();
        match self
            .state
            .watcher
            .replay_recent(spec.next_rev, spec.handoff_head, cached_compact)
        {
            Some(Err(compact_revision)) => {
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
            Some(Ok(pages)) => {
                record_watch_recent_lookup(true);
                for page in pages {
                    let events: Vec<_> = page
                        .events
                        .iter()
                        .filter(|event| spec.filter.matches(event, spec.next_rev))
                        .map(|event| spec.filter.project(event))
                        .collect();
                    if !events.is_empty() {
                        let count = events.len();
                        if !self
                            .send_out(StreamMsg::Event {
                                watch_id: spec.watch_id,
                                revision: page.revision,
                                events,
                            })
                            .await?
                        {
                            return Ok(CatchUpOutcome::Closed);
                        }
                        record_watch_events_sent(count);
                    }
                }
                let cur_rev = spec.handoff_head;
                self.apply_catch_up_state(spec, cur_rev, WatcherMode::Synced);
                Ok(CatchUpOutcome::Synced)
            }
            None => {
                record_watch_recent_lookup(false);
                let watch_id = spec.watch_id;
                let cur_rev = spec.next_rev.saturating_sub(1);
                self.apply_catch_up_state(spec, cur_rev, WatcherMode::Syncing);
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
        if !events.is_empty() {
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
        entry.cur_rev = entry.cur_rev.max(page.revision);
        if entry.next_rev() > self.state.local_head {
            self.state.set_mode(watch_id, WatcherMode::Synced);
        } else {
            self.sync_pool.enqueue(watch_id);
        }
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

    async fn handle_lagged(&mut self) -> Result<bool, SessionError<E>> {
        let (new_rx, new_head) = self.state.watcher.subscribe();
        self.page_rx = new_rx;
        self.state.local_head = self.state.local_head.max(new_head);
        let handoff_head = self.state.local_head;

        let mut pending = Vec::new();
        for (&watch_id, entry) in &mut self.state.watchers {
            if !entry.is_synced() {
                continue;
            }
            let next_rev = entry.next_rev();
            if next_rev > handoff_head {
                entry.cur_rev = entry.cur_rev.max(handoff_head);
            } else {
                pending.push((
                    watch_id,
                    entry.min_rev,
                    next_rev,
                    entry.filter.clone(),
                    entry.progress_notify,
                ));
            }
        }

        let mut lagged_resync_count = 0usize;
        for (watch_id, min_rev, next_rev, filter, progress_notify) in pending {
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
                CatchUpOutcome::Synced | CatchUpOutcome::Canceled => {}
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

async fn poll_pending_cmd<E>(
    slot: &mut Option<BoxFuture<'static, Result<ReadyCmd, SessionError<E>>>>,
) -> Result<ReadyCmd, SessionError<E>> {
    match slot.as_mut() {
        Some(fut) => fut.await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/watch_stream.rs"]
mod tests;

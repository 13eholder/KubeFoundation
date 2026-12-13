use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use tokio::sync::watch;

use super::output::{OutQueue, OutQueueSender, TryPush, WatchStreamReceiver};
use super::progress::ProgressTracker;
use super::ring::{ReplayStart, ReplayStep, RingPoll};
use super::state::{StreamState, WatcherEntry, WatcherMode};
use super::sync::{ReadyCmd, ReplayQueue, SyncPool, poll_background_cx, step_background};
use super::{SessionError, StreamCmd, StreamMsg, Watcher};
use crate::Error;
use crate::command::{ChangePage, Event, WatchCreate, WatchFilter};
use crate::metrics::{
    record_watch_events_sent, record_watch_lagged_resync, record_watch_recent_lookup,
    record_watch_session_killed,
};
use crate::mvcc::ChangeCursor;
use crate::util::wait_flag;

const RING_TURN_BUDGET: usize = 16;
const MAX_WATCHERS_PER_SESSION: usize = 1024;
const SEND_OUT_STALL_TIMEOUT: Duration = Duration::from_secs(30);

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
            OutQueueSender::new(Arc::clone(&queue)),
        );
        let task = tokio::spawn(async move {
            let res = session.run().await;
            if res.is_err() {
                session.out_tx.close_and_clear();
            }
            res
        });
        WatchStreamReceiver::new(queue, task)
    }
}

enum CatchUpOutcome {
    Synced,
    Replaying,
    Syncing,
    Canceled,
    Closed,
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
                || (self.state.progress_notify_count() > 0 && self.has_ready_periodic())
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
                _ = self.out_tx.closed() => return Ok(()),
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
                changed = self.periodic_rx.changed(), if self.state.progress_notify_count() > 0 => {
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
                let Some((seq, cancel_rev)) = entry.replay_state() else {
                    continue;
                };
                (seq, cancel_rev, entry.next_rev())
            };
            let handoff_head = self.state.local_head;
            if next_rev > handoff_head {
                self.state.sync_to_head(watch_id, handoff_head);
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
                    self.state.sync_to_head(watch_id, handoff_head);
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
                    if self.state.finish_replay_page(
                        watch_id,
                        page.revision,
                        handoff_head,
                        sent,
                        seq + 1,
                        cancel_rev,
                    ) {
                        self.replay_queue.enqueue(watch_id);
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
                let space = self.out_tx.space_notified();
                tokio::pin!(space);
                space.as_mut().enable();
                match self.out_tx.try_push(msg) {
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
            if self.state.progress_notify_count() > 0 {
                let mut periodic = Vec::new();
                for (&watch_id, entry) in &mut self.state.watchers {
                    if !entry.progress_notify() || tick_seq < entry.min_periodic_seq {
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

    fn register_watcher(
        &mut self,
        watch_id: i64,
        min_rev: i64,
        handoff_head: i64,
        filter: WatchFilter,
        progress_notify: bool,
    ) {
        let (cur_periodic_seq, _) = *self.periodic_rx.borrow_and_update();
        if self.state.progress_notify_count() == 0 && progress_notify {
            self.completed_periodic_seq = self.completed_periodic_seq.max(cur_periodic_seq);
        }
        self.state.insert(
            watch_id,
            WatcherEntry::new(
                min_rev,
                min_rev.saturating_sub(1).min(handoff_head),
                filter,
                progress_notify,
                cur_periodic_seq.saturating_add(1),
                WatcherMode::Syncing,
            ),
        );
    }

    async fn catch_up_watcher(
        &mut self,
        watch_id: i64,
        handoff_head: i64,
        cancel_rev: i64,
    ) -> Result<CatchUpOutcome, SessionError<E>> {
        let Some(next_rev) = self
            .state
            .watchers
            .get(&watch_id)
            .map(WatcherEntry::next_rev)
        else {
            return Ok(CatchUpOutcome::Synced);
        };
        if next_rev > handoff_head {
            self.state.sync_to_head(watch_id, handoff_head);
            return Ok(CatchUpOutcome::Synced);
        }
        let cached_compact = self.state.watcher.mvcc.cached_compact_revision();
        match self
            .state
            .watcher
            .ring()
            .locate_replay(next_rev, handoff_head, cached_compact)
        {
            ReplayStart::Compacted(compact_revision) => {
                self.remove_watcher(watch_id);
                if !self
                    .send_out(StreamMsg::Canceled {
                        watch_id,
                        revision: cancel_rev.max(handoff_head),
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
                self.state.sync_to_head(watch_id, handoff_head);
                Ok(CatchUpOutcome::Synced)
            }
            ReplayStart::FromSeq(seq) => {
                record_watch_recent_lookup(true);
                self.state.set_mode_at(
                    watch_id,
                    next_rev.saturating_sub(1),
                    WatcherMode::Replaying { seq, cancel_rev },
                );
                self.replay_queue.enqueue(watch_id);
                Ok(CatchUpOutcome::Replaying)
            }
            ReplayStart::Miss => {
                record_watch_recent_lookup(false);
                self.state
                    .set_mode_at(watch_id, next_rev.saturating_sub(1), WatcherMode::Syncing);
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
        let watch_id = self.state.alloc_watch_id();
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
        let handoff_head = self.state.local_head;
        self.register_watcher(
            watch_id,
            min_rev,
            handoff_head,
            request.filter,
            request.progress_notify,
        );
        let outcome = self
            .catch_up_watcher(watch_id, handoff_head, current)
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
            let handoff_head = self.state.local_head;
            let outcome = self
                .catch_up_watcher(watch_id, handoff_head, handoff_head)
                .await?;
            return Ok(!matches!(outcome, CatchUpOutcome::Closed));
        }
        self.sync_pool.enqueue(watch_id);
        Ok(true)
    }

    async fn handle_page(&mut self, page: &ChangePage) -> Result<bool, SessionError<E>> {
        if page.events.is_empty() && !page.compacted {
            for entry in self.state.watchers.values_mut() {
                if entry.is_synced() {
                    entry.cur_rev = entry.cur_rev.max(page.revision);
                }
            }
            self.state.local_head = self.state.local_head.max(page.revision);
            return Ok(true);
        }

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
                from_ring.push(watch_id);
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

        for watch_id in from_ring {
            match self
                .catch_up_watcher(watch_id, handoff_head, handoff_head)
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

#[cfg(test)]
#[path = "../../tests/unit/watch_stream.rs"]
mod tests;

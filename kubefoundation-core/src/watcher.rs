use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::AbortHandle;
use tonic::Status;

use crate::Error;
use crate::command::{Event, KeyValue, WatchCreateRequest};
use crate::config::WatchConfig;
use crate::metrics::{
    record_watch_events_sent, record_watch_session_killed, record_watch_snapshot,
};
use crate::store::{Store, WatchPage, matches_key};

pub(crate) enum StreamMsg {
    Created {
        id: i64,
        revision: i64,
    },
    Event {
        id: i64,
        revision: i64,
        events: Vec<Event>,
    },
    Progress {
        id: i64,
        revision: i64,
    },
    Canceled {
        id: i64,
        revision: i64,
        compact_revision: i64,
    },
}

fn event_bytes(event: &Event) -> usize {
    let size = |kv: &KeyValue| kv.key.len() + kv.value.len() + 64;
    event.kv.as_ref().map_or(0, size) + event.prev_kv.as_ref().map_or(0, size) + 32
}

struct Entry {
    revision: i64,
    size: usize,
    event: Arc<Event>,
}
/// 固定字节容量的服务端事件缓存
/// frontier(起始entry index)会不断推进
struct WatchCache {
    entries: VecDeque<Entry>,
    /// 当前最后一个entry对应的seq
    seq: u64,
    /// 缓存的有效起始revision
    head: i64,
    bytes: usize,
    budget: usize,
    /// syncing watcher的可见性水位,低于compacted的watch entry被丢弃
    compacted: i64,
    skipped: i64,
}

impl WatchCache {
    fn frontier(&self) -> u64 {
        self.seq - self.entries.len() as u64
    }
}

struct Syncing {
    task: AbortHandle,
    start: i64,
    delivered: i64,
    progress_notify: bool,
}

struct Synced {
    start: i64,
    replayed: i64,
    delivered: i64,
    cursor: u64,
    key: Bytes,
    range_end: Bytes,
    prev_kv: bool,
    progress_notify: bool,
}

enum Handle {
    Syncing(Syncing),
    Synced(Synced),
}

impl Handle {
    fn delivered(&self) -> i64 {
        match self {
            Handle::Syncing(syncing) => syncing.delivered,
            Handle::Synced(synced) => synced.delivered,
        }
    }

    fn start(&self) -> i64 {
        match self {
            Handle::Syncing(syncing) => syncing.start,
            Handle::Synced(synced) => synced.start,
        }
    }

    fn progress_notify(&self) -> bool {
        match self {
            Handle::Syncing(syncing) => syncing.progress_notify,
            Handle::Synced(synced) => synced.progress_notify,
        }
    }
}

struct SessionEntry {
    tx: mpsc::Sender<StreamMsg>,
    /// watch_id -> watcher meta info
    handles: HashMap<i64, Handle>,
    pending_progress: Option<i64>,
    next_watch_id: i64,
    forwarder: Option<AbortHandle>,
    killed: Arc<Mutex<Option<Status>>>,
}

struct Inner {
    cache: WatchCache,
    sessions: HashMap<u64, SessionEntry>,
    next_session: u64,
}

pub(crate) struct Watcher {
    pub(crate) store: Arc<Store>,
    pub(crate) stop: watch::Receiver<bool>,
    config: WatchConfig,
    inner: Mutex<Inner>,
    changed: Notify,
}

impl Watcher {
    pub(crate) async fn new(
        store: Arc<Store>,
        stop: watch::Receiver<bool>,
        config: WatchConfig,
    ) -> Result<Self, Error> {
        let (head, _) = store.watch_head().await?;
        Ok(Self {
            store,
            stop,
            config,
            inner: Mutex::new(Inner {
                cache: WatchCache {
                    entries: VecDeque::new(),
                    seq: 0,
                    head,
                    bytes: 0,
                    budget: config.cache_bytes,
                    compacted: 0,
                    skipped: 0,
                },
                sessions: HashMap::new(),
                next_session: 0,
            }),
            changed: Notify::new(),
        })
    }

    pub(crate) fn event_queue(&self) -> usize {
        self.config.event_queue
    }

    pub(crate) fn output_queue(&self) -> usize {
        self.config.output_queue
    }

    pub(crate) fn cluster_id(&self) -> u64 {
        self.store.cluster_id()
    }

    pub(crate) fn member_id(&self) -> u64 {
        self.store.member_id()
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.store.epoch()
    }

    pub(crate) async fn run(&self) -> Result<(), Error> {
        let mut stop = self.stop.clone();
        if *stop.borrow() {
            return Ok(());
        }
        tokio::select! {
            biased;
            _ = stop.changed() => Ok(()),
            result = self.tail() => result,
        }
    }

    async fn tail(&self) -> Result<(), Error> {
        let mut next = self.inner.lock().expect("watcher lock poisoned").cache.head + 1;
        let mut ticks = tokio::time::interval(Duration::from_millis(self.config.poll_interval_ms));
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = ticks.tick() => {},
                _ = self.store.changes.notified() => {},
            }
            let (target, _) = self.store.watch_head().await?;
            while next <= target {
                let page = self.store.watch_page(next, target, None).await?;
                next = page.revision + 1;
                self.publish(page);
            }
            self.record_snapshot();
        }
    }

    fn record_snapshot(&self) {
        let (sessions, syncing, synced, cache_bytes, cache_entries, head, compacted) = {
            let inner = self.inner.lock().expect("watcher lock poisoned");
            let mut syncing = 0;
            let mut synced = 0;
            for entry in inner.sessions.values() {
                for handle in entry.handles.values() {
                    match handle {
                        Handle::Syncing(_) => syncing += 1,
                        Handle::Synced(_) => synced += 1,
                    }
                }
            }
            (
                inner.sessions.len(),
                syncing,
                synced,
                inner.cache.bytes,
                inner.cache.entries.len(),
                inner.cache.head,
                inner.cache.compacted,
            )
        };
        record_watch_snapshot(
            sessions,
            syncing,
            synced,
            cache_bytes,
            cache_entries,
            head,
            compacted,
        );
    }

    fn publish(&self, page: WatchPage) {
        let mut inner = self.inner.lock().expect("watcher lock poisoned");
        let cache = &mut inner.cache;
        let revision = page.revision;
        if cache.head + 1 < page.compact_revision {
            cache.skipped = cache.skipped.max(page.compact_revision);
            cache.compacted = cache.compacted.max(page.compact_revision);
            while let Some(front) = cache.entries.front() {
                if front.revision >= page.compact_revision {
                    break;
                }
                if let Some(entry) = cache.entries.pop_front() {
                    cache.bytes -= entry.size;
                }
            }
        }
        for event in page.events {
            let size = event_bytes(&event);
            cache.bytes += size;
            cache.seq += 1;
            cache.entries.push_back(Entry {
                revision,
                size,
                event: Arc::new(event),
            });
        }

        if cache.bytes > cache.budget {
            let low_water = cache.budget - cache.budget / 8;
            while cache.bytes > low_water {
                if let Some(entry) = cache.entries.pop_front() {
                    cache.bytes -= entry.size;
                    cache.compacted = entry.revision;
                }
            }
        }
        cache.head = revision;
        drop(inner);
        self.changed.notify_waiters();
    }

    pub(crate) fn session(self: &Arc<Self>, capacity: usize) -> Session {
        let (tx, rx) = mpsc::channel(capacity);
        let killed = Arc::new(Mutex::new(None));
        let id = {
            let mut inner = self.inner.lock().expect("watcher lock poisoned");
            let id = inner.next_session;
            inner.next_session += 1;
            inner.sessions.insert(
                id,
                SessionEntry {
                    tx: tx.clone(),
                    handles: HashMap::new(),
                    pending_progress: None,
                    next_watch_id: 0,
                    forwarder: None,
                    killed: Arc::clone(&killed),
                },
            );
            id
        };
        let task = tokio::spawn(forward(Arc::clone(self), id, tx));
        let mut inner = self.inner.lock().expect("watcher lock poisoned");
        if let Some(entry) = inner.sessions.get_mut(&id) {
            entry.forwarder = Some(task.abort_handle());
        } else {
            task.abort();
        }
        drop(inner);

        Session {
            watcher: Arc::clone(self),
            id,
            rx,
            killed,
        }
    }
}

fn remove_session(inner: &mut Inner, id: u64) {
    if let Some(entry) = inner.sessions.remove(&id) {
        if let Some(forwarder) = entry.forwarder {
            forwarder.abort();
        }
        for (_, handle) in entry.handles {
            if let Handle::Syncing(syncing) = handle {
                syncing.task.abort();
            }
        }
    }
}

fn kill_session(inner: &mut Inner, id: u64, status: Status, reason: &'static str) {
    if let Some(entry) = inner.sessions.remove(&id) {
        if let Some(forwarder) = entry.forwarder {
            forwarder.abort();
        }
        for (_, handle) in entry.handles {
            if let Handle::Syncing(syncing) = handle {
                syncing.task.abort();
            }
        }
        *entry.killed.lock().expect("watcher lock poisoned") = Some(status);
        record_watch_session_killed(reason);
    }
}

fn maybe_progress(entry: &mut SessionEntry) -> Option<StreamMsg> {
    let target = entry.pending_progress?;
    if entry.handles.values().all(|h| h.delivered() >= target) {
        entry.pending_progress = None;
        Some(StreamMsg::Progress {
            id: -1,
            revision: target,
        })
    } else {
        None
    }
}

enum Out {
    Msg(StreamMsg),
    Events {
        id: i64,
        revision: i64,
        matched: Vec<(Arc<Event>, bool)>,
    },
}

async fn forward(watcher: Arc<Watcher>, sid: u64, tx: mpsc::Sender<StreamMsg>) {
    let mut ticks = tokio::time::interval(Duration::from_millis(watcher.config.poll_interval_ms));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let progress_interval = Duration::from_millis(watcher.config.progress_interval_ms);
    let mut last_sweep = Instant::now();

    loop {
        let changed = watcher.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let mut out: Vec<Out> = {
            let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
            let Inner {
                cache, sessions, ..
            } = &mut *inner;
            let Some(entry) = sessions.get_mut(&sid) else {
                return;
            };

            let frontier = cache.frontier();
            let mut out = Vec::new();
            let mut doomed = Vec::new();
            for (&id, handle) in &mut entry.handles {
                let Handle::Synced(synced) = handle else {
                    continue;
                };
                if synced.cursor < frontier
                    || (synced.start < cache.skipped && synced.delivered + 1 < cache.skipped)
                {
                    out.push(Out::Msg(StreamMsg::Canceled {
                        id,
                        revision: cache.head,
                        compact_revision: cache.compacted,
                    }));
                    doomed.push(id);
                    continue;
                }
                let mut matched = Vec::new();
                while synced.cursor < cache.seq {
                    let entry_ref = &cache.entries[(synced.cursor - frontier) as usize];
                    synced.cursor += 1;
                    let kv = entry_ref
                        .event
                        .kv
                        .as_ref()
                        .expect("stored event contains KV");
                    if kv.mod_revision > synced.replayed
                        && matches_key(&kv.key, &synced.key, &synced.range_end)
                    {
                        matched.push((Arc::clone(&entry_ref.event), !synced.prev_kv));
                    }
                }
                synced.delivered = cache.head;
                if !matched.is_empty() {
                    out.push(Out::Events {
                        id,
                        revision: synced.delivered,
                        matched,
                    });
                }
            }
            for id in doomed {
                entry.handles.remove(&id);
            }
            if let Some(msg) = maybe_progress(entry) {
                out.push(Out::Msg(msg));
            }
            if last_sweep.elapsed() >= progress_interval {
                last_sweep = Instant::now();
                for (&id, handle) in &entry.handles {
                    if handle.progress_notify()
                        && handle.delivered() >= cache.head
                        && handle.delivered() + 1 >= handle.start()
                    {
                        out.push(Out::Msg(StreamMsg::Progress {
                            id,
                            revision: handle.delivered(),
                        }));
                    }
                }
            }
            out
        };
        for msg in out.drain(..) {
            let (sent_events, msg) = match msg {
                Out::Msg(msg) => (0, msg),
                Out::Events {
                    id,
                    revision,
                    matched,
                } => (
                    matched.len(),
                    StreamMsg::Event {
                        id,
                        revision,
                        events: matched
                            .into_iter()
                            .map(|(event, strip)| {
                                let mut event = (*event).clone();
                                if strip {
                                    event.prev_kv = None;
                                }
                                event
                            })
                            .collect(),
                    },
                ),
            };
            if tx.send(msg).await.is_err() {
                let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
                remove_session(&mut inner, sid);
                return;
            }
            record_watch_events_sent(sent_events);
        }
        tokio::select! {
            _ = changed => {},
            _ = ticks.tick() => {},
        }
    }
}

async fn sync_task(
    watcher: Arc<Watcher>,
    sid: u64,
    id: i64,
    request: WatchCreateRequest,
    start: i64,
    tx: mpsc::Sender<StreamMsg>,
) {
    let mut next = start;

    loop {
        let target = {
            let inner = watcher.inner.lock().expect("watcher lock poisoned");
            inner.cache.head
        };
        // 状态转换
        if next > target {
            let progress = {
                let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
                let Inner {
                    cache, sessions, ..
                } = &mut *inner;
                if next <= cache.head {
                    drop(inner);
                    continue;
                }
                let Some(entry) = sessions.get_mut(&sid) else {
                    return;
                };
                if let Some(Handle::Syncing(syncing)) = entry.handles.get(&id) {
                    entry.handles.insert(
                        id,
                        Handle::Synced(Synced {
                            start: syncing.start,
                            replayed: next - 1,
                            delivered: next - 1,
                            cursor: cache.seq,
                            key: request.key.clone(),
                            range_end: request.range_end.clone(),
                            prev_kv: request.prev_kv,
                            progress_notify: syncing.progress_notify,
                        }),
                    );
                }
                maybe_progress(entry)
            };
            if let Some(msg) = progress {
                let _ = tx.send(msg).await;
            }
            return;
        }
        // 追赶进度,读取的数据不进缓存
        let page = match watcher
            .store
            .watch_page(next, target, Some((&request.key, &request.range_end)))
            .await
        {
            Ok(page) => page,
            Err(error) => {
                let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
                kill_session(&mut inner, sid, Status::from(error), "sync_error");
                return;
            }
        };

        if next < page.compact_revision {
            let _ = tx
                .send(StreamMsg::Canceled {
                    id,
                    revision: page.revision,
                    compact_revision: page.compact_revision,
                })
                .await;
            let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
            if let Some(entry) = inner.sessions.get_mut(&sid) {
                entry.handles.remove(&id);
            }
            return;
        }

        let events: Vec<Event> = page
            .events
            .iter()
            .filter_map(|event| {
                let kv = event.kv.as_ref().expect("stored event contains KV");
                if kv.mod_revision < next || !matches_key(&kv.key, &request.key, &request.range_end)
                {
                    return None;
                }
                let mut event = event.clone();
                if !request.prev_kv {
                    event.prev_kv = None;
                }
                Some(event)
            })
            .collect();

        let event_count = events.len();
        next = page.revision + 1;
        if !events.is_empty() {
            if tx
                .send(StreamMsg::Event {
                    id,
                    revision: page.revision,
                    events,
                })
                .await
                .is_err()
            {
                return;
            }
            record_watch_events_sent(event_count);
        }

        let progress = {
            let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
            let Some(entry) = inner.sessions.get_mut(&sid) else {
                return;
            };
            if let Some(Handle::Syncing(syncing)) = entry.handles.get_mut(&id) {
                syncing.delivered = next - 1;
            }
            maybe_progress(entry)
        };

        if let Some(msg) = progress
            && tx.send(msg).await.is_err()
        {
            return;
        }
    }
}

pub(crate) struct Session {
    watcher: Arc<Watcher>,
    id: u64,
    rx: mpsc::Receiver<StreamMsg>,
    killed: Arc<Mutex<Option<Status>>>,
}

impl Session {
    pub(crate) async fn create(&self, request: WatchCreateRequest) -> Result<(), Status> {
        let (current, compact) = self
            .watcher
            .store
            .watch_head()
            .await
            .map_err(Status::from)?;
        let start = if request.start_revision == 0 {
            current + 1
        } else {
            request.start_revision
        };
        let (id, tx) = {
            let mut inner = self.watcher.inner.lock().expect("watcher lock poisoned");
            let entry = inner
                .sessions
                .get_mut(&self.id)
                .ok_or_else(|| self.killed_reason())?;
            let id = entry.next_watch_id;
            entry.next_watch_id += 1;
            (id, entry.tx.clone())
        };
        tx.send(StreamMsg::Created {
            id,
            revision: current,
        })
        .await
        .map_err(|_| self.killed_reason())?;

        if start < compact {
            tx.send(StreamMsg::Canceled {
                id,
                revision: current,
                compact_revision: compact,
            })
            .await
            .map_err(|_| self.killed_reason())?;
            return Ok(());
        }
        let mut inner = self.watcher.inner.lock().expect("watcher lock poisoned");
        let Inner {
            cache, sessions, ..
        } = &mut *inner;
        let Some(entry) = sessions.get_mut(&self.id) else {
            return Err(self.killed_reason());
        };
        if start > cache.head {
            entry.handles.insert(
                id,
                Handle::Synced(Synced {
                    start,
                    replayed: start - 1,
                    delivered: cache.head,
                    cursor: cache.seq,
                    key: request.key,
                    range_end: request.range_end,
                    prev_kv: request.prev_kv,
                    progress_notify: request.progress_notify,
                }),
            );
        } else {
            let progress_notify = request.progress_notify;
            let task = tokio::spawn(sync_task(
                Arc::clone(&self.watcher),
                self.id,
                id,
                request,
                start,
                entry.tx.clone(),
            ));
            entry.handles.insert(
                id,
                Handle::Syncing(Syncing {
                    task: task.abort_handle(),
                    start,
                    delivered: start - 1,
                    progress_notify,
                }),
            );
        }
        Ok(())
    }

    pub(crate) async fn cancel(&self, watch_id: i64) -> Result<(), Status> {
        let taken = {
            let mut inner = self.watcher.inner.lock().expect("watcher lock poisoned");
            let Inner {
                cache, sessions, ..
            } = &mut *inner;

            sessions.get_mut(&self.id).map(|entry| {
                if let Some(handle) = entry.handles.remove(&watch_id)
                    && let Handle::Syncing(syncing) = handle
                {
                    syncing.task.abort();
                }
                (entry.tx.clone(), cache.head)
            })
        };

        let Some((tx, revision)) = taken else {
            return Ok(());
        };
        tx.send(StreamMsg::Canceled {
            id: watch_id,
            revision,
            compact_revision: 0,
        })
        .await
        .map_err(|_| self.killed_reason())
    }

    pub(crate) async fn progress(&self) -> Result<(), Status> {
        let (target, _) = self
            .watcher
            .store
            .watch_head()
            .await
            .map_err(Status::from)?;
        self.watcher.store.changes.notify_one();
        let Some((tx, msg)) = ({
            let mut inner = self.watcher.inner.lock().expect("watcher lock poisoned");
            inner.sessions.get_mut(&self.id).and_then(|entry| {
                entry.pending_progress = Some(target);
                maybe_progress(entry).map(|msg| (entry.tx.clone(), msg))
            })
        }) else {
            return Ok(());
        };
        tx.send(msg).await.map_err(|_| self.killed_reason())
    }

    pub(crate) async fn recv(&mut self) -> Result<StreamMsg, Status> {
        match self.rx.recv().await {
            Some(msg) => Ok(msg),
            None => Err(self.killed_reason()),
        }
    }

    pub(crate) fn try_recv(&mut self) -> Option<StreamMsg> {
        self.rx.try_recv().ok()
    }

    fn killed_reason(&self) -> Status {
        self.killed
            .lock()
            .expect("watcher lock poisoned")
            .take()
            .unwrap_or_else(|| Status::internal("watch session closed"))
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let mut inner = self.watcher.inner.lock().expect("watcher lock poisoned");
        remove_session(&mut inner, self.id);
    }
}

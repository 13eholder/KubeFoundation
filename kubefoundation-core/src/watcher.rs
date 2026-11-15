use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{Notify, mpsc, watch};
use tonic::Status;

use crate::store::{WatchPage, matches_key};
use crate::{Error, Event, KeyValue, Store, WatchCreateRequest};

pub(crate) const PROGRESS_INTERVAL: Duration = Duration::from_secs(10);
const POLL_INTERVAL: Duration = Duration::from_millis(100);
const HISTORY_BYTES: usize = 64 * 1024 * 1024;
const HISTORY_PAGES: usize = 128;

pub(crate) fn event_bytes(event: &Event) -> usize {
    let size = |kv: &KeyValue| kv.key.len() + kv.value.len() + 64;
    event.kv.as_ref().map_or(0, size) + event.prev_kv.as_ref().map_or(0, size) + 32
}

pub(crate) struct WatchEvent {
    pub(crate) id: i64,
    pub(crate) revision: i64,
    pub(crate) compact_revision: i64,
    pub(crate) events: Vec<Event>,
}

struct WatchCache {
    revision: i64,
    sequence: u64,
    pages: VecDeque<Arc<WatchPage>>,
    bytes: usize,
}

pub(crate) struct Watcher {
    pub(crate) store: Arc<Store>,
    pub(crate) stop: watch::Receiver<bool>,
    published: Mutex<WatchCache>,
    changed: Notify,
}

impl Watcher {
    pub(crate) async fn new(store: Arc<Store>, stop: watch::Receiver<bool>) -> Result<Self, Error> {
        let (revision, _) = store.watch_head().await?;

        Ok(Self {
            store,
            stop,
            published: Mutex::new(WatchCache {
                revision,
                sequence: 0,
                pages: VecDeque::new(),
                bytes: 0,
            }),
            changed: Notify::new(),
        })
    }

    pub(crate) fn cluster_id(&self) -> u64 {
        self.store.cluster_id()
    }

    pub(crate) fn member_id(&self) -> u64 {
        self.store.member_id()
    }

    pub(crate) async fn head(&self) -> Result<(i64, i64), Error> {
        self.store.watch_head().await
    }

    pub(crate) async fn progress(&self) -> Result<i64, Error> {
        let (revision, _) = self.store.watch_head().await?;
        self.store.changes.notify_one();
        Ok(revision)
    }

    pub(crate) fn subscribe(&self) -> (i64, u64) {
        let state = self.published.lock().expect("watcher lock poisoned");
        (state.revision, state.sequence)
    }

    pub(crate) fn published(&self) -> i64 {
        self.subscribe().0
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
        let mut next = self.subscribe().0 + 1;
        let mut ticks = tokio::time::interval(POLL_INTERVAL);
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
                let size = page.events.iter().map(event_bytes).sum::<usize>() + 128;
                {
                    let mut state = self.published.lock().expect("watcher lock poisoned");
                    state.revision = page.revision;
                    state.sequence += 1;
                    state.bytes += size;
                    state.pages.push_back(Arc::new(page));
                    while state.bytes > HISTORY_BYTES || state.pages.len() > HISTORY_PAGES {
                        let old = state.pages.pop_front().expect("history is not empty");
                        state.bytes -= old.events.iter().map(event_bytes).sum::<usize>() + 128;
                    }
                }
                self.changed.notify_waiters();
            }
        }
    }

    async fn next_page(&self, sequence: &mut u64) -> Result<Arc<WatchPage>, Status> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = self.published.lock().expect("watcher lock poisoned");
                let first = state.sequence - state.pages.len() as u64;
                if *sequence < first {
                    return Err(Status::unavailable(
                        "watch consumer fell behind retained events",
                    ));
                }
                if *sequence < state.sequence {
                    let page = Arc::clone(&state.pages[(*sequence - first) as usize]);
                    *sequence += 1;
                    return Ok(page);
                }
            }
            changed.await;
        }
    }

    pub(crate) async fn pump(
        &self,
        id: i64,
        request: WatchCreateRequest,
        start: i64,
        subscription: (i64, u64),
        output: mpsc::Sender<WatchEvent>,
    ) -> Result<(), Status> {
        let (target, mut sequence) = subscription;
        let mut next = start;
        while next <= target {
            let page = self
                .store
                .watch_page(next, target, Some((&request.key, &request.range_end)))
                .await?;
            if !self.deliver(id, &request, &page, &mut next, &output)? {
                return Ok(());
            }
        }
        loop {
            let page = self.next_page(&mut sequence).await?;
            if !self.deliver(id, &request, &page, &mut next, &output)? {
                return Ok(());
            }
        }
    }

    fn deliver(
        &self,
        id: i64,
        request: &WatchCreateRequest,
        page: &WatchPage,
        next: &mut i64,
        output: &mpsc::Sender<WatchEvent>,
    ) -> Result<bool, Status> {
        let compact = if *next < page.compact_revision {
            page.compact_revision
        } else {
            0
        };
        let events: Vec<_> = if compact != 0 {
            Vec::new()
        } else {
            page.events
                .iter()
                .filter_map(|event| {
                    let kv = event.kv.as_ref().expect("stored event contains KV");
                    if kv.mod_revision < *next
                        || !matches_key(&kv.key, &request.key, &request.range_end)
                    {
                        return None;
                    }
                    Some(Event {
                        r#type: event.r#type,
                        kv: event.kv.clone(),
                        prev_kv: if request.prev_kv {
                            event.prev_kv.clone()
                        } else {
                            None
                        },
                    })
                })
                .collect()
        };
        match output.try_send(WatchEvent {
            id,
            revision: page.revision,
            compact_revision: compact,
            events,
        }) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                return Err(Status::unavailable(
                    "watch consumer exhausted its delivery queue",
                ));
            }
            Err(mpsc::error::TrySendError::Closed(_)) => return Ok(false),
        }
        *next = (*next).max(page.revision + 1);
        Ok(compact == 0)
    }
}

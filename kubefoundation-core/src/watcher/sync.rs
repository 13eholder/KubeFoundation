use std::sync::Arc;

use tokio::sync::mpsc;

use super::session::{Handle, Synced, kill_session, maybe_progress};
use super::{Inner, StreamMsg, Watcher};
use crate::command::{Event, WatchFilter};
use crate::metrics::record_watch_events_sent;

pub(super) async fn sync_task(
    watcher: Arc<Watcher>,
    sid: u64,
    id: i64,
    filter: WatchFilter,
    progress_notify: bool,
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
                            filter: filter.clone(),
                            progress_notify,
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
            .watch_page(next, target, Some(&filter.keys), watcher.page_limit())
            .await
        {
            Ok(page) => page,
            Err(error) => {
                let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
                kill_session(&mut inner, sid, error, "sync_error");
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
            .filter(|event| filter.matches(event, next))
            .map(|event| filter.project(event))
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

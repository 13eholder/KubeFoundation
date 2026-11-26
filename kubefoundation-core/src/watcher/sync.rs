use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};

use super::Watcher;
use super::session::SyncMsg;
use crate::command::{Event, WatchFilter};

pub(crate) async fn sync_task(
    watcher: Arc<Watcher>,
    session_id: u64,
    watch_id: i64,
    filter: WatchFilter,
    progress_notify: bool,
    start: i64,
    sync_tx: mpsc::Sender<SyncMsg>,
) {
    let mut next = start;
    let mut min_target = 0;

    loop {
        let target = watcher.head().max(min_target);
        if next > target {
            let (reply, done) = oneshot::channel();
            if sync_tx
                .send(SyncMsg::TryHandoff {
                    watch_id,
                    next,
                    filter: filter.clone(),
                    progress_notify,
                    reply,
                })
                .await
                .is_err()
            {
                return;
            }
            match done.await {
                Ok(None) | Err(_) => return,
                Ok(Some(head)) => {
                    min_target = head;
                    continue;
                }
            }
        }
        let page = match watcher
            .mvcc
            .sync_change_page(
                next,
                target,
                &filter.keys,
                filter.prev_kv,
                watcher.sync_page_limit(),
            )
            .await
        {
            Ok(page) => page,
            Err(error) => {
                watcher.registry.kill(session_id, error, "sync_error");
                return;
            }
        };

        if next < page.compact_revision {
            let _ = sync_tx
                .send(SyncMsg::Compacted {
                    watch_id,
                    revision: page.revision,
                    compact_revision: page.compact_revision,
                })
                .await;
            return;
        }

        let events: Vec<Event> = page
            .events
            .iter()
            .filter(|event| filter.matches(event, next))
            .map(|event| filter.project(event))
            .collect();

        next = page.revision + 1;
        if sync_tx
            .send(SyncMsg::Page {
                watch_id,
                revision: page.revision,
                events,
            })
            .await
            .is_err()
        {
            return;
        }
    }
}

use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};

use super::Watcher;
use super::stream::SyncMsg;
use crate::Error;
use crate::command::{Event, WatchFilter};

pub(crate) async fn sync_task(
    watcher: Arc<Watcher>,
    watch_id: i64,
    filter: WatchFilter,
    progress_notify: bool,
    start_rev: i64,
    sync_tx: mpsc::Sender<SyncMsg>,
) -> Result<(), Error> {
    let mut next_rev = start_rev;
    let mut min_target = 0;

    loop {
        let target = watcher.head().max(min_target);
        if next_rev > target {
            let (reply, done) = oneshot::channel();
            if sync_tx
                .send(SyncMsg::TryHandoff {
                    watch_id,
                    next_rev,
                    filter: filter.clone(),
                    progress_notify,
                    reply,
                })
                .await
                .is_err()
            {
                return Ok(());
            }
            match done.await {
                Ok(None) | Err(_) => return Ok(()),
                Ok(Some(head)) => {
                    min_target = head;
                    continue;
                }
            }
        }
        let page = watcher
            .mvcc
            .sync_change_page(
                next_rev,
                target,
                &filter.keys,
                filter.prev_kv,
                watcher.sync_page_limit(),
            )
            .await?;

        if next_rev < page.compact_revision {
            let _ = sync_tx
                .send(SyncMsg::Compacted {
                    watch_id,
                    revision: page.revision,
                    compact_revision: page.compact_revision,
                })
                .await;
            return Ok(());
        }

        let events: Vec<Event> = page
            .events
            .into_iter()
            .filter(|event| filter.matches(event, next_rev))
            .map(|event| filter.project_owned(event))
            .collect();

        next_rev = page.revision + 1;
        if sync_tx
            .send(SyncMsg::Page {
                watch_id,
                revision: page.revision,
                events,
            })
            .await
            .is_err()
        {
            return Ok(());
        }
    }
}

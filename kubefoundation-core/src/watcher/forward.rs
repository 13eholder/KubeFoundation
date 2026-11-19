use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::time::MissedTickBehavior;

use super::session::{
    Handle, SessionCmd, SessionEntry, SyncMsg, Synced, Syncing, close_session, remove_session,
    take_ready_progress,
};
use super::sync::sync_task;
use super::{Inner, StreamMsg, Watcher};
use crate::command::Event;
use crate::metrics::record_watch_events_sent;

const SYNC_QUEUE: usize = 8;

enum ForwardItem {
    Msg(StreamMsg),
    Events {
        watch_id: i64,
        revision: i64,
        matched: Vec<(Arc<Event>, bool)>,
    },
}

pub(super) async fn forward(
    watcher: Arc<Watcher>,
    session_id: u64,
    mut cmd_rx: mpsc::Receiver<SessionCmd>,
    out_tx: mpsc::Sender<StreamMsg>,
) {
    let (sync_tx, mut sync_rx) = mpsc::channel(SYNC_QUEUE);
    let mut ticks = tokio::time::interval(Duration::from_millis(watcher.config.poll_interval_ms));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let progress_interval = Duration::from_millis(watcher.config.progress_interval_ms);
    let mut last_sweep = Instant::now();

    loop {
        let changed = watcher.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if !flush_cache(
            &watcher,
            session_id,
            &out_tx,
            &mut last_sweep,
            progress_interval,
        )
        .await
        {
            return;
        }
        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(cmd) => {
                        if !handle_cmd(&watcher, session_id, cmd, &out_tx, &sync_tx).await {
                            return;
                        }
                    }
                    None => {
                        let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
                        close_session(&mut inner, session_id);
                        return;
                    }
                }
            }
            Some(sync_msg) = sync_rx.recv() => {
                if !handle_sync(&watcher, session_id, sync_msg, &out_tx).await {
                    return;
                }
            }
            _ = changed => {}
            _ = ticks.tick() => {}
        }
    }
}

async fn send_out(
    watcher: &Watcher,
    session_id: u64,
    out_tx: &mpsc::Sender<StreamMsg>,
    msg: StreamMsg,
) -> bool {
    if out_tx.send(msg).await.is_err() {
        let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
        remove_session(&mut inner, session_id);
        return false;
    }
    true
}

async fn handle_cmd(
    watcher: &Arc<Watcher>,
    session_id: u64,
    cmd: SessionCmd,
    out_tx: &mpsc::Sender<StreamMsg>,
    sync_tx: &mpsc::Sender<SyncMsg>,
) -> bool {
    match cmd {
        SessionCmd::Create {
            request,
            current,
            compact,
        } => {
            let start = if request.start_revision == 0 {
                current + 1
            } else {
                request.start_revision
            };
            let watch_id = {
                let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
                let Some(entry) = inner.sessions.get_mut(&session_id) else {
                    return false;
                };
                let watch_id = entry.next_watch_id;
                entry.next_watch_id += 1;
                watch_id
            };
            if !send_out(
                watcher,
                session_id,
                out_tx,
                StreamMsg::Created {
                    id: watch_id,
                    revision: current,
                },
            )
            .await
            {
                return false;
            }
            if start < compact {
                return send_out(
                    watcher,
                    session_id,
                    out_tx,
                    StreamMsg::Canceled {
                        id: watch_id,
                        revision: current,
                        compact_revision: compact,
                    },
                )
                .await;
            }
            let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
            let Inner {
                cache, sessions, ..
            } = &mut *inner;
            let Some(entry) = sessions.get_mut(&session_id) else {
                return false;
            };
            if start > cache.head {
                entry.handles.insert(
                    watch_id,
                    Handle::Synced(Synced {
                        start,
                        replayed: start - 1,
                        delivered: cache.head,
                        cursor: cache.seq,
                        filter: request.filter,
                        progress_notify: request.progress_notify,
                    }),
                );
            } else {
                let progress_notify = request.progress_notify;
                let task = tokio::spawn(sync_task(
                    Arc::clone(watcher),
                    session_id,
                    watch_id,
                    request.filter,
                    progress_notify,
                    start,
                    sync_tx.clone(),
                ));
                entry.handles.insert(
                    watch_id,
                    Handle::Syncing(Syncing {
                        task: task.abort_handle(),
                        start,
                        delivered: start - 1,
                        progress_notify,
                    }),
                );
            }
            true
        }
        SessionCmd::Cancel { watch_id } => {
            let revision = {
                let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
                let Inner {
                    cache, sessions, ..
                } = &mut *inner;
                let Some(entry) = sessions.get_mut(&session_id) else {
                    return false;
                };
                if let Some(Handle::Syncing(syncing)) = entry.handles.remove(&watch_id) {
                    syncing.task.abort();
                }
                cache.head
            };
            send_out(
                watcher,
                session_id,
                out_tx,
                StreamMsg::Canceled {
                    id: watch_id,
                    revision,
                    compact_revision: 0,
                },
            )
            .await
        }
        SessionCmd::Progress { target } => {
            let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
            let Some(entry) = inner.sessions.get_mut(&session_id) else {
                return false;
            };
            entry.pending_progress = Some(
                entry
                    .pending_progress
                    .map_or(target, |prev| prev.max(target)),
            );
            true
        }
    }
}

async fn handle_sync(
    watcher: &Watcher,
    session_id: u64,
    sync_msg: SyncMsg,
    out_tx: &mpsc::Sender<StreamMsg>,
) -> bool {
    match sync_msg {
        SyncMsg::Page {
            watch_id,
            revision,
            events,
        } => {
            {
                let inner = watcher.inner.lock().expect("watcher lock poisoned");
                let Some(entry) = inner.sessions.get(&session_id) else {
                    return false;
                };
                if !matches!(entry.handles.get(&watch_id), Some(Handle::Syncing(_))) {
                    return true;
                }
            }
            if !events.is_empty() {
                let event_count = events.len();
                if !send_out(
                    watcher,
                    session_id,
                    out_tx,
                    StreamMsg::Event {
                        id: watch_id,
                        revision,
                        events,
                    },
                )
                .await
                {
                    return false;
                }
                record_watch_events_sent(event_count);
            }
            let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
            let Some(entry) = inner.sessions.get_mut(&session_id) else {
                return false;
            };
            if let Some(Handle::Syncing(syncing)) = entry.handles.get_mut(&watch_id) {
                syncing.delivered = revision;
            }
            true
        }
        SyncMsg::Compacted {
            watch_id,
            revision,
            compact_revision,
        } => {
            {
                let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
                let Some(entry) = inner.sessions.get_mut(&session_id) else {
                    return false;
                };
                if !matches!(entry.handles.get(&watch_id), Some(Handle::Syncing(_))) {
                    return true;
                }
                entry.handles.remove(&watch_id);
            }
            send_out(
                watcher,
                session_id,
                out_tx,
                StreamMsg::Canceled {
                    id: watch_id,
                    revision,
                    compact_revision,
                },
            )
            .await
        }
        SyncMsg::TryHandoff {
            watch_id,
            next,
            filter,
            progress_notify,
            reply,
        } => {
            let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
            let Inner {
                cache, sessions, ..
            } = &mut *inner;
            let Some(entry) = sessions.get_mut(&session_id) else {
                let _ = reply.send(true);
                return false;
            };
            let Some(Handle::Syncing(syncing)) = entry.handles.get(&watch_id) else {
                let _ = reply.send(true);
                return true;
            };
            if next <= cache.head {
                let _ = reply.send(false);
                return true;
            }
            let start = syncing.start;
            entry.handles.insert(
                watch_id,
                Handle::Synced(Synced {
                    start,
                    replayed: next - 1,
                    delivered: next - 1,
                    cursor: cache.seq,
                    filter,
                    progress_notify,
                }),
            );
            let _ = reply.send(true);
            true
        }
    }
}

async fn flush_cache(
    watcher: &Watcher,
    session_id: u64,
    out_tx: &mpsc::Sender<StreamMsg>,
    last_sweep: &mut Instant,
    progress_interval: Duration,
) -> bool {
    let (mut batch, advanced, scan_head, immediate_progress) = {
        let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
        let Inner {
            cache, sessions, ..
        } = &mut *inner;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return false;
        };

        let frontier = cache.frontier();
        let scan_head = cache.head;
        let mut batch = Vec::new();
        let mut doomed = Vec::new();
        let mut advanced = Vec::new();
        for (&watch_id, handle) in &mut entry.handles {
            let Handle::Synced(synced) = handle else {
                continue;
            };
            if synced.start < cache.skipped && synced.delivered + 1 < cache.skipped {
                batch.push(ForwardItem::Msg(StreamMsg::Canceled {
                    id: watch_id,
                    revision: scan_head,
                    compact_revision: cache.skipped,
                }));
                doomed.push(watch_id);
                continue;
            }
            if synced.cursor < frontier {
                batch.push(ForwardItem::Msg(StreamMsg::Canceled {
                    id: watch_id,
                    revision: scan_head,
                    compact_revision: cache.compacted(),
                }));
                doomed.push(watch_id);
                continue;
            }
            let mut matched = Vec::new();
            while synced.cursor < cache.seq {
                let entry_ref = &cache.entries[(synced.cursor - frontier) as usize];
                synced.cursor += 1;
                if synced.filter.matches(&entry_ref.event, synced.replayed + 1) {
                    matched.push((Arc::clone(&entry_ref.event), !synced.filter.prev_kv));
                }
            }
            if !matched.is_empty() {
                batch.push(ForwardItem::Events {
                    watch_id,
                    revision: scan_head,
                    matched,
                });
            }
            advanced.push(watch_id);
        }
        for watch_id in doomed {
            entry.handles.remove(&watch_id);
        }
        let immediate_progress = if batch.is_empty() {
            for watch_id in &advanced {
                if let Some(Handle::Synced(synced)) = entry.handles.get_mut(watch_id) {
                    synced.delivered = scan_head;
                }
            }
            Some(collect_progress(
                entry,
                scan_head,
                last_sweep,
                progress_interval,
            ))
        } else {
            None
        };
        (batch, advanced, scan_head, immediate_progress)
    };

    if let Some(progress) = immediate_progress {
        for msg in progress {
            if !send_out(watcher, session_id, out_tx, msg).await {
                return false;
            }
        }
        return true;
    }

    for item in batch.drain(..) {
        let (sent_events, msg) = match item {
            ForwardItem::Msg(msg) => (0, msg),
            ForwardItem::Events {
                watch_id,
                revision,
                matched,
            } => (
                matched.len(),
                StreamMsg::Event {
                    id: watch_id,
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
        if !send_out(watcher, session_id, out_tx, msg).await {
            return false;
        }
        record_watch_events_sent(sent_events);
    }

    let progress = {
        let mut inner = watcher.inner.lock().expect("watcher lock poisoned");
        let Inner {
            cache, sessions, ..
        } = &mut *inner;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return false;
        };
        for watch_id in advanced {
            if let Some(Handle::Synced(synced)) = entry.handles.get_mut(&watch_id) {
                synced.delivered = scan_head;
            }
        }
        collect_progress(entry, cache.head, last_sweep, progress_interval)
    };
    for msg in progress {
        if !send_out(watcher, session_id, out_tx, msg).await {
            return false;
        }
    }
    true
}

fn collect_progress(
    entry: &mut SessionEntry,
    cache_head: i64,
    last_sweep: &mut Instant,
    progress_interval: Duration,
) -> Vec<StreamMsg> {
    let mut msgs = take_ready_progress(entry);
    if last_sweep.elapsed() >= progress_interval {
        *last_sweep = Instant::now();
        for (&watch_id, handle) in &entry.handles {
            if handle.progress_notify()
                && handle.delivered() >= cache_head
                && handle.delivered().saturating_add(1) >= handle.start()
            {
                msgs.push(StreamMsg::Progress {
                    id: watch_id,
                    revision: handle.delivered(),
                });
            }
        }
    }
    msgs
}

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::time::MissedTickBehavior;

use super::session::{Handle, maybe_progress, remove_session};
use super::{Inner, StreamMsg, Watcher};
use crate::command::{Event, matches_key};
use crate::metrics::record_watch_events_sent;

enum Out {
    Msg(StreamMsg),
    Events {
        id: i64,
        revision: i64,
        matched: Vec<(Arc<Event>, bool)>,
    },
}

pub(super) async fn forward(watcher: Arc<Watcher>, sid: u64, tx: mpsc::Sender<StreamMsg>) {
    let mut ticks = tokio::time::interval(Duration::from_millis(watcher.config.poll_interval_ms));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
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

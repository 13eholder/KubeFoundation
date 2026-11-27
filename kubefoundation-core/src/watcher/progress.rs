use std::collections::HashMap;
use std::time::Duration;

use tokio::time::Instant as TokioInstant;

use super::StreamMsg;
use super::stream::WatcherEntry;

pub(super) struct ProgressTracker {
    manual_target: Option<i64>,
    queued_manual_target: Option<i64>,
    interval: Duration,
    last_periodic: TokioInstant,
    periodic_pending: bool,
}

impl ProgressTracker {
    pub(super) fn new(interval: Duration) -> Self {
        Self {
            manual_target: None,
            queued_manual_target: None,
            interval,
            last_periodic: TokioInstant::now(),
            periodic_pending: false,
        }
    }

    pub(super) fn request_manual(&mut self, target: i64) {
        match self.manual_target {
            None => self.manual_target = Some(target),
            Some(current) if target > current => {
                self.queued_manual_target = Some(
                    self.queued_manual_target
                        .map_or(target, |prev| prev.max(target)),
                );
            }
            Some(_) => {}
        }
    }

    pub(super) fn has_pending_manual(&self) -> bool {
        self.manual_target.is_some()
    }

    pub(super) fn next_periodic_deadline(&self, has_progress_notify: bool) -> Option<TokioInstant> {
        has_progress_notify.then_some(self.last_periodic + self.interval)
    }

    pub(super) fn collect_ready(
        &mut self,
        local_head: i64,
        now: TokioInstant,
        watchers: &HashMap<i64, WatcherEntry>,
    ) -> Vec<StreamMsg> {
        let mut msgs = Vec::new();
        if let Some(target) = self.manual_target {
            let iter = watchers.iter().map(|(&id, w)| (id, w.min_rev, w.cur_rev));
            if let Some(manual) = take_ready_progress_from(target, iter) {
                self.manual_target = self.queued_manual_target.take();
                let mut latest_manual = manual;
                while let Some(next_target) = self.manual_target {
                    let iter = watchers.iter().map(|(&id, w)| (id, w.min_rev, w.cur_rev));
                    if let Some(next_manual) = take_ready_progress_from(next_target, iter) {
                        self.manual_target = None;
                        latest_manual = next_manual;
                    } else {
                        break;
                    }
                }
                msgs.extend(latest_manual);
            }
        }

        let has_notify = watchers.values().any(|entry| entry.progress_notify);
        if !has_notify {
            self.periodic_pending = false;
            return msgs;
        }

        let due = now.saturating_duration_since(self.last_periodic) >= self.interval;
        if !due && !self.periodic_pending {
            return msgs;
        }

        let mut periodic: Vec<(i64, i64)> = watchers
            .iter()
            .filter_map(|(&watch_id, entry)| {
                (entry.progress_notify
                    && entry.cur_rev >= local_head
                    && entry.cur_rev.saturating_add(1) >= entry.min_rev)
                    .then_some((watch_id, entry.cur_rev))
            })
            .collect();
        if !periodic.is_empty() {
            periodic.sort_unstable_by_key(|(watch_id, _)| *watch_id);
            for (watch_id, revision) in periodic {
                msgs.push(StreamMsg::Progress { watch_id, revision });
            }
            self.last_periodic = now;
            self.periodic_pending = false;
        } else if due {
            self.last_periodic = now;
            self.periodic_pending = true;
        }

        msgs
    }
}

fn take_ready_progress_from(
    target: i64,
    watchers: impl Iterator<Item = (i64, i64, i64)> + Clone,
) -> Option<Vec<StreamMsg>> {
    if !watchers
        .clone()
        .all(|(_, min_rev, cur_rev)| cur_rev >= target || min_rev > target.saturating_add(1))
    {
        return None;
    }
    Some(collect_ready_progress_msgs(target, watchers))
}

fn collect_ready_progress_msgs(
    target: i64,
    watchers: impl Iterator<Item = (i64, i64, i64)>,
) -> Vec<StreamMsg> {
    let mut non_future = Vec::new();
    let mut any_future = false;
    let mut first_cur: Option<i64> = None;
    let mut same_cur = true;

    for (watch_id, min_rev, cur_rev) in watchers {
        if min_rev > target.saturating_add(1) {
            any_future = true;
            same_cur = false;
            continue;
        }
        match first_cur {
            None => first_cur = Some(cur_rev),
            Some(first) if first != cur_rev => same_cur = false,
            _ => {}
        }
        non_future.push((watch_id, cur_rev));
    }

    if non_future.is_empty() && !any_future {
        return vec![StreamMsg::Progress {
            watch_id: -1,
            revision: target,
        }];
    }
    if !any_future
        && same_cur
        && let Some(common) = first_cur
    {
        return vec![StreamMsg::Progress {
            watch_id: -1,
            revision: common,
        }];
    }
    non_future.sort_unstable_by_key(|(watch_id, _)| *watch_id);
    non_future
        .into_iter()
        .map(|(watch_id, revision)| StreamMsg::Progress { watch_id, revision })
        .collect()
}

#[cfg(test)]
#[path = "../../tests/unit/watch_progress.rs"]
mod tests;

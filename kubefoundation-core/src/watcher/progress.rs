// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use super::StreamMsg;
use super::state::WatcherEntry;

/// Coalesces manual `ProgressRequest` targets and emits progress frames once every non-future
/// watcher on the stream reaches `cur_rev >= target` (merging into `watch_id = -1` when aligned).
#[derive(Default)]
pub(super) struct ProgressTracker {
    manual_target: Option<i64>,
    queued_manual_target: Option<i64>,
}

impl ProgressTracker {
    pub(super) fn new() -> Self {
        Self::default()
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

    pub(super) fn collect_ready(
        &mut self,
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

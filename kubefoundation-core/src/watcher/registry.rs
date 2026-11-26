use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::task::AbortHandle;

use super::session::{CloseState, SessionHandle};
use crate::Error;
use crate::metrics::record_watch_session_killed;

pub(super) struct SessionRegistry {
    sessions: Mutex<HashMap<u64, SessionHandle>>,
    active: AtomicUsize,
    next_id: AtomicU64,
}

impl SessionRegistry {
    pub(super) fn new() -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
            active: AtomicUsize::new(0),
            next_id: AtomicU64::new(0),
        }
    }

    pub(super) fn active_count(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    pub(super) fn register(&self, close_state: Arc<Mutex<CloseState>>) -> u64 {
        let session_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.sessions
            .lock()
            .expect("watcher sessions lock poisoned")
            .insert(
                session_id,
                SessionHandle {
                    forwarder: None,
                    close_state,
                },
            );
        self.active.fetch_add(1, Ordering::Relaxed);
        session_id
    }

    pub(super) fn attach_forwarder(&self, session_id: u64, forwarder: AbortHandle) {
        let mut sessions = self
            .sessions
            .lock()
            .expect("watcher sessions lock poisoned");
        if let Some(handle) = sessions.get_mut(&session_id) {
            handle.forwarder = Some(forwarder);
        } else {
            forwarder.abort();
        }
    }

    fn take(&self, session_id: u64) -> Option<SessionHandle> {
        let handle = self
            .sessions
            .lock()
            .expect("watcher sessions lock poisoned")
            .remove(&session_id)?;
        self.active.fetch_sub(1, Ordering::Relaxed);
        Some(handle)
    }

    pub(super) fn remove(&self, session_id: u64) -> Option<Arc<Mutex<CloseState>>> {
        let handle = self.take(session_id)?;
        if let Some(forwarder) = handle.forwarder {
            forwarder.abort();
        }
        Some(handle.close_state)
    }

    pub(super) fn detach(&self, session_id: u64) {
        self.take(session_id);
    }

    pub(super) fn close(&self, session_id: u64) {
        let Some(handle) = self.take(session_id) else {
            return;
        };
        let mut state = handle.close_state.lock().expect("watcher lock poisoned");
        if matches!(*state, CloseState::Open) {
            *state = CloseState::Closed;
        }
    }

    pub(super) fn kill(&self, session_id: u64, error: Error, reason: &'static str) {
        if let Some(close_state) = self.remove(session_id) {
            *close_state.lock().expect("watcher lock poisoned") = CloseState::Killed(error);
            record_watch_session_killed(reason);
        }
    }
}

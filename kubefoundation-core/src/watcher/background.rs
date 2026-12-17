// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::future::poll_fn;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::future::BoxFuture;
use futures::{Stream, StreamExt};

use super::state::StreamState;
use super::sync::SyncPool;
use super::{SessionError, StreamCmd};
use crate::Error;
use crate::command::WatchCreate;
use crate::metrics::record_watch_session_killed;

const MAX_WATCHERS_PER_SESSION: usize = 1024;

pub(super) enum ReadyCmd {
    Create {
        request: WatchCreate,
        current: i64,
        compact: i64,
    },
    Cancel(i64),
    Progress(i64),
}

enum CommandState {
    Idle,
    Pending(BoxFuture<'static, Result<ReadyCmd, Error>>),
    Ready(ReadyCmd),
    Closed,
}

impl CommandState {
    fn start(cmd: StreamCmd, state: &StreamState) -> Result<Self, Error> {
        Ok(match cmd {
            StreamCmd::Create(request) => {
                if state.watchers.len() >= MAX_WATCHERS_PER_SESSION {
                    return Err(Error::Invalid("watch session watcher limit exceeded"));
                }
                let watcher = Arc::clone(&state.watcher);
                Self::Pending(Box::pin(async move {
                    let (current, compact) = watcher.mvcc.watch_create_snapshot().await?;
                    Ok(ReadyCmd::Create {
                        request,
                        current,
                        compact,
                    })
                }))
            }
            StreamCmd::Cancel(id) => Self::Ready(ReadyCmd::Cancel(id)),
            StreamCmd::Progress => {
                let watcher = Arc::clone(&state.watcher);
                Self::Pending(Box::pin(async move {
                    let target = watcher.mvcc.current_revision().await?;
                    watcher.request_progress(target);
                    Ok(ReadyCmd::Progress(target))
                }))
            }
        })
    }
}

pub(super) struct Background<S> {
    inbound: S,
    command: CommandState,
    pub(super) sync: SyncPool,
}

impl<S, E> Background<S>
where
    S: Stream<Item = Result<StreamCmd, E>> + Unpin,
{
    pub(super) fn new(inbound: S) -> Self {
        Self {
            inbound,
            command: CommandState::Idle,
            sync: SyncPool::new(),
        }
    }

    pub(super) fn closed(&self) -> bool {
        matches!(self.command, CommandState::Closed)
    }

    pub(super) fn has_ready(&self) -> bool {
        matches!(self.command, CommandState::Ready(_)) || self.sync.has_ready()
    }

    pub(super) fn take_command(&mut self) -> Option<ReadyCmd> {
        match std::mem::replace(&mut self.command, CommandState::Idle) {
            CommandState::Ready(cmd) => Some(cmd),
            other => {
                self.command = other;
                None
            }
        }
    }

    fn advance(
        &mut self,
        cx: &mut Context<'_>,
        state: &StreamState,
    ) -> Result<bool, SessionError<E>> {
        let mut progressed = false;
        if matches!(self.command, CommandState::Idle)
            && let Poll::Ready(next) = self.inbound.poll_next_unpin(cx)
        {
            self.command = match next {
                Some(Ok(cmd)) => CommandState::start(cmd, state).map_err(SessionError::Core)?,
                Some(Err(err)) => return Err(SessionError::Inbound(err)),
                None => CommandState::Closed,
            };
            progressed = !matches!(self.command, CommandState::Pending(_));
        }
        if let CommandState::Pending(future) = &mut self.command
            && let Poll::Ready(result) = future.as_mut().poll(cx)
        {
            self.command = CommandState::Ready(result.map_err(|err| {
                record_watch_session_killed("snapshot_error");
                SessionError::Core(err)
            })?);
            progressed = true;
        }
        let synced = self.sync.poll_slots_cx(cx).map_err(|err| {
            record_watch_session_killed("sync_error");
            SessionError::Core(err)
        })?;
        Ok(progressed || synced)
    }

    pub(super) async fn poll_once(&mut self, state: &StreamState) -> Result<(), SessionError<E>> {
        poll_fn(|cx| Poll::Ready(self.advance(cx, state)))
            .await
            .map(|_| ())
    }

    pub(super) async fn wait(&mut self, state: &StreamState) -> Result<(), SessionError<E>> {
        poll_fn(|cx| match self.advance(cx, state) {
            Ok(false) => Poll::Pending,
            result => Poll::Ready(result.map(|_| ())),
        })
        .await
    }
}

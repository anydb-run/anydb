//! Two-phase startup rendezvous shared by the coordinator and every shard thread.

use std::{
  sync::{Arc, Mutex, MutexGuard, PoisonError},
  thread::{self, Thread},
};

use hio_trait::{ErrorKind, IoError};

use crate::error::MeshError;

/// Startup stage a shard failed in, used to report the failure upstream.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum StartupPhase {
  /// Driver construction never completed.
  Driver,
  /// Driver succeeded but the `!Send` service constructor failed.
  Service,
}

/// Coordinator verdict handed to every shard loop.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum StartupVerdict {
  /// The coordinator still waits for its siblings.
  Pending,
  /// Every shard initialized; enter the run loop.
  Run,
  /// Startup failed; leave without running.
  Abort,
}

/// Shared rendezvous coordinating two-phase startup and rollback across N shards.
pub(super) struct StartupSync {
  state: Mutex<StartupState>,
}

pub(super) struct StartupState {
  pub(super) phase1_ready: usize,
  pub(super) phase1_done: bool,
  pub(super) phase1_failed: bool,
  pub(super) phase2_ready: usize,
  pub(super) phase2_failed: bool,
  pub(super) verdict: StartupVerdict,
  /// Threads currently parked awaiting a phase transition or abort verdict.
  waiter_li: Vec<Thread>,
  /// Display of the first failure recorded during startup; the coordinator
  /// reports it instead of a bare failure flag.
  first_err: Option<String>,
  /// Portable classification of the first failure.
  first_kind: ErrorKind,
  /// Backend failure behind the first one, when the reporter had an `IoError`.
  first_src: Option<IoError>,
}

impl StartupSync {
  pub(super) fn new() -> Self {
    Self {
      state: Mutex::new(StartupState {
        phase1_ready: 0,
        phase1_done: false,
        phase1_failed: false,
        phase2_ready: 0,
        phase2_failed: false,
        verdict: StartupVerdict::Pending,
        waiter_li: Vec::new(),
        first_err: None,
        first_kind: ErrorKind::Other,
        first_src: None,
      }),
    }
  }

  pub(super) fn lock(&self) -> MutexGuard<'_, StartupState> {
    self.state.lock().unwrap_or_else(PoisonError::into_inner)
  }

  pub(super) fn notify_all(state: &mut StartupState) {
    for waiter in state.waiter_li.drain(..) {
      waiter.unpark();
    }
  }

  pub(super) fn wait<'a>(
    &'a self,
    mut state: MutexGuard<'a, StartupState>,
  ) -> MutexGuard<'a, StartupState> {
    state.waiter_li.push(thread::current());
    drop(state);
    thread::park();
    self.lock()
  }

  /// Records why startup failed; the first reason wins and later ones keep it.
  pub(super) fn record_err(&self, reason: String) {
    self.record_failure(reason, ErrorKind::Other, None);
  }

  /// Records a driver failure together with its portable classification.
  pub(super) fn record_io_err(&self, reason: String, err: IoError) {
    self.record_failure(reason, err.kind(), Some(err));
  }

  /// Stores the first failure with the classification and source that describe it.
  fn record_failure(&self, reason: String, kind: ErrorKind, source: Option<IoError>) {
    let mut state = self.lock();
    if state.first_err.is_none() {
      state.first_err = Some(reason);
      state.first_kind = kind;
      state.first_src = source;
    }
  }

  /// Takes the recorded failure as the startup error.
  ///
  /// A shard that left without reporting one (an unwind, for example) still
  /// produces a classified error with a generic reason.
  pub(super) fn take_failure(&self) -> MeshError {
    let mut state = self.lock();
    let reason = state
      .first_err
      .take()
      .unwrap_or_else(|| "no cause reported".to_owned());
    MeshError::InitFailed {
      reason,
      kind: state.first_kind,
      source: state.first_src.take(),
    }
  }

  /// Records `phase` as failed and rejects every shard still blocked here.
  pub(super) fn fail(&self, phase: StartupPhase) {
    let mut state = self.lock();
    if phase == StartupPhase::Driver {
      state.phase1_failed = true;
    }
    state.phase2_failed = true;
    state.verdict = StartupVerdict::Abort;
    Self::notify_all(&mut state);
  }

  /// Same as [`Self::fail`] for a coordinator that already holds the lock.
  pub(super) fn fail_locked(&self, state: &mut StartupState) {
    state.phase1_failed = true;
    state.phase2_failed = true;
    state.verdict = StartupVerdict::Abort;
    Self::notify_all(state);
  }
}

/// Aborts a shard unless it reached the run loop, including during an unwind.
///
/// Holding its own [`Arc`] keeps the guard movable alongside the shard locals;
/// a borrowed guard could not be moved into the worker future while `startup`
/// moved with it.
pub(super) struct FailGuard {
  startup: Arc<StartupSync>,
  phase: StartupPhase,
  armed: bool,
}

impl FailGuard {
  pub(super) fn new(startup: &Arc<StartupSync>, phase: StartupPhase) -> Self {
    Self {
      startup: Arc::clone(startup),
      phase,
      armed: true,
    }
  }

  pub(super) fn disarm(&mut self) {
    self.armed = false;
  }
}

impl Drop for FailGuard {
  fn drop(&mut self) {
    if self.armed {
      self.startup.fail(self.phase);
    }
  }
}

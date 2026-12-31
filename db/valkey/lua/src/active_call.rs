//! Per-resource tracking and cooperative cancellation for active Lua calls.
//!
//! Each `(org, database)` resource entry tracks its own running scripts and
//! functions with child abort handles derived from the caller's token. There
//! is no global stop switch: killing an active call only signals matching
//! non-aborted read-only calls on the same resource, refuses once a call has
//! performed a write, and leaves the parent token and subsequent calls clean.

use std::{rc::Rc, time::Instant};

use hio_sync::{AbortSource, AbortToken};

use crate::{
  ScriptStore,
  registry::{ResourceCache, ResourceKey, detach_cache},
};

/// Kind of currently executing Lua call tracked per resource.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActiveCallKind {
  /// `EVAL` or `EVALSHA` script execution.
  Script,
  /// `FCALL` or `FCALL_RO` function execution.
  Function,
}

/// Snapshot of one active script or function execution on a resource.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveCallInfo {
  /// Monotonic per-resource execution identifier.
  pub id: u64,
  /// Whether this call is a script or a registered function.
  pub kind: ActiveCallKind,
  /// Script digest/name or function name bytes.
  pub name: Box<[u8]>,
  /// Timestamp when execution started.
  pub started_at: Instant,
  /// Whether the call has already performed a write operation.
  pub wrote: bool,
  /// Whether cancellation has already been requested for this call.
  pub killed: bool,
}

impl ActiveCallInfo {
  /// Elapsed execution time in milliseconds.
  #[must_use]
  pub fn duration_ms(&self) -> u64 {
    u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX)
  }
}

/// Outcome of requesting cancellation for the active script or function.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KillOutcome {
  /// The active read-only call was signaled to abort.
  Killed,
  /// No matching non-aborted call is currently executing on this resource.
  NotBusy,
  /// A matching call has already performed a write and cannot be killed.
  Unkillable,
}

struct ActiveCall {
  id: u64,
  kind: ActiveCallKind,
  name: Box<[u8]>,
  started_at: Instant,
  abort: Rc<AbortSource>,
  token_id: usize,
  wrote: bool,
}

impl ActiveCall {
  fn info(&self) -> ActiveCallInfo {
    ActiveCallInfo {
      id: self.id,
      kind: self.kind,
      name: self.name.clone(),
      started_at: self.started_at,
      wrote: self.wrote,
      killed: self.abort.is_aborted(),
    }
  }
}

/// Active script and function invocations owned by one resource cache entry.
#[derive(Default)]
pub(crate) struct ActiveCallState {
  next_id: u64,
  calls: Vec<ActiveCall>,
}

impl ActiveCallState {
  fn begin(
    &mut self,
    kind: ActiveCallKind,
    name: &[u8],
    parent_abort: &AbortToken,
  ) -> (u64, AbortToken) {
    let id = self.next_id;
    self.next_id = self.next_id.wrapping_add(1);
    let abort = Rc::new(parent_abort.child());
    let token = abort.token();
    let token_id = token.id();
    self.calls.push(ActiveCall {
      id,
      kind,
      name: Box::from(name),
      started_at: Instant::now(),
      abort,
      token_id,
      wrote: false,
    });
    (id, token)
  }

  fn mark_wrote(&mut self, call_id: u64) -> bool {
    let Some(call) = self.calls.iter_mut().find(|call| call.id == call_id) else {
      return false;
    };
    call.wrote = true;
    true
  }

  fn finish(&mut self, call_id: u64) {
    if let Some(idx) = self.calls.iter().position(|call| call.id == call_id) {
      self.calls.remove(idx);
    }
  }

  fn info(&self) -> Option<ActiveCallInfo> {
    self.calls.first().map(ActiveCall::info)
  }

  fn len(&self) -> usize {
    self.calls.len()
  }

  fn has_token(&self, token_id: usize) -> bool {
    self.calls.iter().any(|call| call.token_id == token_id)
  }

  fn prepare_kill(&self, kind: ActiveCallKind) -> (KillOutcome, Vec<Rc<AbortSource>>) {
    let mut targets = Vec::new();
    for call in &self.calls {
      if call.kind != kind || call.abort.is_aborted() {
        continue;
      }
      if call.wrote {
        return (KillOutcome::Unkillable, Vec::new());
      }
      targets.push(Rc::clone(&call.abort));
    }
    if targets.is_empty() {
      return (KillOutcome::NotBusy, Vec::new());
    }
    (KillOutcome::Killed, targets)
  }
}

/// RAII guard tracking one active script or function call on a resource.
///
/// Dropping the guard removes the call record on every exit path, including
/// errors and early cancellation, so the resource never retains stale running
/// state or poisons subsequent calls with an earlier abort signal.
pub struct ActiveCallGuard {
  entry: ResourceCache,
  resource: Option<ResourceKey>,
  id: u64,
  token: AbortToken,
}

impl ActiveCallGuard {
  /// Monotonic per-resource identifier for this call.
  #[must_use]
  pub fn id(&self) -> u64 {
    self.id
  }

  /// Child abort token scoped strictly to this call instance.
  #[must_use]
  pub fn token(&self) -> &AbortToken {
    &self.token
  }

  /// Marks this call as having executed a write so `KILL` will be refused.
  pub fn mark_wrote(&self) -> bool {
    self.entry.borrow_mut().active.mark_wrote(self.id)
  }
}

impl Drop for ActiveCallGuard {
  fn drop(&mut self) {
    if let Ok(mut entry) = self.entry.try_borrow_mut() {
      entry.active.finish(self.id);
    }
    if let Some(resource) = self.resource {
      detach_cache(resource, &self.entry);
    }
  }
}

impl ScriptStore {
  /// Registers one active call on this resource and returns its RAII guard.
  ///
  /// The guard holds a child token derived from `abort`, so killing this call
  /// never aborts the caller's connection token or subsequent calls.
  #[must_use]
  pub fn begin_call(
    &self,
    kind: ActiveCallKind,
    name: &[u8],
    abort: &AbortToken,
  ) -> ActiveCallGuard {
    let (id, token) = self.entry.borrow_mut().active.begin(kind, name, abort);
    ActiveCallGuard {
      entry: Rc::clone(&self.entry),
      resource: self.resource,
      id,
      token,
    }
  }

  /// Registers one active `EVAL`/`EVALSHA` call on this resource.
  #[must_use]
  pub fn begin_script_call(&self, name: &[u8], abort: &AbortToken) -> ActiveCallGuard {
    self.begin_call(ActiveCallKind::Script, name, abort)
  }

  /// Registers one active `FCALL`/`FCALL_RO` call on this resource.
  #[must_use]
  pub fn begin_function_call(&self, name: &[u8], abort: &AbortToken) -> ActiveCallGuard {
    self.begin_call(ActiveCallKind::Function, name, abort)
  }

  /// Marks the specified active call as having executed a write.
  ///
  /// Returns `false` if the call has already finished and deregistered.
  pub fn mark_call_wrote(&self, call_id: u64) -> bool {
    self.entry.borrow_mut().active.mark_wrote(call_id)
  }

  /// Returns a snapshot of the oldest active call on this resource, if any.
  #[must_use]
  pub fn active_call_info(&self) -> Option<ActiveCallInfo> {
    self.entry.borrow().active.info()
  }

  /// Number of active script and function calls tracked on this resource.
  #[must_use]
  pub fn active_call_count(&self) -> usize {
    self.entry.borrow().active.len()
  }

  /// Requests cancellation of the active read-only script(s) on this resource.
  ///
  /// Returns [`KillOutcome::NotBusy`] when idle, when only a function is
  /// running, or when matching scripts have already been aborted or finished.
  /// Returns [`KillOutcome::Unkillable`] without aborting anything if any
  /// matching non-aborted script has already performed a write.
  #[must_use]
  pub fn kill_active_script(&self) -> KillOutcome {
    self.kill_active_call(ActiveCallKind::Script)
  }

  /// Requests cancellation of the active read-only function(s) on this resource.
  ///
  /// Returns [`KillOutcome::NotBusy`] when idle, when only a script is
  /// running, or when matching functions have already been aborted or finished.
  /// Returns [`KillOutcome::Unkillable`] without aborting anything if any
  /// matching non-aborted function has already performed a write.
  #[must_use]
  pub fn kill_active_function(&self) -> KillOutcome {
    self.kill_active_call(ActiveCallKind::Function)
  }

  fn kill_active_call(&self, kind: ActiveCallKind) -> KillOutcome {
    let (outcome, targets) = self.entry.borrow().active.prepare_kill(kind);
    // Drop the entry borrow before triggering abort hooks to avoid re-entrancy.
    for source in targets {
      source.abort();
    }
    outcome
  }

  pub(crate) fn has_active_token(&self, abort: &AbortToken) -> bool {
    self.entry.borrow().active.has_token(abort.id())
  }
}

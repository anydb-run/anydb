//! Off-core execution state and deterministic replay for volatile and
//! compute-intensive plugin scalars.
//!
//! Expression evaluation is synchronous, while offloaded work completes on the
//! blocking pool, so one call is submitted and the evaluation returns a
//! cooperative retry signal. Every volatile scalar, including volatile builtins
//! and plugin scalars, is recorded in the same call-order cursor as the
//! offloaded outcomes, so a retry replays a deterministic sequence and each
//! call is evaluated once per row.

use core::{array::from_fn, ptr::fn_addr_eq};

use anydb_base::OwnedDatum;
use anydb_exec::Error as ExecError;
use anydb_expr::FuncId;
use anydb_pg_sysview::{AdvisoryCall, SequenceRefill};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::{
  CancelFlag, ComputeHost, GucEntryLi, HostScalarPluginFnPtr, PluginErr, PluginResult, PluginScope,
};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{Datum as SpiDatum, OwnedDatum as SpiOwnedDatum};
use hio_exec::{BlockingCancel, BlockingHandle, try_spawn_blocking_cancellable};
use hio_sync::{OwnedSemaphorePermit, Semaphore};

use super::{
  exec_provider::PgExecProvider,
  exec_util::plugin_err_to_exec,
  plugin_host::ExecPluginHost,
  scalar_cache::{CachedScalarDispatch, with_borrowed_spi_args},
};
use crate::static_rel::{base_to_spi_datum, spi_to_base_datum};

struct OffloadCancelFlag {
  aborted: bool,
  cancel: BlockingCancel,
}

impl CancelFlag for OffloadCancelFlag {
  #[inline]
  fn is_canceled(&self) -> bool {
    self.aborted || self.cancel.is_cancelled()
  }
}

/// Recorded outcome and backend replay-cursor deltas for one volatile plugin scalar.
type PluginVolatileReply = (PluginResult<SpiOwnedDatum>, [usize; 7]);

/// One recorded scalar outcome in evaluation call order.
enum ReplayEntry {
  /// Outcome of an offloaded compute scalar.
  Compute {
    /// Static target that produced the outcome.
    ptr: HostScalarPluginFnPtr,
    /// Outcome handed back to the replaying evaluation.
    outcome: PluginResult<SpiOwnedDatum>,
  },
  /// Outcome of a volatile plugin scalar evaluated on the owning core.
  Plugin {
    /// Outcome handed back to the replaying evaluation.
    outcome: PluginResult<SpiOwnedDatum>,
    /// Backend replay cursor deltas consumed by the recorded call.
    cursor_delta: [usize; 7],
  },
  /// Outcome of a volatile builtin evaluated by the expression kernel.
  Builtin {
    /// Builtin that produced the outcome.
    id: FuncId,
    /// Outcome handed back to the replaying evaluation.
    value: OwnedDatum,
  },
}

/// Result of probing the replay cursor for one scalar call.
enum ReplayLookup<T> {
  /// Recorded outcome for the call at the cursor.
  Ready(T),
  /// No outcome was recorded yet, so the call must execute.
  Miss,
  /// The recorded slot belongs to a different call sequence.
  Mismatch,
}

/// Maximum concurrent compute offload jobs of one worker core.
///
/// Compute scalars are long-running CPU work, so they may only occupy a small
/// reserved slice of the shared blocking pool. File offload and extension
/// loading keep the remaining worker threads available.
pub(crate) const COMPUTE_OFFLOAD_SLOT_CNT: usize = 2;

/// Per-core concurrency budget reserved for compute offload jobs.
///
/// The single-core semaphore stays `!Send`: permits are acquired on the core and
/// held by the awaiting future, whose drop returns them in FIFO order.
pub(crate) type ComputeSlots = Semaphore;

/// One compute scalar waiting for its blocking-pool handoff.
pub(super) enum PendingJob {
  /// Job already handed to the blocking pool.
  Running {
    /// Replay slot the completed outcome fills.
    slot: usize,
    /// Static target that runs the job.
    ptr: HostScalarPluginFnPtr,
    /// Blocking-pool handle completing with the plugin outcome.
    handle: BlockingHandle<PluginResult<SpiOwnedDatum>>,
    /// Slot lease held while the job runs.
    permit: OwnedSemaphorePermit,
  },
  /// Job waiting for one of the reserved compute slots.
  Queued,
}

/// Per-statement compute offload state shared by provider clones.
#[derive(Default)]
pub(super) struct ComputeOffload {
  /// Nesting depth of retryable expression evaluations.
  eval_depth: u32,
  /// Cursor of the next outcome the running evaluation replays.
  cursor: usize,
  /// Replay start of every enclosing evaluation frame.
  frame_base_li: Vec<usize>,
  /// In-flight job; evaluation stops at the first pending compute scalar.
  pending: Option<PendingJob>,
  /// Recorded outcomes in call order of the running evaluation.
  ready_li: Vec<ReplayEntry>,
  /// Slot lease acquired for a queued job waiting to be submitted.
  reserved_permit: Option<OwnedSemaphorePermit>,
}

impl ComputeOffload {
  /// Marks the start of one retryable evaluation frame.
  pub(super) fn begin_eval(&mut self) {
    if self.eval_depth == 0 {
      self.ready_li.clear();
      self.cursor = 0;
    }
    self.frame_base_li.push(self.cursor);
    self.eval_depth = self.eval_depth.saturating_add(1);
  }

  /// Marks the end of one retryable evaluation frame.
  pub(super) fn finish_eval(&mut self) {
    self.frame_base_li.pop();
    self.eval_depth = self.eval_depth.saturating_sub(1);
    if self.eval_depth == 0 {
      self.pending = None;
      self.ready_li.clear();
      self.cursor = 0;
      self.frame_base_li.clear();
      self.reserved_permit = None;
    }
  }

  /// Rewinds the replay cursor to the start of the current evaluation frame.
  pub(super) fn reset_replay(&mut self) {
    self.cursor = self.frame_base_li.last().copied().unwrap_or(0);
  }

  /// Whether the caller sits inside a retryable evaluation that can await.
  pub(super) fn can_offload(&self) -> bool {
    self.eval_depth > 0
  }

  /// Slot a job submitted right now fills in the replay sequence.
  pub(super) fn replay_slot(&self) -> usize {
    self.cursor
  }

  /// Takes the slot lease reserved by a completed queued wait.
  pub(super) fn take_reserved_permit(&mut self) -> Option<OwnedSemaphorePermit> {
    self.reserved_permit.take()
  }

  /// Stores the slot lease obtained while waiting for a free compute slot.
  pub(super) fn set_reserved_permit(&mut self, permit: OwnedSemaphorePermit) {
    self.reserved_permit = Some(permit);
  }

  /// Consumes the recorded outcome of the next replayed compute call.
  fn take_compute(
    &mut self,
    ptr: HostScalarPluginFnPtr,
  ) -> ReplayLookup<PluginResult<SpiOwnedDatum>> {
    if self.eval_depth == 0 {
      return ReplayLookup::Miss;
    }
    let Some(entry) = self.ready_li.get(self.cursor) else {
      return ReplayLookup::Miss;
    };
    match entry {
      ReplayEntry::Compute {
        ptr: recorded,
        outcome,
      } if fn_addr_eq(*recorded, ptr) => {
        let outcome = outcome.clone();
        self.cursor += 1;
        ReplayLookup::Ready(outcome)
      }
      _ => ReplayLookup::Mismatch,
    }
  }

  /// Consumes the recorded outcome of the next replayed volatile plugin scalar.
  fn take_plugin_volatile(&mut self) -> ReplayLookup<PluginVolatileReply> {
    if self.eval_depth == 0 {
      return ReplayLookup::Miss;
    }
    let Some(entry) = self.ready_li.get(self.cursor) else {
      return ReplayLookup::Miss;
    };
    match entry {
      ReplayEntry::Plugin {
        outcome,
        cursor_delta,
      } => {
        let outcome = outcome.clone();
        let cursor_delta = *cursor_delta;
        self.cursor += 1;
        ReplayLookup::Ready((outcome, cursor_delta))
      }
      _ => ReplayLookup::Mismatch,
    }
  }

  /// Consumes the recorded outcome of the next replayed volatile builtin.
  fn take_builtin_volatile(&mut self, id: FuncId) -> ReplayLookup<OwnedDatum> {
    if self.eval_depth == 0 {
      return ReplayLookup::Miss;
    }
    let Some(entry) = self.ready_li.get(self.cursor) else {
      return ReplayLookup::Miss;
    };
    match entry {
      ReplayEntry::Builtin {
        id: recorded,
        value,
      } if *recorded == id => {
        let value = value.clone();
        self.cursor += 1;
        ReplayLookup::Ready(value)
      }
      _ => ReplayLookup::Mismatch,
    }
  }

  /// Records the outcome and consumed backend replay deltas of one volatile plugin scalar.
  fn record_plugin_volatile(
    &mut self,
    outcome: PluginResult<SpiOwnedDatum>,
    cursor_delta: [usize; 7],
  ) {
    if !self.replay_active() {
      return;
    }
    let slot = self.cursor;
    self.ready_li.truncate(slot);
    self.ready_li.push(ReplayEntry::Plugin {
      outcome,
      cursor_delta,
    });
    self.cursor = slot + 1;
  }

  /// Records the outcome of one volatile builtin for the active frame.
  fn record_builtin_volatile(&mut self, id: FuncId, value: OwnedDatum) {
    if !self.replay_active() {
      return;
    }
    let slot = self.cursor;
    self.ready_li.truncate(slot);
    self.ready_li.push(ReplayEntry::Builtin { id, value });
    self.cursor = slot + 1;
  }

  /// Whether one retryable evaluation frame is active.
  fn replay_active(&self) -> bool {
    self.eval_depth > 0
  }

  /// Records the in-flight job the evaluation must wait for.
  pub(super) fn set_pending(&mut self, job: PendingJob) {
    self.pending = Some(job);
  }

  /// Takes the in-flight job out for awaiting.
  pub(super) fn take_pending(&mut self) -> Option<PendingJob> {
    self.pending.take()
  }

  /// Stores one completed outcome in its replay slot.
  pub(super) fn push_ready(
    &mut self,
    slot: usize,
    ptr: HostScalarPluginFnPtr,
    outcome: PluginResult<SpiOwnedDatum>,
  ) {
    self.ready_li.truncate(slot);
    self.ready_li.push(ReplayEntry::Compute { ptr, outcome });
  }
}

/// Whether a volatile plugin outcome is a cooperative retry signal rather
/// than a produced value.
///
/// `XXS01` (sequence or async stage refill) and `XXA01` (advisory wait) ask the
/// evaluation to wait and re-run the expression. Recording one would hand the
/// same signal back on replay and livelock the statement, so the cursor must
/// stay open and the plugin must be invoked again once the wait completes.
fn is_retry_signal(outcome: &PluginResult<SpiOwnedDatum>) -> bool {
  matches!(outcome, Err(PluginErr::Diag(diag)) if matches!(diag.sqlstate, "XXS01" | "XXA01"))
}

impl<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  A: AdvisoryCall + 'static,
  Q: SequenceRefill + 'static,
> PgExecProvider<B, P, A, Q>
{
  /// Evaluates one compute-intensive scalar, offloading it whenever the
  /// surrounding evaluation can await the off-core result.
  pub(super) fn eval_compute_scalar(
    &self,
    ptr: HostScalarPluginFnPtr,
    arg_li: &[OwnedDatum],
    scope: PluginScope,
  ) -> anydb_exec::Result<OwnedDatum> {
    let (lookup, can_offload, slot) = {
      let mut offload = self.compute_offload.borrow_mut();
      (
        offload.take_compute(ptr),
        offload.can_offload(),
        offload.replay_slot(),
      )
    };
    match lookup {
      ReplayLookup::Ready(outcome) => {
        return finish_spi_result(outcome);
      }
      ReplayLookup::Mismatch => {
        return Err(ExecError::Invalid("compute scalar replay cursor mismatch"));
      }
      ReplayLookup::Miss => {}
    }
    if !can_offload {
      return self.call_compute_inline(ptr, arg_li, scope);
    }
    let permit = {
      let mut offload = self.compute_offload.borrow_mut();
      if let Some(permit) = offload.take_reserved_permit() {
        permit
      } else {
        match self.compute_slots.try_acquire_owned(1) {
          Ok(permit) => permit,
          Err(_) => {
            // Every reserved compute slot is busy: park the statement
            // cooperatively until the semaphore grants a slot.
            offload.set_pending(PendingJob::Queued);
            return Err(ExecError::PluginOffloadPending);
          }
        }
      }
    };
    let owned: Vec<SpiOwnedDatum> = arg_li
      .iter()
      .cloned()
      .map(base_to_spi_datum)
      .collect::<Result<_, _>>()
      .map_err(ExecError::Invalid)?;
    let guc_li = self.compute_guc_snapshot(scope);
    let aborted = self.abort.is_aborted();
    let node_cfg = self.node_plugin_cfg;
    let Ok(handle) = try_spawn_blocking_cancellable(move |cancel| {
      let mut host = ComputeHost::new(scope, OffloadCancelFlag { aborted, cancel }, guc_li)
        .with_node_plugin_cfg(node_cfg);
      let borrowed: Vec<SpiDatum<'_>> = owned.iter().map(SpiOwnedDatum::as_datum).collect();
      ptr(&borrowed, &mut host)
    }) else {
      // Without a blocking pool the call stays correct on the core.
      drop(permit);
      return self.call_compute_inline(ptr, arg_li, scope);
    };
    self
      .compute_offload
      .borrow_mut()
      .set_pending(PendingJob::Running {
        slot,
        ptr,
        handle,
        permit,
      });
    Err(ExecError::PluginOffloadPending)
  }

  /// Runs one compute-intensive scalar directly on the owning core.
  fn call_compute_inline(
    &self,
    ptr: HostScalarPluginFnPtr,
    arg_li: &[OwnedDatum],
    scope: PluginScope,
  ) -> anydb_exec::Result<OwnedDatum> {
    let mut host = ExecPluginHost {
      provider: self,
      scope,
    };
    let outcome = with_borrowed_spi_args(
      &self.numeric_scratch,
      &self.numeric_span_scratch,
      arg_li,
      |borrowed| ptr(borrowed, &mut host),
    );
    finish_spi_result(outcome)
  }

  /// Captures every extension GUC visible to `scope` for an offloaded call.
  fn compute_guc_snapshot(&self, scope: PluginScope) -> GucEntryLi {
    let Some(reg) = &self.plugin_reg else {
      return Vec::new();
    };
    let name_li = reg.borrow().guc_name_li(scope);
    name_li
      .into_iter()
      .filter_map(|name| {
        let value = self.read_guc_in(scope, &name)?;
        Some((name, Box::from(value)))
      })
      .collect()
  }

  /// Snapshots the active session replay cursors across cooperative backends.
  fn replay_cursors(&self) -> [usize; 7] {
    #[cfg(feature = "cron")]
    let cron = session_cursor(&self.cron, |target, key| target.cursor(key));
    #[cfg(not(feature = "cron"))]
    let cron = 0;
    [
      cron,
      session_cursor(&self.mail, |target, key| target.cursor(key)),
      session_cursor(&self.auth, |target, key| target.cursor(key)),
      session_cursor(&self.s3, |target, key| target.cursor(key)),
      session_cursor(&self.tls_cert, |target, key| target.cursor(key)),
      session_cursor(&self.trigger, |target, key| target.cursor(key)),
      session_cursor(&self.dns, |target, key| target.cursor(key)),
    ]
  }

  /// Advances each cooperative backend replay cursor by its recorded delta.
  fn advance_replay_cursors(&self, delta: [usize; 7]) {
    #[cfg(feature = "cron")]
    advance_session(&self.cron, delta[0], |target, key, d| {
      target.advance_cursor(key, d);
    });
    advance_session(&self.mail, delta[1], |target, key, d| {
      target.advance_cursor(key, d);
    });
    advance_session(&self.auth, delta[2], |target, key, d| {
      target.advance_cursor(key, d);
    });
    advance_session(&self.s3, delta[3], |target, key, d| {
      target.advance_cursor(key, d);
    });
    advance_session(&self.tls_cert, delta[4], |target, key, d| {
      target.advance_cursor(key, d);
    });
    advance_session(&self.trigger, delta[5], |target, key, d| {
      target.advance_cursor(key, d);
    });
    advance_session(&self.dns, delta[6], |target, key, d| {
      target.advance_cursor(key, d);
    });
  }

  /// Evaluates one volatile plugin scalar through the shared replay cursor so a
  /// retry observes the original outcome instead of drawing a fresh value.
  pub(super) fn eval_volatile_plugin_scalar(
    &self,
    target: &CachedScalarDispatch,
    arg_li: &[OwnedDatum],
    scope: PluginScope,
  ) -> anydb_exec::Result<OwnedDatum> {
    let (lookup, track_delta) = {
      let mut offload = self.compute_offload.borrow_mut();
      (offload.take_plugin_volatile(), offload.can_offload())
    };
    let outcome = match lookup {
      ReplayLookup::Ready((outcome, delta)) => {
        self.advance_replay_cursors(delta);
        outcome
      }
      ReplayLookup::Mismatch => {
        return Err(ExecError::Invalid("volatile plugin replay cursor mismatch"));
      }
      ReplayLookup::Miss => {
        let before = track_delta.then(|| self.replay_cursors());
        let outcome = with_borrowed_spi_args(
          &self.numeric_scratch,
          &self.numeric_span_scratch,
          arg_li,
          |borrowed| self.invoke_cached_target(target, borrowed, scope),
        );
        // A cooperative retry signal reports that the call has no value yet;
        // replaying it would rewind to the same slot forever, so only settled
        // outcomes enter the cursor.
        if let Some(before) = before
          && !is_retry_signal(&outcome)
        {
          let after = self.replay_cursors();
          let delta = from_fn(|i| after[i].saturating_sub(before[i]));
          self
            .compute_offload
            .borrow_mut()
            .record_plugin_volatile(outcome.clone(), delta);
        }
        outcome
      }
    };
    finish_spi_result(outcome)
  }

  /// Replays one volatile builtin outcome recorded at the current cursor.
  pub(super) fn replay_builtin_value(&self, id: FuncId) -> anydb_exec::Result<Option<OwnedDatum>> {
    match self.compute_offload.borrow_mut().take_builtin_volatile(id) {
      ReplayLookup::Ready(value) => Ok(Some(value)),
      ReplayLookup::Miss => Ok(None),
      ReplayLookup::Mismatch => Err(ExecError::Invalid(
        "volatile builtin replay cursor mismatch",
      )),
    }
  }

  /// Records one volatile builtin outcome for the active replay frame.
  pub(super) fn record_builtin_value(&self, id: FuncId, value: OwnedDatum) {
    self
      .compute_offload
      .borrow_mut()
      .record_builtin_volatile(id, value);
  }
}

fn finish_spi_result(outcome: PluginResult<SpiOwnedDatum>) -> anydb_exec::Result<OwnedDatum> {
  let val = outcome.map_err(plugin_err_to_exec)?;
  spi_to_base_datum(val).map_err(ExecError::Invalid)
}

fn session_cursor<T>(slot: &Option<(T, u64)>, get: impl FnOnce(&T, u64) -> usize) -> usize {
  slot.as_ref().map_or(0, |(target, key)| get(target, *key))
}

fn advance_session<T>(slot: &Option<(T, u64)>, delta: usize, advance: impl FnOnce(&T, u64, usize)) {
  if delta > 0
    && let Some((target, key)) = slot
  {
    advance(target, *key, delta);
  }
}

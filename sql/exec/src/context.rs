//! Per-core execution context: deadlines, cancellation, accounting and portal
//! suspension.

use core::{
  cell::RefCell,
  future::Future,
  marker::PhantomData,
  mem::take,
  pin::Pin,
  task::{Context, Poll},
};
use std::{
  path::PathBuf,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  DatabaseId, MemLevel, MemPressure, MemReservation, MemTracker, OrgId, OwnedDatum, TimeoutBudget,
  TimeoutKind, cpu, next_mem_query_id, now_us,
};
use anydb_expr::{EvalEffect, EvalPolicy};
use anydb_kv::{KvClient, RpcUsage, TiKvClient};
use anydb_plan::opt::DagRuntimeStat;
use anydb_sql_dialect::{
  DialectDiag, DivByZeroMode, NoSysView, OverflowMode, PgDialect, SqlDialect,
};
use hio::{
  Either,
  rt::tuning::SchedGroup,
  sync::{AbortFut, AbortToken},
  time::{Sleep, sleep, sleep_until, timeout_at},
};

use crate::{
  checkpoint::{AmbientState, SyncCheckpoint, tick_due},
  chunk::DataChunk,
  dml::AutoIdCache,
  error::{Error, Result},
  eval::{SysEvalHost, SysViewHostSpi},
  sequence::SequenceState,
};

/// Shared session sequence state of one KV backend.
pub type SequenceStateCell<B> = Rc<RefCell<SequenceState<B>>>;

/// One org-database usage bucket.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UsageDelta {
  /// Monotonic on-CPU microseconds spent in SQL execution.
  pub sql_cpu_us: u64,
  /// TiKV wall-clock CPU microseconds attributed by `ExecDetailsV2`.
  pub tikv_cpu_us: u64,
  /// Keys scanned or written by TiKV.
  pub processed_key_cnt: u64,
  /// Bytes read from TiKV.
  pub processed_byte_cnt: u64,
  /// Bytes written to TiKV.
  pub write_byte_cnt: u64,
}

impl UsageDelta {
  /// Adds another bucket into this one.
  pub fn add(&mut self, other: Self) {
    self.sql_cpu_us = self.sql_cpu_us.saturating_add(other.sql_cpu_us);
    self.tikv_cpu_us = self.tikv_cpu_us.saturating_add(other.tikv_cpu_us);
    self.processed_key_cnt = self
      .processed_key_cnt
      .saturating_add(other.processed_key_cnt);
    self.processed_byte_cnt = self
      .processed_byte_cnt
      .saturating_add(other.processed_byte_cnt);
    self.write_byte_cnt = self.write_byte_cnt.saturating_add(other.write_byte_cnt);
  }

  /// Whether the bucket records no usage.
  pub const fn is_zero(self) -> bool {
    self.sql_cpu_us == 0
      && self.tikv_cpu_us == 0
      && self.processed_key_cnt == 0
      && self.processed_byte_cnt == 0
      && self.write_byte_cnt == 0
  }
}

/// Core-local usage accumulator committed when the transaction ends.
///
/// Sessions normally stay bound to one `(org_id, db_id)`, so this keeps inline
/// scalar slots instead of a per-session heap-allocated map.
#[derive(Debug, Default)]
pub struct UsageAccumulator {
  bound: Option<(OrgId, DatabaseId)>,
  committed: UsageDelta,
  pending: UsageDelta,
  cpu_remainder_ns: u16,
}

impl UsageAccumulator {
  /// Creates an empty accumulator.
  pub fn new() -> Self {
    Self::default()
  }

  /// Keep sub-microsecond work across statements and window flushes.
  pub fn record_sql_cpu_ns(&mut self, ns: u64) {
    let ns = ns.saturating_add(u64::from(self.cpu_remainder_ns));
    self.cpu_remainder_ns = (ns % 1000) as u16;
    self.record_sql_cpu(ns / 1000);
  }

  /// Records one SQL CPU slice.
  pub fn record_sql_cpu(&mut self, elapsed_us: u64) {
    self.pending.sql_cpu_us = self.pending.sql_cpu_us.saturating_add(elapsed_us);
  }

  /// Folds one TiKV response, skipping internal statistics traffic.
  pub fn record_rpc(&mut self, usage: RpcUsage, request_source: Option<&str>) {
    if anydb_kv::is_internal(request_source) {
      return;
    }
    let cpu_us = usage.tikv_cpu_ns / 1_000;
    self.pending.tikv_cpu_us = self.pending.tikv_cpu_us.saturating_add(cpu_us);
    self.pending.processed_key_cnt = self
      .pending
      .processed_key_cnt
      .saturating_add(usage.processed_key_cnt);
    self.pending.processed_byte_cnt = self
      .pending
      .processed_byte_cnt
      .saturating_add(usage.processed_byte_cnt);
    self.pending.write_byte_cnt = self
      .pending
      .write_byte_cnt
      .saturating_add(usage.write_byte_cnt);
  }

  /// Commits the pending slice into the inline org-database slot.
  ///
  /// The caller forwards the returned delta immediately into the core-local
  /// aggregation table, so a rare identity switch resets the inline slot
  /// without allocating a map.
  pub fn commit(&mut self, org: OrgId, db: DatabaseId) -> UsageDelta {
    let delta = take(&mut self.pending);
    if !delta.is_zero() {
      let key = (org, db);
      if self.bound == Some(key) {
        self.committed.add(delta);
      } else {
        self.bound = Some(key);
        self.committed = delta;
      }
    }
    delta
  }

  /// Reads the committed bucket when it matches `(org, db)`.
  pub fn bucket(&self, org: OrgId, db: DatabaseId) -> UsageDelta {
    if self.bound == Some((org, db)) {
      self.committed
    } else {
      UsageDelta::default()
    }
  }

  /// Number of org-database buckets (`0` or `1` inline).
  pub const fn bucket_cnt(&self) -> usize {
    if self.bound.is_some() { 1 } else { 0 }
  }

  /// Uncommitted usage of the current statement.
  pub const fn pending(&self) -> UsageDelta {
    self.pending
  }
}

/// Builds the expression policy encoded by a dialect.
pub const fn dialect_policy<D: SqlDialect>() -> EvalPolicy {
  EvalPolicy {
    empty_str_is_null: D::EMPTY_STR_IS_NULL,
    concat_null_propagates: D::CONCAT_NULL_PROPAGATES,
    concat_fn_null_propagates: D::CONCAT_FN_NULL_PROPAGATES,
    div_by_zero_null: matches!(D::DIV_BY_ZERO, DivByZeroMode::NullWarning),
    overflow_saturate: matches!(D::OVERFLOW_MODE, OverflowMode::SaturateWarning),
  }
}

/// Pull-time state shared by every executor of one statement.
///
/// The backend defaults to [`TiKvClient`] so the protocol engines keep their
/// existing spelling, while a test or an embedded deployment can bind the
/// whole pipeline to another [`KvClient`] without a virtual call.
pub struct ExecContext<D: SqlDialect, P: SysViewHostSpi, B: KvClient = TiKvClient> {
  /// Deadlines of the running statement, transaction and lock wait.
  pub budget: TimeoutBudget,
  /// Cooperative cancellation source of the session.
  pub abort: Option<AbortToken>,
  /// Scheduling weight class of this statement.
  pub group: SchedGroup,
  /// Memory budget of one operator, in bytes.
  pub work_mem: usize,
  /// Org whose usage this statement accrues.
  pub org_id: OrgId,
  /// Database whose usage this statement accrues.
  pub db_id: DatabaseId,
  /// Core-local usage accumulator.
  pub usage: UsageAccumulator,
  /// Rows the extended-protocol portal may still emit.
  pub max_row: Option<usize>,
  /// Rows already emitted through the portal.
  pub emitted_row: usize,
  /// Whether the portal stopped because `max_row` was reached.
  pub suspended: bool,
  /// Rows produced but not yet exposed by a suspended portal.
  pub portal_buffer: Option<DataChunk>,
  /// Values captured by the latest `RETURNING ... INTO` statement.
  pub returning_into_val: Option<Vec<OwnedDatum>>,
  /// Wall-clock timestamp fixed for the whole statement, in microseconds.
  pub now_micro: i64,
  /// Directory spill files are written to; `None` keeps every run in memory.
  pub spill_dir: Option<PathBuf>,
  /// Memory budget that triggers spilling; zero falls back to `work_mem`.
  pub spill_work_mem: usize,
  /// Statement-level hierarchical memory quota tracker (`Core` -> `Query` -> `Operator`).
  pub query_tracker: MemTracker,
  /// Optional cross-core scheduler client shared by analytic operators.
  pub parallel: Option<Rc<crate::parallel::ParallelClient>>,
  /// Shared sink for the TiKV DAG runtime counters of the last execution.
  pub dag_stat: Option<Rc<RefCell<DagRuntimeStat>>>,
  /// Dialect expression policy resolved from the compile-time constants.
  policy: EvalPolicy,
  /// Optional system-view host for system functions and `::regclass`.
  pub sys_host: Option<Rc<SysEvalHost<P>>>,
  /// Session collector for deferred `pg_notify` and `pg_sleep` effects.
  pub effect: Option<Rc<RefCell<EvalEffect>>>,
  /// Sequence values shared by consecutive statements of one session.
  pub sequence_state: Option<SequenceStateCell<B>>,
  /// Distributed identifier allocator shared with the enclosing engine.
  pub auto_id: Option<Rc<AutoIdCache<B>>>,
  /// Compile-time dialect marker.
  _dialect: PhantomData<D>,
  /// Execution-scoped checkpoint published to nested synchronous loops.
  ambient: Rc<AmbientState>,
}

impl ExecContext<PgDialect, NoSysView> {
  /// Builds a PostgreSQL context with no deadline and OLTP scheduling.
  pub fn new(budget: TimeoutBudget) -> Self {
    Self::new_in(budget)
  }
}

impl<D: SqlDialect, P: SysViewHostSpi, B: KvClient> ExecContext<D, P, B> {
  /// Builds a context for an explicit dialect and provider.
  pub fn new_in(budget: TimeoutBudget) -> Self {
    let ambient = AmbientState::new(budget, None);
    let org = cpu::current_org();
    let org_id = org.unwrap_or(OrgId::new(0));
    let group = org.and_then(cpu::org_sched_group).unwrap_or_default();
    Self {
      budget,
      abort: None,
      group,
      work_mem: 64 * 1024 * 1024,
      org_id,
      db_id: DatabaseId::new(0),
      usage: UsageAccumulator::new(),
      max_row: None,
      emitted_row: 0,
      suspended: false,
      portal_buffer: None,
      returning_into_val: None,
      now_micro: now_us(),
      spill_dir: None,
      spill_work_mem: 0,
      query_tracker: MemTracker::new(MemLevel::Query, usize::MAX),
      parallel: None,
      dag_stat: None,
      policy: dialect_policy::<D>(),
      sys_host: None,
      effect: None,
      sequence_state: None,
      auto_id: None,
      _dialect: PhantomData,
      ambient,
    }
  }

  /// Attaches the system-view host that evaluates system functions.
  #[must_use]
  pub fn with_sys_host(mut self, host: Rc<SysEvalHost<P>>) -> Self {
    host.set_budget(self.budget);
    self.sys_host = Some(host);
    self
  }

  /// Takes the values captured by the last `RETURNING ... INTO` statement.
  #[must_use]
  pub fn take_returning_into(&mut self) -> Option<Vec<OwnedDatum>> {
    self.returning_into_val.take()
  }

  /// Attaches the session effect collector of the running statement.
  #[must_use]
  pub fn with_effect(mut self, effect: Rc<RefCell<EvalEffect>>) -> Self {
    self.effect = Some(effect);
    self
  }

  /// Attaches the session sequence state shared across statements.
  #[must_use]
  pub fn with_sequence_state(mut self, state: SequenceStateCell<B>) -> Self {
    self.sequence_state = Some(state);
    self
  }

  /// Session sequence state of this context, if any.
  #[inline]
  pub fn sequence_state(&self) -> Option<&SequenceStateCell<B>> {
    self.sequence_state.as_ref()
  }

  /// Attaches the distributed identifier allocator of the enclosing engine.
  #[must_use]
  pub fn with_auto_id(mut self, auto_id: Rc<AutoIdCache<B>>) -> Self {
    self.auto_id = Some(auto_id);
    self
  }

  /// Bound session effect collector.
  #[inline]
  pub fn effect(&self) -> Option<&RefCell<EvalEffect>> {
    self.effect.as_deref()
  }

  /// Dialect expression policy of this context.
  #[inline]
  pub const fn policy(&self) -> EvalPolicy {
    self.policy
  }

  /// Maps one engine-neutral failure through the dialect diagnostic policy.
  pub fn map_base_error(err: &anydb_base::Error) -> DialectDiag {
    D::map_error(err)
  }

  /// Attaches a cancellation token.
  pub fn with_abort(mut self, abort: AbortToken) -> Self {
    self.abort = Some(abort);
    self.sync_ambient();
    self
  }

  /// Attaches the cross-core scheduler client of the owning SQL worker.
  #[must_use]
  pub fn with_parallel(mut self, client: Rc<crate::parallel::ParallelClient>) -> Self {
    self.parallel = Some(client);
    self
  }

  /// Borrows the attached cross-core scheduler client, when available.
  #[inline]
  pub fn parallel_client(&self) -> Option<&Rc<crate::parallel::ParallelClient>> {
    self.parallel.as_ref()
  }

  /// Selects the scheduling weight class.
  pub const fn with_group(mut self, group: SchedGroup) -> Self {
    self.group = group;
    self
  }

  /// Replaces the per-operator memory budget.
  pub const fn with_work_mem(mut self, work_mem: usize) -> Self {
    self.work_mem = work_mem;
    self
  }

  /// Sets the directory external operators spill into.
  pub fn with_spill_dir(mut self, spill_dir: PathBuf) -> Self {
    self.spill_dir = Some(spill_dir);
    self
  }

  /// Sets the spill threshold; zero falls back to [`Self::work_mem`].
  pub const fn with_spill_work_mem(mut self, spill_work_mem: usize) -> Self {
    self.spill_work_mem = spill_work_mem;
    self
  }

  /// Attaches a query-level hierarchical [`MemTracker`].
  #[must_use]
  pub fn with_query_tracker(mut self, tracker: MemTracker) -> Self {
    self.query_tracker = tracker;
    self
  }

  /// Creates an operator-level child tracker bounded by `limit`.
  #[must_use]
  pub fn operator_tracker(&self, limit: usize) -> MemTracker {
    self.query_tracker.child_operator(limit)
  }

  /// Highest memory pressure across this query and its ancestors.
  #[inline]
  #[must_use]
  pub fn mem_pressure(&self) -> MemPressure {
    self.query_tracker.pressure()
  }

  /// Reserves `bytes` from the query tracker, returning `WorkMemExceeded` (`53200`) on overflow.
  pub fn reserve_mem(&self, bytes: usize) -> Result<MemReservation> {
    self
      .query_tracker
      .try_reserve(bytes)
      .map_err(|_| Error::WorkMemExceeded)
  }

  /// Attempts to charge `bytes` on the query tracker without an RAII guard.
  pub fn try_consume_mem(&self, bytes: usize) -> Result<MemPressure> {
    self
      .query_tracker
      .try_consume(bytes)
      .map_err(|_| Error::WorkMemExceeded)
  }

  /// Releases `bytes` charged via [`Self::try_consume_mem`].
  #[inline]
  pub fn release_mem(&self, bytes: usize) {
    self.query_tracker.release(bytes);
  }

  /// Allocates a standalone query tracker capped at `limit`.
  #[must_use]
  pub fn fresh_query_tracker(limit: usize) -> MemTracker {
    MemTracker::new(MemLevel::Query, limit)
  }

  /// Allocates a query tracker registered on `core` with a unique query id.
  #[must_use]
  pub fn core_query_tracker(core: &MemTracker, limit: usize) -> MemTracker {
    core.child_query(next_mem_query_id(), limit)
  }

  /// Attaches the shared DAG runtime counter sink.
  pub fn with_dag_stat(mut self, dag_stat: Rc<RefCell<DagRuntimeStat>>) -> Self {
    self.dag_stat = Some(dag_stat);
    self
  }

  /// Effective spill threshold.
  #[inline]
  pub const fn spill_budget(&self) -> usize {
    if self.spill_work_mem == 0 {
      self.work_mem
    } else {
      self.spill_work_mem
    }
  }

  /// Binds the billing identity and the organization scheduling group.
  pub fn with_identity(mut self, org: OrgId, db: DatabaseId) -> Self {
    self.org_id = org;
    self.db_id = db;
    if let Some(group) = cpu::org_sched_group(org) {
      self.group = group;
    }
    self
  }

  /// Publishes the current abort, CPU and deadline state to synchronous loops.
  pub fn sync_ambient(&self) {
    if let Some(host) = &self.sys_host {
      host.set_budget(self.budget);
    }
    self.ambient.update(self.budget, self.abort.clone());
  }

  /// Handle used to publish this context for each synchronous poll segment.
  pub(crate) fn ambient_state(&self) -> Rc<AmbientState> {
    Rc::clone(&self.ambient)
  }

  /// Enables portal suspension at `max_row`.
  pub const fn with_max_row(mut self, max_row: Option<usize>) -> Self {
    self.max_row = max_row;
    self
  }

  /// Synchronous checkpoint for inner loops that cannot await.
  pub fn checkpoint_sync(&self) -> Result<()> {
    self.sync_ambient();
    if self.query_tracker.is_canceled() {
      return Err(Error::WorkMemExceeded);
    }
    SyncCheckpoint::new(self.budget, self.abort.clone()).check()
  }

  /// Runs the synchronous checkpoint every bounded loop iteration.
  #[inline]
  pub fn tick(&self, step: usize) -> Result<()> {
    if tick_due(step) {
      self.checkpoint_sync()
    } else {
      Ok(())
    }
  }

  /// Cooperative checkpoint before every batch or storage await.
  ///
  /// Cancellation wins over an expired deadline, matching PostgreSQL's
  /// `CancelRequest` handling, and a preemption slice boundary yields exactly
  /// once so a large query cannot starve its core.
  pub async fn checkpoint(&mut self) -> Result<()> {
    self.checkpoint_sync()?;
    if self.org_id.get() != 0 {
      let pause = cpu::org_pause(self.org_id);
      if pause != 0 {
        sleep(Duration::from_nanos(pause)).await;
      }
    }
    if hio::need_preempt() {
      hio::maybe_yield().await;
    }
    Ok(())
  }

  /// Races one future against the abort token.
  pub async fn race_abort<F: Future>(&self, fut: F) -> Result<F::Output> {
    match &self.abort {
      Some(token) => match hio::select(token.aborted(), fut).await {
        Either::Left(()) => Err(Error::Canceled),
        Either::Right(value) => Ok(value),
      },
      None => Ok(fut.await),
    }
  }

  /// Wraps one storage wait in the effective deadline.
  pub async fn race_deadline<F: Future>(&mut self, fut: F) -> Result<F::Output> {
    let Some(deadline) = self.budget.effective_deadline() else {
      return Ok(fut.await);
    };
    match timeout_at(deadline, fut).await {
      Ok(value) => Ok(value),
      Err(_) => Err(Error::Timeout(self.timeout_kind())),
    }
  }

  /// Races one storage wait against both cancellation and the deadline.
  ///
  /// Every TiKV, KV and lock-wait await goes through this entry so a
  /// `CancelRequest` interrupts the RPC instead of waiting for the round trip.
  ///
  /// In debug builds the returned future is boxed so large storage futures
  /// stay off the caller's stack; [`Self::race_inner`] uses a single-slot
  /// [`RaceFut`] state machine storing only one copy of `fut`.
  #[cfg(debug_assertions)]
  #[inline(never)]
  pub fn race<'a, F>(&'a mut self, fut: F) -> Pin<Box<impl Future<Output = Result<F::Output>> + 'a>>
  where
    F: Future + 'a,
    F::Output: 'a,
  {
    Box::pin(Self::race_inner(self.budget, self.abort.as_ref(), fut))
  }

  /// Release builds keep the single-slot [`RaceFut`] state machine in the
  /// caller frame without a nested `async` or `hio::select` wrapper.
  #[cfg(not(debug_assertions))]
  pub fn race<'a, F>(&'a mut self, fut: F) -> impl Future<Output = Result<F::Output>> + 'a
  where
    F: Future + 'a,
  {
    Self::race_inner(self.budget, self.abort.as_ref(), fut)
  }

  /// Timeout family that owns the current failure.
  pub fn timeout_kind(&self) -> TimeoutKind {
    self
      .budget
      .expired_kind(Instant::now())
      .unwrap_or(TimeoutKind::Statement)
  }

  /// Applies extended-protocol `max_row` to one input batch.
  ///
  /// Returns the rows the portal may expose and whether the portal suspended.
  pub fn apply_portal(&mut self, mut chunk: DataChunk) -> Result<(DataChunk, bool)> {
    let Some(max_row) = self.max_row else {
      self.emitted_row = self.emitted_row.saturating_add(chunk.row_len());
      return Ok((chunk, false));
    };
    if self.suspended {
      // Keep rows produced while the portal is suspended instead of dropping
      // them; `pull_portal` resumes by draining this buffer first.
      match self.portal_buffer.as_mut() {
        Some(buffer) => buffer.append(&chunk)?,
        None => self.portal_buffer = Some(chunk),
      }
      let col_ty = self
        .portal_buffer
        .as_ref()
        .map_or_else(Vec::new, |buffer| buffer.col_ty().to_vec());
      return Ok((DataChunk::new(col_ty), true));
    }
    let remaining = max_row.saturating_sub(self.emitted_row);
    if chunk.row_len() > remaining {
      let head = chunk.split_off_front(remaining)?;
      self.portal_buffer = Some(chunk);
      self.emitted_row = self.emitted_row.saturating_add(remaining);
      self.suspended = true;
      let col_ty = self
        .portal_buffer
        .as_ref()
        .map_or_else(Vec::new, |buffer| buffer.col_ty().to_vec());
      return Ok((head.unwrap_or_else(|| DataChunk::new(col_ty)), true));
    }
    self.emitted_row = self.emitted_row.saturating_add(chunk.row_len());
    Ok((chunk, false))
  }

  /// Resumes a suspended portal with a fresh row allowance.
  pub const fn resume(&mut self, max_row: Option<usize>) {
    self.max_row = max_row;
    self.emitted_row = 0;
    self.suspended = false;
  }

  /// Takes rows buffered by a previous portal truncation.
  pub fn take_portal_buffer(&mut self) -> Option<DataChunk> {
    self.portal_buffer.take()
  }

  fn race_inner<'a, F: Future + 'a>(
    budget: TimeoutBudget,
    abort: Option<&'a AbortToken>,
    fut: F,
  ) -> RaceFut<'a, F> {
    let now = Instant::now();
    let deadline = budget.effective_deadline();
    let precheck_err = if abort.is_some_and(AbortToken::is_aborted) {
      Some(Error::Canceled)
    } else {
      budget.expired_kind(now).map(Error::Timeout)
    };
    let (timer, abort_fut) = if precheck_err.is_none() {
      (deadline.map(sleep_until), abort.map(AbortToken::aborted))
    } else {
      (None, None)
    };
    RaceFut {
      fut,
      budget,
      deadline,
      timer,
      abort: abort_fut,
      precheck_err,
    }
  }
}

/// Single-slot future racing `fut` against cooperative abort and deadlines.
///
/// Storing a single `fut: F` directly avoids duplicating `F` across nested
/// `async move`, `timeout_at`, and `hio::select` state machines.
struct RaceFut<'a, F> {
  fut: F,
  budget: TimeoutBudget,
  deadline: Option<Instant>,
  timer: Option<Sleep>,
  abort: Option<AbortFut<'a>>,
  precheck_err: Option<Error>,
}

impl<F: Future> Future for RaceFut<'_, F> {
  type Output = Result<F::Output>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: Structural pin projection; `fut`, `timer`, and `abort` stay
    // pinned in place for the lifetime of `self`.
    let me = unsafe { self.get_unchecked_mut() };
    if let Some(err) = me.precheck_err.take() {
      return Poll::Ready(Err(err));
    }
    if let Some(abort) = me.abort.as_mut() {
      // SAFETY: `abort` stays pinned inside `me.abort` and is never replaced.
      if unsafe { Pin::new_unchecked(abort) }.poll(cx).is_ready() {
        return Poll::Ready(Err(Error::Canceled));
      }
    }
    // SAFETY: `me.fut` stays pinned for the lifetime of `self`.
    if let Poll::Ready(out) = unsafe { Pin::new_unchecked(&mut me.fut) }.poll(cx) {
      return Poll::Ready(Ok(out));
    }
    if let Some(timer) = me.timer.as_mut() {
      // SAFETY: `timer` stays pinned inside `me.timer` and is never replaced.
      if unsafe { Pin::new_unchecked(timer) }.poll(cx).is_ready() {
        let kind = me
          .budget
          .expired_kind(Instant::now())
          .or_else(|| {
            me.deadline
              .and_then(|deadline| me.budget.expired_kind(deadline))
          })
          .unwrap_or(TimeoutKind::Statement);
        return Poll::Ready(Err(Error::Timeout(kind)));
      }
    }
    Poll::Pending
  }
}

/// Publishes one execution context for the synchronous segment of one poll.
///
/// The ambient slot is removed whenever the inner future returns, including
/// `Poll::Pending`, so a suspended future never leaves its thread-local slot
/// visible to sibling sessions scheduled on the same core. The next poll
/// republishes the slot before resuming the inner future.
pub(crate) struct AmbientFuture<F> {
  state: Rc<AmbientState>,
  inner: F,
}

impl<F> AmbientFuture<F> {
  /// Wraps `inner` so each poll publishes `state`.
  pub(crate) fn new(state: Rc<AmbientState>, inner: F) -> Self {
    Self { state, inner }
  }
}

impl<F: Future> Future for AmbientFuture<F> {
  type Output = F::Output;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
    // SAFETY: `inner` is only polled in place and is never moved out of `Self`.
    let this = unsafe { self.get_unchecked_mut() };
    let scope = this.state.publish();
    // SAFETY: The inner field stays pinned for the whole poll call.
    let outcome = unsafe { Pin::new_unchecked(&mut this.inner) }.poll(cx);
    drop(scope);
    outcome
  }
}

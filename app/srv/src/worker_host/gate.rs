//! Per-core host operation accounting, tenant/engine gating, and static placeholders.

use core::cell::Cell;
use std::rc::Rc;

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjMeta;
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};
use anydb_spi_worker::{
  BindingScope, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt, ObjListRes, ObjPutOpt, SqlHost, SqlMeta,
  SqlRes, SqlStmt, SqlTx, ValkeyCmd, ValkeyHost, ValkeyValue, WorkerErr, WorkerResult,
};
use anydb_tenant::{Error as TenantErr, TenantPlane};

/// Per-core active async host operation gate used for graceful worker drain.
#[derive(Default)]
pub struct HostOpGate {
  active_cnt: Cell<usize>,
  commit_unknown: Cell<bool>,
  idle: hio_sync::Notify,
}

impl HostOpGate {
  /// Returns the number of currently active host operations.
  #[inline]
  pub(crate) fn active_cnt(&self) -> usize {
    self.active_cnt.get()
  }

  /// Records that a cancelled invocation abandoned an in-flight commit, so the
  /// next invocation report cannot replay it blindly.
  #[inline]
  pub(crate) fn mark_commit_unknown(&self) {
    self.commit_unknown.set(true);
  }

  /// Returns whether a cancelled invocation abandoned an in-flight commit on
  /// this gate, clearing the mark so it is reported only once.
  #[inline]
  pub(crate) fn take_commit_unknown(&self) -> bool {
    self.commit_unknown.replace(false)
  }

  /// Waits until every active host operation on this gate has completed.
  pub(crate) async fn wait_idle(&self) {
    while self.active_cnt.get() > 0 {
      self.idle.notified().await;
    }
  }
}

/// RAII guard incrementing [`HostOpGate::active_cnt`] for one async host call.
pub(crate) struct HostOpGuard(Rc<HostOpGate>);

impl HostOpGuard {
  /// Enters the host operation gate until the returned guard is dropped.
  pub(crate) fn enter(gate: &Rc<HostOpGate>) -> Self {
    gate.active_cnt.set(gate.active_cnt.get().saturating_add(1));
    Self(Rc::clone(gate))
  }
}

impl Drop for HostOpGuard {
  fn drop(&mut self) {
    let left = self.0.active_cnt.get().saturating_sub(1);
    self.0.active_cnt.set(left);
    if left == 0 {
      self.0.idle.notify_one();
    }
  }
}

const ENGINE_SLOT_CNT: usize = 8;

fn engine_slot(engine: EngineId) -> usize {
  match engine {
    EngineId::PG => 0,
    EngineId::S3 => 1,
    EngineId::VALKEY => 2,
    EngineId::CRON => 3,
    EngineId::MAIL => 4,
    EngineId::DNS => 5,
    EngineId::WORKER => 6,
    _ => 7,
  }
}

fn read_only_error(engine: EngineId, binding: &str) -> WorkerErr {
  if engine == EngineId::S3 {
    WorkerErr::Obj(format!("bucket binding `{binding}` is read-only").into())
  } else {
    WorkerErr::Db(format!("binding `{binding}` is read-only").into())
  }
}

fn gate_blocked_error(engine: EngineId, tenant_id: TenantId) -> WorkerErr {
  let msg = format!(
    "tenant {tenant_id} blocked for engine {}",
    engine.as_str().unwrap_or("<none>")
  );
  if engine == EngineId::S3 {
    WorkerErr::Obj(msg.into())
  } else {
    WorkerErr::Db(msg.into())
  }
}

/// Scoped execution lease holding a live [`HostOpGuard`], resolved tenant/engine policy,
/// causal trigger context, and per-engine metering helpers.
pub struct CommitTicket {
  _guard: HostOpGuard,
  tenant_id: TenantId,
  engine: EngineId,
  trigger_ctx: TriggerCtx,
  trigger_ts: u64,
}

impl CommitTicket {
  /// Returns the target tenant identifier covered by this lease.
  #[inline]
  #[must_use]
  pub const fn tenant_id(&self) -> TenantId {
    self.tenant_id
  }

  /// Returns the engine identifier covered by this lease.
  #[inline]
  #[must_use]
  pub const fn engine(&self) -> EngineId {
    self.engine
  }

  /// Returns the causal trigger context active when this lease was opened.
  #[inline]
  #[must_use]
  pub const fn trigger_ctx(&self) -> TriggerCtx {
    self.trigger_ctx
  }

  /// Returns the logical trigger timestamp in milliseconds when this lease was opened.
  #[inline]
  #[must_use]
  pub const fn trigger_ts(&self) -> u64 {
    self.trigger_ts
  }

  /// Records executed operations and payload bytes onto `gate` for this ticket's engine.
  #[inline]
  pub fn meter<B: KvStore + Clone + 'static>(
    &self,
    gate: &ScopedBindingGate<B>,
    ops: u64,
    bytes: u64,
  ) {
    gate.record_usage(self.engine, ops, bytes);
  }
}

/// Per-core `!Send` binding gate unifying [`HostOpGate`], [`TenantPlane`] freeze and
/// engine-mask checks, `read_only` write enforcement, causal [`TriggerCtx`] propagation,
/// and per-[`EngineId`] usage accounting.
pub struct ScopedBindingGate<B: KvStore + Clone + 'static> {
  plane: Rc<TenantPlane<B>>,
  op_gate: Rc<HostOpGate>,
  active_tenant: Cell<u64>,
  trigger_ctx: Cell<TriggerCtx>,
  trigger_ts: Cell<u64>,
  op_cnt_by_engine: Cell<[u64; ENGINE_SLOT_CNT]>,
  byte_cnt_by_engine: Cell<[u64; ENGINE_SLOT_CNT]>,
}

impl<B: KvStore + Clone + 'static> ScopedBindingGate<B> {
  /// Creates a per-core binding gate wrapping `plane` and `op_gate`.
  #[must_use]
  pub fn new(plane: Rc<TenantPlane<B>>, op_gate: Rc<HostOpGate>) -> Self {
    Self {
      plane,
      op_gate,
      active_tenant: Cell::new(0),
      trigger_ctx: Cell::new(TriggerCtx::new(0)),
      trigger_ts: Cell::new(0),
      op_cnt_by_engine: Cell::new([0; ENGINE_SLOT_CNT]),
      byte_cnt_by_engine: Cell::new([0; ENGINE_SLOT_CNT]),
    }
  }

  /// Borrows the underlying per-core tenant control plane.
  #[inline]
  #[must_use]
  pub fn plane(&self) -> &Rc<TenantPlane<B>> {
    &self.plane
  }

  /// Borrows the shared host operation drain gate.
  #[inline]
  #[must_use]
  pub fn op_gate(&self) -> &Rc<HostOpGate> {
    &self.op_gate
  }

  /// Records the active bundle tenant identifier for the current deployment.
  #[inline]
  pub fn set_active_tenant(&self, tenant_id: TenantId) {
    self.active_tenant.set(tenant_id.get());
  }

  /// Returns the currently active raw tenant identifier (`0` if unset).
  #[inline]
  #[must_use]
  pub fn active_tenant_raw(&self) -> u64 {
    self.active_tenant.get()
  }

  /// Sets the active invocation's causal [`TriggerCtx`] and millisecond timestamp.
  #[inline]
  pub fn set_trigger_ctx(&self, ctx: TriggerCtx, ts_ms: u64) {
    self.trigger_ctx.set(ctx);
    self.trigger_ts.set(ts_ms);
  }

  /// Returns the active invocation's causal [`TriggerCtx`].
  #[inline]
  #[must_use]
  pub fn trigger_ctx(&self) -> TriggerCtx {
    self.trigger_ctx.get()
  }

  /// Returns the active invocation's logical millisecond timestamp.
  #[inline]
  #[must_use]
  pub fn trigger_ts(&self) -> u64 {
    self.trigger_ts.get()
  }

  /// Acquires an operation drain guard directly when caller-side policy was pre-checked.
  #[inline]
  #[must_use]
  pub(crate) fn enter_op(&self) -> HostOpGuard {
    HostOpGuard::enter(&self.op_gate)
  }

  /// Validates `read_only` write restrictions and tenant/engine gate policy, then acquires
  /// a drain guard and returns a [`CommitTicket`].
  pub async fn enter_scope(
    &self,
    scope: &BindingScope,
    engine: EngineId,
    is_write: bool,
  ) -> WorkerResult<CommitTicket> {
    if is_write && scope.read_only {
      return Err(read_only_error(engine, &scope.binding));
    }
    let guard = HostOpGuard::enter(&self.op_gate);
    self.check_tenant_engine(scope.tenant_id, engine).await?;
    Ok(CommitTicket {
      _guard: guard,
      tenant_id: scope.tenant_id,
      engine,
      trigger_ctx: self.trigger_ctx.get(),
      trigger_ts: self.trigger_ts.get(),
    })
  }

  /// Checks tenant suspension, quota exhaustion, and engine mask bit for `engine`.
  pub async fn check_tenant_engine(
    &self,
    tenant_id: TenantId,
    engine: EngineId,
  ) -> WorkerResult<()> {
    if let Some(gate) = self.plane.cached_gate_if_present(tenant_id) {
      if gate.blocks_engine(engine) {
        return Err(gate_blocked_error(engine, tenant_id));
      }
      return Ok(());
    }
    match self.plane.load_gate(tenant_id).await {
      Ok(gate) => {
        if gate.blocks_engine(engine) {
          return Err(gate_blocked_error(engine, tenant_id));
        }
        Ok(())
      }
      Err(TenantErr::NotFound) => Ok(()),
      Err(err) => Err(WorkerErr::Db(err.to_string().into())),
    }
  }

  /// Records executed operations and bytes into the per-engine counters.
  #[inline]
  pub fn record_usage(&self, engine: EngineId, ops: u64, bytes: u64) {
    let slot = engine_slot(engine);
    let mut op_arr = self.op_cnt_by_engine.get();
    op_arr[slot] = op_arr[slot].saturating_add(ops);
    self.op_cnt_by_engine.set(op_arr);
    let mut byte_arr = self.byte_cnt_by_engine.get();
    byte_arr[slot] = byte_arr[slot].saturating_add(bytes);
    self.byte_cnt_by_engine.set(byte_arr);
  }

  /// Returns accumulated `(ops, bytes)` recorded for `engine` on this gate.
  #[inline]
  #[must_use]
  pub fn usage_totals(&self, engine: EngineId) -> (u64, u64) {
    let slot = engine_slot(engine);
    (
      self.op_cnt_by_engine.get()[slot],
      self.byte_cnt_by_engine.get()[slot],
    )
  }

  /// Marks that a cancelled invocation abandoned an in-flight commit on this gate.
  #[inline]
  pub fn mark_commit_unknown(&self) {
    self.op_gate.mark_commit_unknown();
  }
}

/// Placeholder SQL transaction returned when `role-sql` is disabled.
pub struct NoSqlTx;

pub(super) fn no_sql<T>() -> WorkerResult<T> {
  Err(WorkerErr::Db(Box::from("sql binding requires role-sql")))
}

impl SqlTx for NoSqlTx {
  async fn query_all(&mut self, _: &SqlStmt) -> WorkerResult<SqlRes> {
    no_sql()
  }

  async fn exec(&mut self, _: &SqlStmt) -> WorkerResult<SqlMeta> {
    no_sql()
  }

  async fn commit(self) -> WorkerResult<()> {
    no_sql()
  }

  async fn rollback(self) -> WorkerResult<()> {
    no_sql()
  }
}

/// Placeholder SQL host returned when `role-sql` is disabled.
pub struct NoSqlHost;

impl SqlHost for NoSqlHost {
  type Tx = NoSqlTx;

  async fn query_all(&self, _: &SqlStmt) -> WorkerResult<SqlRes> {
    no_sql()
  }

  async fn exec(&self, _: &SqlStmt) -> WorkerResult<SqlMeta> {
    no_sql()
  }

  async fn batch(&self, _: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
    no_sql()
  }

  async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
    no_sql()
  }
}

/// Placeholder Valkey host returned when `role-sql` is disabled or no binding is registered.
pub struct NoValkeyHost;

fn no_valkey<T>() -> WorkerResult<T> {
  Err(WorkerErr::Db(Box::from("valkey binding requires role-sql")))
}

impl ValkeyHost for NoValkeyHost {
  async fn valkey_exec(&self, _: &str, _: &ValkeyCmd) -> WorkerResult<ValkeyValue> {
    no_valkey()
  }

  async fn valkey_pipeline(&self, _: &str, _: &[ValkeyCmd]) -> WorkerResult<Vec<ValkeyValue>> {
    no_valkey()
  }
}

/// Placeholder object host returned when a bucket capability is unavailable.
pub struct NoObjHost;

fn no_obj<T>() -> WorkerResult<T> {
  Err(WorkerErr::Obj(Box::from("object binding unavailable")))
}

impl ObjHost for NoObjHost {
  async fn head(&self, _: &str) -> WorkerResult<Option<ObjMeta>> {
    no_obj()
  }

  async fn get(&self, _: &str, _: ObjGetOpt) -> WorkerResult<ObjGetRes> {
    no_obj()
  }

  async fn put(&self, _: &str, _: &[u8], _: ObjPutOpt) -> WorkerResult<Option<ObjMeta>> {
    no_obj()
  }

  async fn delete_batch(&self, _: &[&str]) -> WorkerResult<usize> {
    no_obj()
  }

  async fn list(&self, _: ObjListOpt) -> WorkerResult<ObjListRes> {
    no_obj()
  }
}

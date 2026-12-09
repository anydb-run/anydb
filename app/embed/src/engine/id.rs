//! Durable identifier and sequence allocation.
//!
//! The wall-clock milliseconds passed to `SysIdAllocator` and `AutoIdCache`
//! are coarse refill hints only. Durable ordering, CAS arbitration and lease
//! expiry come from PD TSO timestamps, never from the caller's wall clock.

use anydb_catalog::{AdvisoryKind, AdvisoryLockId, LockMode, LockReq};
use anydb_ddl::Error as DdlError;
use anydb_sysview::{AdvisoryCall, AdvisoryKey, Error as SysviewError};
use hio::Either;

use super::*;

impl EngineCtx {
  /// Highest invalidation epoch observed across resident databases.
  pub(crate) fn max_db_epoch(&self) -> u64 {
    self
      .db_state
      .borrow()
      .values()
      .map(|state| state.epoch)
      .max()
      .unwrap_or(0)
  }

  /// Shared online DDL executor of this core, created on first use.
  ///
  /// Every executor carries a process-unique durable DDL shard lease owner, so
  /// reusing one executor lets consecutive statements renew the same lease
  /// instead of colliding with the still-live lease of the previous one.
  ///
  /// # Errors
  ///
  /// Returns the executor configuration failure.
  pub(crate) fn ddl_executor(&self) -> anydb_ddl::Result<Rc<DdlExecutor<KvBackend>>> {
    if let Some(executor) = self.ddl_exec.borrow().clone() {
      return Ok(executor);
    }
    let executor = Rc::new(DdlExecutor::new(
      self
        .try_kv_backend()
        .map_err(|_| DdlError::Unsupported("no TiKV client is attached to this engine"))?,
      DEFAULT_DDL_SHARD_CNT,
      self.max_db_epoch(),
    )?);
    *self.ddl_exec.borrow_mut() = Some(Rc::clone(&executor));
    Ok(executor)
  }

  /// Allocates one distributed user schema identifier (never colliding with `public`).
  pub async fn alloc_schema_id(&self, budget: TimeoutBudget) -> Result<SchemaId> {
    let now = now_ms();
    loop {
      let id = self
        .sys_id
        .next_schema_id(now, budget)
        .await
        .map_err(Error::AutoId)?;
      if id != DEFAULT_SCHEMA_ID {
        return Ok(id);
      }
    }
  }

  /// Allocates one distributed view identifier inside `(tenant_id, db_id)`.
  pub async fn alloc_view_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<u32> {
    let raw = self
      .sys_id
      .next_view_id(tenant_id, db_id, now_ms(), budget)
      .await
      .map_err(Error::AutoId)?;
    u32::try_from(raw).map_err(|_| {
      Error::AutoId(AutoIdErr::Overflow {
        max: i64::from(u32::MAX),
      })
    })
  }

  /// Allocates one distributed PostgreSQL OID inside `(tenant_id, db_id)`.
  pub async fn alloc_oid(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<u32> {
    self
      .sys_id
      .next_oid(tenant_id, db_id, now_ms(), budget)
      .await
      .map_err(Error::AutoId)
  }

  /// Allocates one distributed synthetic row handle inside `(tenant_id, db_id)`.
  pub async fn alloc_row_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .sys_id
      .next_row_id(tenant_id, db_id, now_ms(), budget)
      .await
      .map_err(Error::AutoId)
  }

  /// Builds the shared sequence allocation handles of this core.
  fn sequence_runtime(&self) -> SequenceRuntime {
    self.sequence_runtime_for(Rc::clone(&self.sequence))
  }

  /// Builds sequence allocation handles targeting a caller-provided sequence state.
  fn sequence_runtime_for(&self, sequence: Rc<RefCell<SequenceState>>) -> SequenceRuntime {
    let runtime = SequenceRuntime::new(
      Rc::clone(&self.auto_id),
      Rc::clone(&self.catalog),
      Rc::clone(&self.dir),
      Rc::clone(&sequence),
    );
    if Rc::ptr_eq(&sequence, &self.sequence) {
      runtime
    } else {
      runtime.with_core_sequence(Rc::clone(&self.sequence))
    }
  }

  /// Resolves the distributed key of one sequence.
  pub(crate) fn sequence_auto_key(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    pg_oid: u32,
  ) -> Result<(AutoIdKey, AutoIdKind)> {
    self
      .sequence_runtime()
      .auto_key(tenant_id, db_id, schema_id, name, pg_oid)
  }

  /// Reserves the next value of one sequence into a session-scoped sequence state.
  pub(crate) async fn alloc_sequence_nextval_for(
    &self,
    sequence: &Rc<RefCell<SequenceState>>,
    key: (TenantId, DatabaseId, SchemaId, &str),
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self.ensure_db_loaded(key.0, key.1, budget).await?;
    self
      .sequence_runtime_for(Rc::clone(sequence))
      .alloc_nextval(key.0, key.1, key.2, key.3, budget)
      .await
  }

  /// Reserves every sequence value requested by a failed synchronous `nextval` on `sequence`.
  pub(crate) async fn refill_sequence_pending_for(
    &self,
    sequence: &Rc<RefCell<SequenceState>>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .sequence_runtime_for(Rc::clone(sequence))
      .refill_pending(
        |tenant_id, db_id| {
          Box::pin(async move {
            self
              .ensure_db_loaded(tenant_id, db_id, budget)
              .await
              .map(|_| ())
          })
        },
        budget,
      )
      .await
  }

  /// Reserves every sequence value requested by a failed synchronous `nextval`.
  pub async fn refill_sequence_pending(&self, budget: TimeoutBudget) -> Result<()> {
    self
      .sequence_runtime()
      .refill_pending(
        |tenant_id, db_id| {
          Box::pin(async move {
            self
              .ensure_db_loaded(tenant_id, db_id, budget)
              .await
              .map(|_| ())
          })
        },
        budget,
      )
      .await
  }

  /// Persists and rebases a sequence watermark to `(value, is_called)`.
  pub async fn reset_sequence(&self, req: &SetvalRequest, budget: TimeoutBudget) -> Result<()> {
    self
      .ensure_db_loaded(req.tenant_id, req.db_id, budget)
      .await?;
    self.sequence_runtime().apply_setval(req, budget).await
  }

  /// Records the cancel-hub width used by this node's server-allocated pids.
  pub fn set_pid_route_core_cnt(&self, core_cnt: usize) {
    self.pid_route_core_cnt.set(core_cnt);
  }

  /// Records the worker core index of this engine inside its compute node.
  pub fn set_core_id(&self, core_id: usize) {
    self.core_id.set(core_id);
  }

  /// Whether the wire `pid` was allocated by the server core `core`.
  ///
  /// Without cancel routing every embedded pid belongs to this core. With a
  /// routed hub, the pid stores its owner in `pid % core_cnt`, so a listener
  /// claims only the cancel rows of its own listener core.
  pub(crate) fn owns_wire_pid(&self, core: usize, pid: u32) -> bool {
    let core_cnt = self.pid_route_core_cnt.get();
    if core_cnt <= 1 {
      return true;
    }
    pid_core(core_cnt, pid)
      .and_then(|owner| usize::try_from(owner).ok())
      .is_some_and(|owner| owner == core)
  }

  /// Whether `pid` was allocated by a server of this compute node.
  ///
  /// Server pids embed the node id in the routed slot, while sessions opened
  /// without a server use [`embedded_pid`] and carry the node id in the high
  /// bits. Either layout lets a listener suppress its own node's echo even
  /// after the sending backend disconnected.
  pub(crate) fn owns_backend_pid(&self, pid: u32) -> bool {
    if pid == 0 {
      return false;
    }
    let core_cnt = self.pid_route_core_cnt.get();
    if core_cnt == 0 {
      return ((pid >> 16) & 0x7fff) == (self.node_id & 0x7fff);
    }
    is_local_pid(core_cnt, self.node_id, pid)
  }

  /// Cancel token of the local backend `pid`, when it is still registered.
  pub(crate) fn session_cancel_token(&self, pid: u32) -> Option<AbortToken> {
    self
      .cancel_map
      .borrow()
      .get(&pid)
      .map(|reg| reg.source.token())
  }

  /// Builds the cluster advisory facade attached to one session's `SysContext`.
  pub(crate) fn advisory_remote(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    session: u64,
    budget: TimeoutBudget,
  ) -> Rc<AdvisoryRemote> {
    let cancel = self.session_cancel_token(u32::try_from(session).unwrap_or(0));
    let manager = Rc::clone(&self.advisory);
    let wake = Rc::clone(&self.lock_wake);
    let call = AdvisoryCall::new(Rc::new(move |op| {
      let manager = Rc::clone(&manager);
      let wake = Rc::clone(&wake);
      let cancel = cancel.clone();
      Box::pin(async move {
        run_advisory(
          &manager,
          wake.as_ref(),
          cancel.as_ref(),
          AdvisoryScope {
            tenant,
            db,
            session,
            budget,
          },
          op,
        )
        .await
      }) as anydb_sysview::AdvisoryFuture
    }));
    Rc::new(AdvisoryRemote::new(call))
  }

  /// Builds the callback a system-function host uses to reserve sequence values.
  ///
  /// The hook only fires mid-statement, after the statement entry already made
  /// the scope resident, so it refills from that resident view without another
  /// load.
  pub(crate) fn sequence_refill_hook_for(
    &self,
    sequence: &Rc<RefCell<SequenceState>>,
    budget: TimeoutBudget,
  ) -> SequenceRefillHook {
    let runtime = self.sequence_runtime_for(Rc::clone(sequence));
    SequenceRefillHook::new(Rc::new(move || {
      let runtime = runtime.clone();
      Box::pin(async move {
        runtime
          .refill_pending(|_, _| Box::pin(async { Ok(()) }), budget)
          .await
          .map_err(|err| AnydbSysviewError::NotFound(err.to_string()))
      })
    }))
  }
}

/// Result alias of the system-view host.
type SysResult<T> = anydb_sysview::Result<T>;

/// Session and namespace of one parked advisory request.
#[derive(Debug, Clone, Copy)]
struct AdvisoryScope {
  tenant: TenantId,
  db: DatabaseId,
  session: u64,
  budget: TimeoutBudget,
}

/// Executes one parked advisory request against the unified lock manager.
async fn run_advisory(
  manager: &AdvisoryLockManager<KvBackend>,
  wake: &LocalLockWake,
  cancel: Option<&AbortToken>,
  scope: AdvisoryScope,
  op: anydb_sysview::AdvisoryOp,
) -> SysResult<anydb_sysview::AdvisoryReply> {
  use anydb_sysview::{AdvisoryOp, AdvisoryReply};

  match op {
    AdvisoryOp::Acquire {
      key,
      xact,
      blocking,
      shared,
    } => {
      let mode = if xact {
        LockMode::Transaction
      } else {
        LockMode::Session
      };
      let id = advisory_lock_id(key);
      let req = advisory_req(scope, id, mode, shared);
      let granted = if blocking {
        match cancel {
          Some(token) => {
            let fut = manager.acquire_blocking(req, wake, scope.budget);
            match hio::select(fut, token.aborted()).await {
              Either::Left(result) => result.map_err(advisory_error)?,
              Either::Right(()) => return Err(SysviewError::Cancelled),
            }
          }
          None => manager
            .acquire_blocking(req, wake, scope.budget)
            .await
            .map_err(advisory_error)?,
        }
      } else {
        manager
          .try_acquire(req, scope.budget)
          .await
          .map_err(advisory_error)?
      };
      Ok(if granted {
        AdvisoryReply::Granted
      } else {
        AdvisoryReply::Denied
      })
    }
    AdvisoryOp::Unlock { key, shared } => {
      let id = advisory_lock_id(key);
      let req = advisory_req(scope, id, LockMode::Session, shared);
      let released = manager
        .release(req, scope.budget)
        .await
        .map_err(advisory_error)?;
      wake.signal();
      Ok(AdvisoryReply::Unlocked(released))
    }
    AdvisoryOp::UnlockAll => {
      manager
        .release_session(
          scope.tenant.get(),
          scope.db.get(),
          scope.session,
          scope.budget,
        )
        .await
        .map_err(advisory_error)?;
      wake.signal();
      Ok(AdvisoryReply::Unlocked(true))
    }
  }
}

/// Builds one lock request of the selected acquisition class.
fn advisory_req(
  scope: AdvisoryScope,
  id: anydb_catalog::AdvisoryLockId,
  mode: anydb_catalog::LockMode,
  shared: bool,
) -> anydb_catalog::LockReq {
  if shared {
    LockReq::shared(scope.tenant.get(), scope.db.get(), id, mode, scope.session)
  } else {
    LockReq::new(scope.tenant.get(), scope.db.get(), id, mode, scope.session)
  }
}

/// Maps one sysview advisory key onto its durable identity.
fn advisory_lock_id(key: anydb_sysview::AdvisoryKey) -> anydb_catalog::AdvisoryLockId {
  match key {
    AdvisoryKey::Big(value) => AdvisoryLockId::new(AdvisoryKind::Big, value as u64),
    AdvisoryKey::Pair(left, right) => AdvisoryLockId::new(
      AdvisoryKind::Pair,
      (u64::from(left as u32) << 32) | u64::from(right as u32),
    ),
  }
}

/// Converts one catalog advisory failure into a sysview error.
fn advisory_error(err: anydb_catalog::Error) -> SysviewError {
  SysviewError::Catalog(err)
}

//! Catalog-backed login routing and connection admission.

use core::{cell::RefCell, future::pending};
use std::{rc::Rc, time::Instant};

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, Error as BaseError, RoleId, RoleScope, TenantId,
  TimeoutBudget,
};
use anydb_catalog::{Catalog, DatabaseMeta, RoleMeta, TenantMeta};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_kv::KvBackend;
use anydb_pg_err::{
  PgDiag, SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION, SQLSTATE_INVALID_CATALOG_NAME,
  SQLSTATE_TOO_MANY_CONNECTIONS,
};
use anydb_pg_proto::{AuthLookup, PgResult, conn_limit_exceeded, pg_error};
use hio::{
  Either,
  chan::{MAsyncRx, MAsyncTx, OneshotRx, OneshotTx, TrySendErr, mpmc, oneshot},
  select, spawn_local,
  time::sleep,
};
use hio_sync::AbortToken;
use ihash::HashMap;

use crate::engine::{CatalogDirectory, EngineCtx};

/// Sender handle to the node-wide connection slot coordinator.
pub type SlotCoordinatorTx = MAsyncTx<mpmc::Ring<SlotCmd>>;
/// Receiver handle owned by [`run_slot_coordinator`].
pub type SlotCoordinatorRx = MAsyncRx<mpmc::Ring<SlotCmd>>;
/// One queued connection slot release awaiting coordinator capacity.
type PendingRelease = (TenantId, DatabaseId, RoleId);

/// Message processed by the node-wide connection slot coordinator.
pub enum SlotCmd {
  /// Requests one connection slot under tenant, database, and role ceilings.
  Acquire {
    /// Tenant identifier.
    tenant_id: TenantId,
    /// Database identifier.
    db_id: DatabaseId,
    /// Role identifier.
    role_id: RoleId,
    /// Tenant `max_conn` limit (`0` disables the check).
    tenant_cap: u32,
    /// Database `max_conn` limit (`0` disables the check).
    db_cap: u32,
    /// Role `conn_limit` (`0` disables the check).
    role_cap: u32,
    /// One-shot reply channel carrying admission result (`true` = admitted).
    reply: OneshotTx<bool>,
  },
  /// Releases one previously acquired connection slot.
  Release {
    /// Tenant identifier.
    tenant_id: TenantId,
    /// Database identifier.
    db_id: DatabaseId,
    /// Role identifier.
    role_id: RoleId,
  },
}

/// Allocates a bounded channel pair for node-wide connection limit coordination.
#[must_use]
pub fn slot_coordinator_channel(cap: usize) -> (SlotCoordinatorTx, SlotCoordinatorRx) {
  mpmc::bounded_async::<SlotCmd>(cap.max(1))
}

/// Handles one coordinator command, returning admission replies immediately.
fn process_slot_cmd(state: &mut SlotState, cmd: SlotCmd) {
  match cmd {
    SlotCmd::Acquire {
      tenant_id,
      db_id,
      role_id,
      tenant_cap,
      db_cap,
      role_cap,
      reply,
    } => {
      let allowed = state.try_acquire(SlotAcquireReq {
        tenant_id,
        db_id,
        role_id,
        tenant_cap,
        db_cap,
        role_cap,
      });
      let _ = reply.send(allowed);
    }
    SlotCmd::Release {
      tenant_id,
      db_id,
      role_id,
    } => {
      state.release(tenant_id, db_id, role_id);
    }
  }
}

/// Drains buffered coordinator commands during shutdown and rejects pending acquisitions.
fn drain_slot_cmd_on_stop(state: &mut SlotState, rx: &SlotCoordinatorRx) {
  while let Ok(cmd) = rx.try_recv() {
    match cmd {
      SlotCmd::Acquire { reply, .. } => {
        let _ = reply.send(false);
      }
      SlotCmd::Release {
        tenant_id,
        db_id,
        role_id,
      } => {
        state.release(tenant_id, db_id, role_id);
      }
    }
  }
}

/// Coordinates connection admission across all SQL worker cores until every sender drops.
pub async fn run_slot_coordinator(rx: SlotCoordinatorRx) {
  let mut state = SlotState::default();
  while let Ok(cmd) = rx.recv().await {
    process_slot_cmd(&mut state, cmd);
  }
  drain_slot_cmd_on_stop(&mut state, &rx);
}

/// Coordinates connection admission until `stop_rx` closes, rejecting queued waits on exit.
pub async fn run_slot_coordinator_until(rx: SlotCoordinatorRx, stop_rx: MAsyncRx<mpmc::Null>) {
  let mut state = SlotState::default();
  loop {
    match select(rx.recv(), stop_rx.recv()).await {
      Either::Left(Ok(cmd)) => process_slot_cmd(&mut state, cmd),
      Either::Left(Err(_)) | Either::Right(_) => break,
    }
  }
  drain_slot_cmd_on_stop(&mut state, &rx);
}

/// Per-layer connection counters.
#[derive(Debug, Default)]
struct SlotState {
  tenant: HashMap<TenantId, u64>,
  database: HashMap<(TenantId, DatabaseId), u64>,
  role: HashMap<(TenantId, RoleId), u64>,
}

/// Parameters checked when admitting one connection slot.
struct SlotAcquireReq {
  tenant_id: TenantId,
  db_id: DatabaseId,
  role_id: RoleId,
  tenant_cap: u32,
  db_cap: u32,
  role_cap: u32,
}

impl SlotState {
  fn try_acquire(&mut self, req: SlotAcquireReq) -> bool {
    let SlotAcquireReq {
      tenant_id,
      db_id,
      role_id,
      tenant_cap,
      db_cap,
      role_cap,
    } = req;
    let db_key = (tenant_id, db_id);
    let role_key = (tenant_id, role_id);
    let tenant_used = self.tenant.get(&tenant_id).copied().unwrap_or(0);
    let db_used = self.database.get(&db_key).copied().unwrap_or(0);
    let role_used = self.role.get(&role_key).copied().unwrap_or(0);
    let over = |cap: u32, used: u64| cap != 0 && used >= u64::from(cap);
    if over(tenant_cap, tenant_used) || over(db_cap, db_used) || over(role_cap, role_used) {
      return false;
    }
    let bump = |val: &mut u64| *val = val.saturating_add(1);
    bump(self.tenant.entry(tenant_id).or_insert(0));
    bump(self.database.entry(db_key).or_insert(0));
    bump(self.role.entry(role_key).or_insert(0));
    true
  }

  fn release(&mut self, tenant_id: TenantId, db_id: DatabaseId, role_id: RoleId) {
    let db_key = (tenant_id, db_id);
    let role_key = (tenant_id, role_id);
    if let Some(used) = self.tenant.get_mut(&tenant_id) {
      *used = used.saturating_sub(1);
      if *used == 0 {
        self.tenant.remove(&tenant_id);
      }
    }
    if let Some(used) = self.database.get_mut(&db_key) {
      *used = used.saturating_sub(1);
      if *used == 0 {
        self.database.remove(&db_key);
      }
    }
    if let Some(used) = self.role.get_mut(&role_key) {
      *used = used.saturating_sub(1);
      if *used == 0 {
        self.role.remove(&role_key);
      }
    }
  }
}

/// Catalog-backed login resolver and per-core connection-slot table.
pub struct EmbedAuthLookup {
  catalog: Rc<Catalog<KvBackend>>,
  dir: Rc<RefCell<CatalogDirectory>>,
  engine: Option<Rc<EngineCtx>>,
  default_tenant: Option<String>,
  slot_state: Rc<RefCell<SlotState>>,
  slot_tx: Option<SlotCoordinatorTx>,
  slot_stop_rx: Option<MAsyncRx<mpmc::Null>>,
  pending_release: Rc<RefCell<Vec<PendingRelease>>>,
}

impl EmbedAuthLookup {
  /// Builds a resolver over one core's catalog.
  pub fn new(
    catalog: Rc<Catalog<KvBackend>>,
    dir: Rc<RefCell<CatalogDirectory>>,
    default_tenant: Option<&str>,
  ) -> Self {
    Self {
      catalog,
      dir,
      engine: None,
      default_tenant: default_tenant.map(str::to_owned),
      slot_state: Rc::new(RefCell::new(SlotState::default())),
      slot_tx: None,
      slot_stop_rx: None,
      pending_release: Rc::new(RefCell::new(Vec::new())),
    }
  }

  /// Attaches the owning core's engine so dirty directory snapshots reload before login.
  #[must_use]
  pub fn with_engine(mut self, engine: Rc<EngineCtx>) -> Self {
    self.engine = Some(engine);
    self
  }

  /// Attaches a node-wide slot coordinator sender shared across worker cores.
  #[must_use]
  pub fn with_slot_tx(mut self, tx: SlotCoordinatorTx) -> Self {
    self.slot_tx = Some(tx);
    self
  }

  /// Attaches a shutdown broadcast channel so in-flight waits cancel cleanly on stop.
  #[must_use]
  pub fn with_slot_stop(mut self, stop_rx: MAsyncRx<mpmc::Null>) -> Self {
    self.slot_stop_rx = Some(stop_rx);
    self
  }

  /// Clones this resolver while sharing the underlying slot accounting handle.
  #[must_use]
  pub fn clone_shared(&self) -> Self {
    Self {
      catalog: Rc::clone(&self.catalog),
      dir: Rc::clone(&self.dir),
      engine: self.engine.clone(),
      default_tenant: self.default_tenant.clone(),
      slot_state: Rc::clone(&self.slot_state),
      slot_tx: self.slot_tx.clone(),
      slot_stop_rx: self.slot_stop_rx.clone(),
      pending_release: Rc::clone(&self.pending_release),
    }
  }

  /// Resolves the tenant name selected by the login route.
  fn tenant_name<'a>(&'a self, req: &'a EngineLoginReq<'a>) -> Option<&'a str> {
    let resolved = req.resolve();
    resolved
      .tenant_name
      .or(self.default_tenant.as_deref())
      .or(req.default_tenant)
  }

  /// Rejects a login that names an unknown database.
  fn database_missing(name: &str) -> Box<PgDiag> {
    pg_error(
      SQLSTATE_INVALID_CATALOG_NAME,
      format!("database \"{name}\" does not exist"),
    )
  }

  /// Issues one connection lease from the resolved policy caps.
  fn new_lease(&self, identity: &SessionIdentity) -> ConnLease {
    ConnLease::new(
      EngineKind::Pg,
      identity.tenant_id,
      identity.db_id,
      identity.role_id,
    )
  }
}

/// Builds the shared identity of one catalog role.
///
/// The embedded tests and the seeded instance share this conversion so the
/// identity fields never drift from the catalog descriptors.
#[must_use]
pub fn session_identity(
  tenant: &TenantMeta,
  database: &DatabaseMeta,
  role: &RoleMeta,
) -> SessionIdentity {
  SessionIdentity {
    engine: EngineKind::Pg,
    tenant_id: tenant.tenant_id,
    tenant_name: tenant.name.clone(),
    db_id: database.db_id,
    db_name: database.name.clone(),
    role_id: role.role_id,
    role_name: role.name.clone(),
    scope: role.scope,
    is_superuser: role.scope == RoleScope::ClusterSuperuser,
    can_replicate: role.can_replicate,
    require_tls: tenant.require_tls,
    tenant_ceiling: tenant.timeout_ceiling,
    db_ceiling: database.timeout_ceiling,
    role_ceiling: role.timeout_ceiling,
  }
}

/// Builds one resolved login from catalog descriptors.
#[must_use]
pub fn auth_lookup(tenant: TenantMeta, database: DatabaseMeta, role: RoleMeta) -> AuthLookup {
  let identity = session_identity(&tenant, &database, &role);
  let credential = role
    .scram_verifier
    .as_ref()
    .map_or(AuthCredential::None, |raw| {
      AuthCredential::ScramSha256(raw.clone())
    });
  AuthLookup {
    identity,
    valid_until_us: role
      .valid_until_us
      .and_then(|value| u64::try_from(value).ok()),
    credential,
    bypass_rls: role.bypass_rls,
    tenant_cap: tenant.max_conn,
    db_cap: database.max_conn,
    role_cap: u32::try_from(role.conn_limit).unwrap_or(0),
  }
}

impl EmbedAuthLookup {
  async fn resolve_pg(&self, req: &EngineLoginReq<'_>, abort: &AbortToken) -> PgResult<AuthLookup> {
    if abort.is_aborted() {
      return Err(pg_error(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "login was cancelled",
      ));
    }
    if let Some(engine) = &self.engine {
      engine.sync_catalog_if_dirty().await.map_err(|err| {
        pg_error(
          SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
          err.to_string(),
        )
      })?;
    }
    let resolved = req.resolve();
    let role_name = resolved.role_name;
    let tenant_name = self.tenant_name(req).ok_or_else(|| {
      pg_error(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "no tenant selected for the login",
      )
    })?;
    let tenant_id = self.dir.borrow().tenant(tenant_name).ok_or_else(|| {
      pg_error(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        format!("tenant \"{tenant_name}\" does not exist"),
      )
    })?;
    let tenant: TenantMeta = self
      .catalog
      .get_tenant(tenant_id, TimeoutBudget::empty())
      .await
      .map_err(|err| {
        pg_error(
          SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
          err.to_string(),
        )
      })?
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
          format!("tenant \"{tenant_name}\" does not exist"),
        )
      })?;

    let role: RoleMeta = self
      .catalog
      .get_role_by_name(tenant_id, role_name, TimeoutBudget::empty())
      .await
      .map_err(|err| {
        pg_error(
          SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
          err.to_string(),
        )
      })?
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
          "password authentication failed",
        )
      })?;
    if !role.can_login {
      return Err(pg_error(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "role is not permitted to log in",
      ));
    }

    let db_id = if req.database_name.is_empty() {
      role.allowed_db_id.ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
          "role has no default database",
        )
      })?
    } else {
      self
        .dir
        .borrow()
        .database(tenant_id, req.database_name)
        .ok_or_else(|| Self::database_missing(req.database_name))?
    };
    let database: DatabaseMeta = self
      .catalog
      .get_database(tenant_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| pg_error(SQLSTATE_INVALID_CATALOG_NAME, err.to_string()))?
      .ok_or_else(|| Self::database_missing(req.database_name))?;
    // Like PostgreSQL, a cluster superuser may open every database of its
    // tenant even though the role row names one home database.
    if role.scope != RoleScope::ClusterSuperuser
      && role
        .allowed_db_id
        .is_some_and(|allowed| allowed != database.db_id)
    {
      return Err(pg_error(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "role is not permitted to connect to this database",
      ));
    }
    Ok(auth_lookup(tenant, database, role))
  }

  async fn acquire_pg(
    &self,
    lookup: &AuthLookup,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<ConnLease> {
    if abort.is_aborted() || deadline_passed(timeout) {
      return Err(conn_limit_exceeded());
    }
    let identity = &lookup.identity;
    let tenant_id = identity.tenant_id;
    let db_id = identity.db_id;
    let role_id = identity.role_id;
    if let Some(tx) = &self.slot_tx {
      // Flush locally queued releases first so an incoming acquire cannot
      // overtake a closed slot. A cancelled flush keeps the pending entry.
      loop {
        let next = self.pending_release.borrow_mut().pop();
        let Some((rel_tenant, rel_db, rel_role)) = next else {
          break;
        };
        let rel_cmd = SlotCmd::Release {
          tenant_id: rel_tenant,
          db_id: rel_db,
          role_id: rel_role,
        };
        if !send_slot_cmd(tx, rel_cmd, self.slot_stop_rx.as_ref(), abort, timeout).await {
          self
            .pending_release
            .borrow_mut()
            .push((rel_tenant, rel_db, rel_role));
          return Err(conn_limit_exceeded());
        }
      }
      let (reply_tx, mut reply_rx) = oneshot::channel::<bool>();
      let cmd = SlotCmd::Acquire {
        tenant_id,
        db_id,
        role_id,
        tenant_cap: lookup.tenant_cap,
        db_cap: lookup.db_cap,
        role_cap: lookup.role_cap,
        reply: reply_tx,
      };
      // Cancellation before the command is queued reserves no quota, so the
      // caller can give up without compensating.
      if !send_slot_cmd(tx, cmd, self.slot_stop_rx.as_ref(), abort, timeout).await {
        return Err(conn_limit_exceeded());
      }
      // From here the coordinator may still admit the slot, so a cancellation
      // hands `reply_rx` to a compensation task instead of dropping it.
      let outcome = select(
        cancel_wait(abort, self.slot_stop_rx.as_ref(), timeout),
        &mut reply_rx,
      )
      .await;
      match outcome {
        Either::Left(()) => {
          self.compensate_acquire(reply_rx, tenant_id, db_id, role_id);
          return Err(conn_limit_exceeded());
        }
        Either::Right(Ok(true)) => {
          let lease = self.new_lease(identity);
          if abort.is_aborted() || deadline_passed(timeout) {
            self.release_pg(lease);
            return Err(conn_limit_exceeded());
          }
          return Ok(lease);
        }
        Either::Right(_) => return Err(conn_limit_exceeded()),
      }
    }
    if !self.slot_state.borrow_mut().try_acquire(SlotAcquireReq {
      tenant_id,
      db_id,
      role_id,
      tenant_cap: lookup.tenant_cap,
      db_cap: lookup.db_cap,
      role_cap: lookup.role_cap,
    }) {
      return Err(conn_limit_exceeded());
    }
    Ok(self.new_lease(identity))
  }

  /// Watches an admission whose caller already gave up and returns the slot
  /// the coordinator may still grant.
  fn compensate_acquire(
    &self,
    reply_rx: OneshotRx<bool>,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
  ) {
    let Some(tx) = self.slot_tx.clone() else {
      return;
    };
    let stop_rx = self.slot_stop_rx.clone();
    let pending = Rc::clone(&self.pending_release);
    spawn_local(async move {
      let admitted = match stop_rx {
        Some(stop_rx) => match select(reply_rx, stop_rx.recv()).await {
          Either::Left(res) => res.ok(),
          Either::Right(_) => None,
        },
        None => reply_rx.await.ok(),
      };
      if admitted == Some(true) {
        queue_release(&tx, &pending, tenant_id, db_id, role_id);
      }
    });
  }

  fn release_pg(&self, lease: ConnLease) {
    let tenant_id = lease.tenant_id();
    let db_id = lease.db_id();
    let role_id = lease.role_id();
    if let Some(tx) = &self.slot_tx {
      queue_release(tx, &self.pending_release, tenant_id, db_id, role_id);
      return;
    }
    self
      .slot_state
      .borrow_mut()
      .release(tenant_id, db_id, role_id);
  }
}

impl EngineAuthSpi for EmbedAuthLookup {
  type Lookup = AuthLookup;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Self::Lookup, BaseError> {
    self.resolve_pg(req, abort).await.map_err(diag_to_base)
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<ConnLease, BaseError> {
    self
      .acquire_pg(lookup, timeout, abort)
      .await
      .map_err(diag_to_base)
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> Result<(), BaseError> {
    self.release_pg(lease);
    Ok(())
  }
}

/// Converts one PostgreSQL login diagnostic into the protocol-neutral error.
fn diag_to_base(diag: Box<PgDiag>) -> BaseError {
  match diag.sqlstate {
    SQLSTATE_INVALID_CATALOG_NAME => BaseError::Catalog("database"),
    SQLSTATE_TOO_MANY_CONNECTIONS => BaseError::LimitExceeded("connection"),
    _ => BaseError::Auth,
  }
}

/// Converts one protocol-neutral login error back into a wire diagnostic.
pub(crate) fn auth_diag(err: BaseError) -> Box<PgDiag> {
  match err {
    BaseError::Catalog(_) => pg_error(SQLSTATE_INVALID_CATALOG_NAME, "database does not exist"),
    other => Box::new(other.to_diag()),
  }
}

/// Queues one slot release without blocking, falling back to the local backlog.
fn queue_release(
  tx: &SlotCoordinatorTx,
  pending: &RefCell<Vec<PendingRelease>>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  role_id: RoleId,
) {
  match tx.try_send(SlotCmd::Release {
    tenant_id,
    db_id,
    role_id,
  }) {
    Ok(()) | Err(TrySendErr::Closed(_)) => {}
    Err(TrySendErr::Full(_)) => {
      pending.borrow_mut().push((tenant_id, db_id, role_id));
    }
  }
}

/// Whether the budget already has no time left.
fn deadline_passed(timeout: TimeoutBudget) -> bool {
  timeout
    .remaining_dur(Instant::now())
    .is_some_and(|rem| rem.is_zero())
}

/// Resolves when the budget deadline elapses, or never when it has none.
async fn deadline_wait(timeout: TimeoutBudget) {
  match timeout.remaining_dur(Instant::now()) {
    Some(rem) => sleep(rem).await,
    None => pending().await,
  }
}

/// Resolves when the coordinator stop channel closes, or never when absent.
async fn stop_wait(stop_rx: Option<&MAsyncRx<mpmc::Null>>) {
  match stop_rx {
    Some(stop_rx) => {
      let _ = stop_rx.recv().await;
    }
    None => pending().await,
  }
}

/// Resolves on the first cancellation signal: abort, coordinator stop or timeout.
async fn cancel_wait(
  abort: &AbortToken,
  stop_rx: Option<&MAsyncRx<mpmc::Null>>,
  timeout: TimeoutBudget,
) {
  let _ = select(
    abort.aborted(),
    select(stop_wait(stop_rx), deadline_wait(timeout)),
  )
  .await;
}

/// Sends one coordinator command unless a cancellation signal wins first.
async fn send_slot_cmd(
  tx: &SlotCoordinatorTx,
  cmd: SlotCmd,
  stop_rx: Option<&MAsyncRx<mpmc::Null>>,
  abort: &AbortToken,
  timeout: TimeoutBudget,
) -> bool {
  if abort.is_aborted() || deadline_passed(timeout) {
    return false;
  }
  matches!(
    select(cancel_wait(abort, stop_rx, timeout), tx.send(cmd)).await,
    Either::Right(Ok(()))
  )
}

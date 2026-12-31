//! Deterministic per-core `!Send` simulator for tenant auth, hierarchy gates,
//! connection leases, two-phase cascade retirement, and usage flushing.

use std::{cell::RefCell, rc::Rc};

use anydb_spi_tenant::{
  AncestorPath, CapMask, ConnLease, CredentialPayload, PendingRetireResource, SessionIdentity,
  TenantErr, TenantGate, TenantMeta, TenantResult,
};
use anydb_spi_type::{
  DatabaseId, DeadlineMs, EngineId, EngineMask, Epoch, PrincipalId, ResourceId, TenantId,
};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

const DEFAULT_LEASE_TTL_MS: u64 = 30_000;
/// Target upper bound in milliseconds for per-core gated CDC propagation.
pub const GATE_CDC_TARGET_MS: u64 = 1;
/// Hard ceiling in milliseconds before unpropagated gate CDC forces fail-closed rejections.
pub const GATE_CDC_HARD_CEILING_MS: u64 = 50;
pub(crate) const ROOT_TENANT_NAME: &str = "root";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DestroyState {
  Active,
  Prepared { token: u64, generation: u64 },
  Destroyed { token: u64, generation: u64 },
}

pub(crate) struct TenantRecord {
  pub(crate) name: Box<str>,
  pub(crate) route_slug: Option<Box<str>>,
  pub(crate) path: AncestorPath,
  pub(crate) local_gate: TenantGate,
  pub(crate) generation: u64,
  pub(crate) destroy_state: DestroyState,
  pub(crate) max_conn: Option<usize>,
  pub(crate) child_limit: u32,
  pub(crate) resource_limit: u32,
  pub(crate) home_region: u16,
  pub(crate) jurisdiction_tag: u8,
  pub(crate) jurisdiction_custom: u8,
  pub(crate) default_kek_id: u32,
  pub(crate) created_ms: u64,
  pub(crate) updated_ms: u64,
}

impl TenantRecord {
  pub(crate) fn to_meta(&self, tenant_id: TenantId) -> TenantMeta {
    TenantMeta {
      tenant_id: tenant_id.get(),
      parent_id: self.path.parent_id().unwrap_or(TenantId::ROOT).get(),
      ancestor_li: self.path.as_slice().iter().map(|id| id.get()).collect(),
      name: self.name.to_string(),
      route_slug: self.route_slug.as_deref().map(str::to_owned),
      suspended: self.local_gate.suspended,
      require_tls: self.local_gate.require_tls,
      quota_exceeded: self.local_gate.quota_exceeded,
      engine_mask: self.local_gate.engine_mask.raw(),
      timeout_ceiling: self.local_gate.timeout_ceiling.unwrap_or(u64::MAX),
      child_limit: self.child_limit,
      resource_limit: self.resource_limit,
      epoch: self.local_gate.epoch.get(),
      has_local_rule_mask: self.local_gate.has_local_rule_mask.raw(),
      has_subtree_sys_rule: self.local_gate.has_subtree_sys_rule,
      home_region: self.home_region,
      jurisdiction_tag: self.jurisdiction_tag,
      jurisdiction_custom: self.jurisdiction_custom,
      default_kek_id: self.default_kek_id,
      created_ms: self.created_ms,
      updated_ms: self.updated_ms,
    }
  }
}

pub(crate) struct PrincipalRecord {
  pub(crate) principal_id: PrincipalId,
  pub(crate) name: Box<str>,
  pub(crate) cap_mask: CapMask,
  pub(crate) is_system: bool,
  pub(crate) is_superuser: bool,
  pub(crate) can_replicate: bool,
  pub(crate) enabled: bool,
}

pub(crate) struct MockApiToken {
  pub(crate) credential_id: u64,
  pub(crate) tenant_id: TenantId,
  pub(crate) principal_id: PrincipalId,
  pub(crate) label: String,
  pub(crate) engine_mask: u64,
  pub(crate) cap_mask: u64,
  pub(crate) resource_id: Option<u64>,
  pub(crate) secret: String,
  pub(crate) created_ms: u64,
  pub(crate) expires_ms: Option<u64>,
  pub(crate) last_used_ms: Option<u64>,
  pub(crate) disabled: bool,
}

pub(crate) struct DatabaseRecord {
  pub(crate) db_id: DatabaseId,
  pub(crate) name: Box<str>,
}

pub(crate) struct LeaseRecord {
  pub(crate) tenant_id: TenantId,
  pub(crate) engine_id: EngineId,
  pub(crate) expires_ms: u64,
}

pub(crate) struct GraceSlice {
  pub(crate) tenant_id: TenantId,
  pub(crate) engine_id: EngineId,
  pub(crate) release_at_ms: u64,
}

/// Engine-specific lookup payload returned by [`anydb_spi_tenant::EngineAuthSpi::resolve_auth`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockEngineLookup {
  /// Resolved authenticated session identity metadata.
  pub identity: SessionIdentity,
  /// Effective semilattice gate snapshot at lookup time.
  pub gate: TenantGate,
  /// Stored credential payload when configured for the principal.
  pub credential: Option<CredentialPayload>,
  /// Whether the login transport used TLS.
  pub is_tls: bool,
}

type DbKey = (TenantId, EngineId, Box<str>);

pub(crate) struct PlaneState {
  pub(crate) clock_ms: u64,
  pub(crate) lease_ttl_ms: u64,
  grace_ms: u64,
  next_lease_id: u64,
  pub(crate) next_reclaim_token: u64,
  pub(crate) bootstrap_completed: bool,
  pub(crate) alloc_map: HashMap<u8, u64>,
  pub(crate) tenant_map: HashMap<TenantId, TenantRecord>,
  pub(crate) tenant_name_map: HashMap<Box<str>, TenantId>,
  pub(crate) route_slug_map: HashMap<Box<str>, TenantId>,
  pub(crate) pending_retire_map: HashMap<TenantId, Vec<PendingRetireResource>>,
  pub(crate) principal_map: HashMap<(TenantId, PrincipalId), PrincipalRecord>,
  pub(crate) principal_name_map: HashMap<(TenantId, Box<str>), PrincipalId>,
  pub(crate) credential_map: HashMap<(TenantId, PrincipalId), CredentialPayload>,
  pub(crate) api_token_map: HashMap<u64, MockApiToken>,
  pub(crate) grant_map: HashMap<(TenantId, PrincipalId, ResourceId), CapMask>,
  pub(crate) db_map: HashMap<DbKey, DatabaseRecord>,
  pub(crate) active_lease_map: HashMap<u64, LeaseRecord>,
  pub(crate) grace_slice_li: Vec<GraceSlice>,
  pub(crate) pending_gate_cdc_map: HashMap<TenantId, (u64, TenantGate)>,
  pub(crate) last_cdc_sync_ms: u64,
  pub(crate) fail_auth_cnt: u64,
  pub(crate) fail_destroy_cnt: u64,
  pub(crate) fail_cdc_cnt: u64,
}

impl PlaneState {
  fn new() -> Self {
    let mut tenant_map = HashMap::new();
    let mut tenant_name_map = HashMap::new();
    let root_name: Box<str> = ROOT_TENANT_NAME.into();
    tenant_map.insert(
      TenantId::ROOT,
      TenantRecord {
        name: root_name.clone(),
        route_slug: Some(root_name.clone()),
        path: AncestorPath::root(),
        local_gate: TenantGate {
          epoch: Epoch::new(1),
          timeout_ceiling: Some(60_000),
          ..TenantGate::default()
        },
        generation: 1,
        destroy_state: DestroyState::Active,
        max_conn: None,
        child_limit: 0,
        resource_limit: 0,
        home_region: 0,
        jurisdiction_tag: 0,
        jurisdiction_custom: 0,
        default_kek_id: 0,
        created_ms: 0,
        updated_ms: 0,
      },
    );
    tenant_name_map.insert(root_name.clone(), TenantId::ROOT);
    let mut route_slug_map = HashMap::new();
    route_slug_map.insert(root_name, TenantId::ROOT);
    Self {
      clock_ms: 0,
      lease_ttl_ms: DEFAULT_LEASE_TTL_MS,
      grace_ms: 0,
      next_lease_id: 1,
      next_reclaim_token: 1,
      bootstrap_completed: false,
      alloc_map: HashMap::new(),
      tenant_map,
      tenant_name_map,
      route_slug_map,
      pending_retire_map: HashMap::new(),
      principal_map: HashMap::new(),
      principal_name_map: HashMap::new(),
      credential_map: HashMap::new(),
      api_token_map: HashMap::new(),
      grant_map: HashMap::new(),
      db_map: HashMap::new(),
      active_lease_map: HashMap::new(),
      grace_slice_li: Vec::new(),
      pending_gate_cdc_map: HashMap::new(),
      last_cdc_sync_ms: 0,
      fail_auth_cnt: 0,
      fail_destroy_cnt: 0,
      fail_cdc_cnt: 0,
    }
  }

  pub(crate) fn check_abort_deadline(
    &self,
    deadline: Option<DeadlineMs>,
    abort: Option<&AbortToken>,
  ) -> TenantResult<()> {
    if abort.is_some_and(AbortToken::is_aborted) {
      return Err(TenantErr::Cancelled);
    }
    if let Some(dl) = deadline
      && self.clock_ms > dl.get()
    {
      return Err(TenantErr::Timeout);
    }
    Ok(())
  }

  fn closed_gate() -> TenantGate {
    TenantGate {
      suspended: true,
      engine_mask: EngineMask::EMPTY,
      ..TenantGate::default()
    }
  }

  pub(crate) fn gate_cdc_lag_ms(&self) -> u64 {
    self
      .pending_gate_cdc_map
      .values()
      .map(|(published_ms, _)| self.clock_ms.saturating_sub(*published_ms))
      .max()
      .unwrap_or(0)
  }

  pub(crate) fn is_gate_cdc_stale(&self) -> bool {
    self.gate_cdc_lag_ms() >= GATE_CDC_HARD_CEILING_MS
  }

  pub(crate) fn effective_gate_if_present(&self, tenant_id: TenantId) -> Option<TenantGate> {
    let rec = self.tenant_map.get(&tenant_id)?;
    if self.is_gate_cdc_stale() || matches!(rec.destroy_state, DestroyState::Destroyed { .. }) {
      return Some(Self::closed_gate());
    }
    let mut gate = TenantGate::default();
    for ancestor_id in rec.path.iter() {
      let ancestor = self.tenant_map.get(ancestor_id)?;
      if matches!(ancestor.destroy_state, DestroyState::Destroyed { .. }) {
        return Some(Self::closed_gate());
      }
      gate = gate.meet(ancestor.local_gate);
    }
    Some(gate)
  }

  pub(crate) fn effective_gate(&self, tenant_id: TenantId) -> TenantGate {
    self
      .effective_gate_if_present(tenant_id)
      .unwrap_or_else(Self::closed_gate)
  }

  pub(crate) fn subtree_id_li(&self, root_id: TenantId) -> Vec<TenantId> {
    let mut out: Vec<TenantId> = self
      .tenant_map
      .iter()
      .filter(|(_, rec)| rec.path.contains(root_id))
      .map(|(id, _)| *id)
      .collect();
    out.sort_unstable_by_key(|id| {
      self
        .tenant_map
        .get(id)
        .map_or(usize::MAX, |rec| rec.path.depth())
    });
    out
  }

  fn active_conn_cnt(&self, tenant_id: TenantId) -> usize {
    self
      .active_lease_map
      .values()
      .filter(|rec| rec.tenant_id == tenant_id)
      .count()
  }

  pub(crate) fn scope_cnt(&self) -> usize {
    let mut scope_set: HashSet<(TenantId, EngineId)> = HashSet::new();
    for rec in self.active_lease_map.values() {
      scope_set.insert((rec.tenant_id, rec.engine_id));
    }
    for slice in &self.grace_slice_li {
      scope_set.insert((slice.tenant_id, slice.engine_id));
    }
    scope_set.len()
  }

  pub(crate) fn acquire_lease_inner(
    &mut self,
    tenant_id: TenantId,
    principal_id: PrincipalId,
    engine_id: EngineId,
  ) -> TenantResult<ConnLease> {
    let gate = self.effective_gate(tenant_id);
    if gate.blocks_engine(engine_id) {
      return Err(TenantErr::GateBlocked);
    }
    let Some(tenant) = self.tenant_map.get(&tenant_id) else {
      return Err(TenantErr::NotFound);
    };
    if let Some(limit) = tenant.max_conn
      && self.active_conn_cnt(tenant_id) >= limit
    {
      return Err(TenantErr::QuotaExceeded);
    }
    let lease_id = self.next_lease_id;
    self.next_lease_id = self.next_lease_id.saturating_add(1);
    let expires_ms = self.clock_ms.saturating_add(self.lease_ttl_ms);
    self.active_lease_map.insert(
      lease_id,
      LeaseRecord {
        tenant_id,
        engine_id,
        expires_ms,
      },
    );
    Ok(ConnLease::new(tenant_id, principal_id, engine_id, lease_id))
  }

  pub(crate) fn release_lease_inner(&mut self, lease: ConnLease) -> TenantResult<()> {
    let Some(rec) = self.active_lease_map.remove(&lease.lease_id()) else {
      return Err(TenantErr::NotFound);
    };
    if self.grace_ms > 0 {
      self.grace_slice_li.push(GraceSlice {
        tenant_id: rec.tenant_id,
        engine_id: rec.engine_id,
        release_at_ms: self.clock_ms.saturating_add(self.grace_ms),
      });
    }
    Ok(())
  }

  pub(crate) fn purge_tenant_data(&mut self, target_set: &HashSet<TenantId>) {
    self
      .principal_map
      .retain(|(tid, _), _| !target_set.contains(tid));
    self
      .principal_name_map
      .retain(|(tid, _), _| !target_set.contains(tid));
    self
      .credential_map
      .retain(|(tid, _), _| !target_set.contains(tid));
    self
      .api_token_map
      .retain(|_, rec| !target_set.contains(&rec.tenant_id));
    self
      .grant_map
      .retain(|(tid, ..), _| !target_set.contains(tid));
    self.db_map.retain(|(tid, ..), _| !target_set.contains(tid));
    self
      .active_lease_map
      .retain(|_, rec| !target_set.contains(&rec.tenant_id));
    self
      .grace_slice_li
      .retain(|slice| !target_set.contains(&slice.tenant_id));
    self
      .pending_gate_cdc_map
      .retain(|tid, _| !target_set.contains(tid));
    self
      .pending_retire_map
      .retain(|tid, _| !target_set.contains(tid));
    self
      .route_slug_map
      .retain(|_, tid| !target_set.contains(tid));
    self
      .tenant_name_map
      .retain(|_, tid| !target_set.contains(tid));
  }
}

/// Per-core deterministic simulator implementing all tenant control-plane SPIs.
#[derive(Clone)]
pub struct MockTenantPlane {
  pub(crate) state: Rc<RefCell<PlaneState>>,
}

impl Default for MockTenantPlane {
  fn default() -> Self {
    Self::new()
  }
}

impl MockTenantPlane {
  /// Creates a new simulator seeded with [`TenantId::ROOT`] named `"root"`.
  pub fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(PlaneState::new())),
    }
  }

  /// Returns the current deterministic logical clock timestamp in milliseconds.
  pub fn now_ms(&self) -> u64 {
    self.state.borrow().clock_ms
  }

  /// Advances the logical clock by `delta_ms` and returns the updated timestamp.
  pub fn advance_ms(&self, delta_ms: u64) -> u64 {
    let mut state = self.state.borrow_mut();
    state.clock_ms = state.clock_ms.saturating_add(delta_ms);
    state.clock_ms
  }

  /// Sets the logical clock to `ms`.
  pub fn set_ms(&self, ms: u64) {
    self.state.borrow_mut().clock_ms = ms;
  }

  /// Configures the duration of newly acquired or renewed connection leases.
  pub fn set_lease_ttl_ms(&self, ttl_ms: u64) {
    self.state.borrow_mut().lease_ttl_ms = ttl_ms;
  }

  /// Configures the disconnect grace window before idle slices are reclaimed.
  pub fn set_grace_ms(&self, grace_ms: u64) {
    self.state.borrow_mut().grace_ms = grace_ms;
  }

  /// Configures an optional maximum concurrent connection count for `tenant_id`.
  pub fn set_conn_limit(&self, tenant_id: TenantId, max_conn: Option<usize>) -> TenantResult<()> {
    let mut state = self.state.borrow_mut();
    let rec = state
      .tenant_map
      .get_mut(&tenant_id)
      .ok_or(TenantErr::NotFound)?;
    rec.max_conn = max_conn;
    Ok(())
  }

  /// Registers a child tenant under `parent_id` and returns its [`AncestorPath`].
  pub fn add_tenant(
    &self,
    tenant_id: TenantId,
    parent_id: TenantId,
    name: impl Into<Box<str>>,
  ) -> TenantResult<AncestorPath> {
    let mut state = self.state.borrow_mut();
    if state.tenant_map.contains_key(&tenant_id) {
      return Err(TenantErr::Conflict);
    }
    let name: Box<str> = name.into();
    if name.is_empty() {
      return Err(TenantErr::InvalidArgument("tenant name must not be empty"));
    }
    if state.tenant_name_map.contains_key(&name) {
      return Err(TenantErr::Conflict);
    }
    let parent_path = state
      .tenant_map
      .get(&parent_id)
      .ok_or(TenantErr::NotFound)?
      .path;
    let path = parent_path.push(tenant_id)?;
    let created_ms = state.clock_ms;
    state.tenant_name_map.insert(name.clone(), tenant_id);
    state.tenant_map.insert(
      tenant_id,
      TenantRecord {
        name,
        route_slug: None,
        path,
        local_gate: TenantGate::default(),
        generation: 1,
        destroy_state: DestroyState::Active,
        max_conn: None,
        child_limit: 0,
        resource_limit: 0,
        home_region: 0,
        jurisdiction_tag: 0,
        jurisdiction_custom: 0,
        default_kek_id: 0,
        created_ms,
        updated_ms: created_ms,
      },
    );
    Ok(path)
  }

  /// Replaces the local policy gate of `tenant_id` (effective gate inherits ancestors).
  pub fn set_local_gate(&self, tenant_id: TenantId, gate: TenantGate) -> TenantResult<()> {
    let mut state = self.state.borrow_mut();
    let rec = state
      .tenant_map
      .get_mut(&tenant_id)
      .ok_or(TenantErr::NotFound)?;
    rec.local_gate = gate;
    Ok(())
  }

  /// Stages a gate change in the per-core pending CDC stream, folding multiple updates per tenant.
  pub fn stage_gate_cdc(&self, tenant_id: TenantId, gate: TenantGate) -> TenantResult<()> {
    let mut state = self.state.borrow_mut();
    if !state.tenant_map.contains_key(&tenant_id) {
      return Err(TenantErr::NotFound);
    }
    let now = state.clock_ms;
    state
      .pending_gate_cdc_map
      .entry(tenant_id)
      .and_modify(|(_, latest)| *latest = gate)
      .or_insert((now, gate));
    Ok(())
  }

  /// Applies all folded pending gate CDC updates to the local core cache.
  pub fn propagate_gate_cdc(&self) -> TenantResult<usize> {
    let mut state = self.state.borrow_mut();
    if state.fail_cdc_cnt > 0 {
      state.fail_cdc_cnt -= 1;
      return Err(TenantErr::Backend("injected gate cdc failure".into()));
    }
    let delta_li: Vec<(TenantId, TenantGate)> = state
      .pending_gate_cdc_map
      .drain()
      .map(|(tid, (_, gate))| (tid, gate))
      .collect();
    let mut applied = 0usize;
    for (tid, gate) in delta_li {
      if let Some(rec) = state.tenant_map.get_mut(&tid) {
        let mut next = gate;
        if !matches!(rec.destroy_state, DestroyState::Active) {
          next.suspended = true;
        }
        rec.local_gate = next;
        applied += 1;
      }
    }
    state.last_cdc_sync_ms = state.clock_ms;
    Ok(applied)
  }

  /// Returns the number of distinct tenants with pending unpropagated gate CDC updates.
  pub fn pending_gate_cdc_cnt(&self) -> usize {
    self.state.borrow().pending_gate_cdc_map.len()
  }

  /// Returns the age in milliseconds of the oldest unpropagated gate CDC delta.
  pub fn gate_cdc_lag_ms(&self) -> u64 {
    self.state.borrow().gate_cdc_lag_ms()
  }

  /// Returns whether unpropagated gate CDC lag has reached [`GATE_CDC_HARD_CEILING_MS`].
  pub fn is_gate_cdc_stale(&self) -> bool {
    self.state.borrow().is_gate_cdc_stale()
  }

  /// Injects a single failure on the next `propagate_gate_cdc` call.
  pub fn fail_next_cdc(&self) {
    let mut state = self.state.borrow_mut();
    state.fail_cdc_cnt = state.fail_cdc_cnt.saturating_add(1);
  }

  /// Returns the immutable ancestor path for `tenant_id`, if registered.
  pub fn ancestor_path(&self, tenant_id: TenantId) -> Option<AncestorPath> {
    self
      .state
      .borrow()
      .tenant_map
      .get(&tenant_id)
      .map(|r| r.path)
  }

  /// Registers a login principal inside `tenant_id`.
  pub fn add_principal(
    &self,
    tenant_id: TenantId,
    principal_id: PrincipalId,
    name: impl Into<Box<str>>,
    cap_mask: CapMask,
    is_system: bool,
  ) -> TenantResult<()> {
    let mut state = self.state.borrow_mut();
    if !state.tenant_map.contains_key(&tenant_id) {
      return Err(TenantErr::NotFound);
    }
    let key = (tenant_id, principal_id);
    if state.principal_map.contains_key(&key) {
      return Err(TenantErr::Conflict);
    }
    let name: Box<str> = name.into();
    if name.is_empty() {
      return Err(TenantErr::InvalidArgument(
        "principal name must not be empty",
      ));
    }
    let name_key = (tenant_id, name.clone());
    if state.principal_name_map.contains_key(&name_key) {
      return Err(TenantErr::Conflict);
    }
    state.principal_name_map.insert(name_key, principal_id);
    state.principal_map.insert(
      key,
      PrincipalRecord {
        principal_id,
        name,
        cap_mask,
        is_system,
        is_superuser: is_system,
        can_replicate: false,
        enabled: true,
      },
    );
    Ok(())
  }

  /// Enables or disables a principal within `tenant_id` for login resolution checks.
  pub fn set_principal_enabled(
    &self,
    tenant_id: TenantId,
    principal_id: PrincipalId,
    enabled: bool,
  ) -> TenantResult<()> {
    let mut state = self.state.borrow_mut();
    let rec = state
      .principal_map
      .get_mut(&(tenant_id, principal_id))
      .ok_or(TenantErr::NotFound)?;
    rec.enabled = enabled;
    Ok(())
  }

  /// Registers a logical database for `(tenant_id, engine_id)`.
  pub fn add_database(
    &self,
    tenant_id: TenantId,
    engine_id: EngineId,
    db_id: DatabaseId,
    name: impl Into<Box<str>>,
  ) -> TenantResult<()> {
    let mut state = self.state.borrow_mut();
    if !state.tenant_map.contains_key(&tenant_id) {
      return Err(TenantErr::NotFound);
    }
    let name: Box<str> = name.into();
    if name.is_empty() {
      return Err(TenantErr::InvalidArgument(
        "database name must not be empty",
      ));
    }
    state.db_map.insert(
      (tenant_id, engine_id, name.clone()),
      DatabaseRecord { db_id, name },
    );
    Ok(())
  }

  /// Stores or replaces the protocol credential bound to a principal.
  pub fn set_credential(
    &self,
    tenant_id: TenantId,
    principal_id: PrincipalId,
    kind: u8,
    secret: &[u8],
  ) -> TenantResult<()> {
    let mut state = self.state.borrow_mut();
    let key = (tenant_id, principal_id);
    if !state.principal_map.contains_key(&key) {
      return Err(TenantErr::NotFound);
    }
    state
      .credential_map
      .insert(key, CredentialPayload::new(kind, secret.to_vec()));
    Ok(())
  }

  /// Grants `cap` on `resource_id` to `(tenant_id, principal_id)`.
  pub fn grant_resource(
    &self,
    tenant_id: TenantId,
    principal_id: PrincipalId,
    resource_id: ResourceId,
    cap: CapMask,
  ) -> TenantResult<()> {
    let mut state = self.state.borrow_mut();
    if !state.principal_map.contains_key(&(tenant_id, principal_id)) {
      return Err(TenantErr::NotFound);
    }
    let slot = state
      .grant_map
      .entry((tenant_id, principal_id, resource_id))
      .or_insert(CapMask::EMPTY);
    *slot = slot.union(cap);
    Ok(())
  }

  /// Returns the number of live active connection leases (excluding idle grace slices).
  pub fn active_lease_cnt(&self) -> usize {
    self.state.borrow().active_lease_map.len()
  }

  /// Returns the number of idle slices currently waiting for grace expiry.
  pub fn grace_slice_cnt(&self) -> usize {
    self.state.borrow().grace_slice_li.len()
  }

  /// Returns whether `tenant_id` has completed permanent retirement.
  pub fn is_destroyed(&self, tenant_id: TenantId) -> bool {
    self
      .state
      .borrow()
      .tenant_map
      .get(&tenant_id)
      .is_some_and(|rec| matches!(rec.destroy_state, DestroyState::Destroyed { .. }))
  }

  /// Injects a single failure on the next authentication/resolution attempt.
  pub fn fail_next_auth(&self) {
    let mut state = self.state.borrow_mut();
    state.fail_auth_cnt = state.fail_auth_cnt.saturating_add(1);
  }

  /// Injects a single failure on the next `prepare_tenant_destroy` or `finish_tenant_destroy`.
  pub fn fail_next_destroy(&self) {
    let mut state = self.state.borrow_mut();
    state.fail_destroy_cnt = state.fail_destroy_cnt.saturating_add(1);
  }

  /// Registers a simulated non-retired resource under `tenant_id` for teardown tests.
  pub fn add_pending_retire_resource(&self, resource: PendingRetireResource) {
    let Some(tid) = TenantId::new(resource.tenant_id) else {
      return;
    };
    self
      .state
      .borrow_mut()
      .pending_retire_map
      .entry(tid)
      .or_default()
      .push(resource);
  }
}

//! SPI trait implementations for [`MockTenantPlane`].

use anydb_spi_tenant::{
  AllocCategory, ApiTokenInfo, ApiTokenIssueReq, ApiTokenIssued, ApiTokenListReq,
  ApiTokenPrincipal, ApiTokenRevokeReq, ApiTokenVerifyReq, AuthorizeSyncReq, ConnLease,
  ConnLeaseReq, CreateChildReq, EngineAuthSpi, EngineChain, EngineHub, PendingRetireResource,
  TenantDestroySpi, TenantErr, TenantGate, TenantMeta, TenantPlaneSpi, TenantResult,
  is_valid_route_slug,
};
use anydb_spi_type::{DeadlineMs, EngineMask, Epoch, TenantId};
use hio_sync::AbortToken;

use crate::{
  plane::{DestroyState, MockTenantPlane, TenantRecord},
  plane_auth::resolve_name_in_state,
  token,
};

impl TenantPlaneSpi for MockTenantPlane {
  type Store = ();
  type Rel = ();
  type Guard = ();

  fn store(&self) -> &Self::Store {
    &()
  }

  fn rel(&self) -> &Self::Rel {
    &()
  }

  async fn authorize_with_sync<F>(
    &self,
    req: AuthorizeSyncReq<'_>,
    can_refresh: F,
  ) -> TenantResult<bool>
  where
    F: Fn() -> bool,
  {
    if can_refresh() {
      self.confirm_cdc_sync();
    }
    if self.state.borrow().is_gate_cdc_stale() {
      return Err(TenantErr::GateBlocked);
    }
    EngineAuthSpi::authorize(
      self,
      req.session,
      req.resource_id,
      req.cap,
      req.deadline,
      req.abort,
    )
    .await
  }

  async fn acquire_conn_lease_with_req<F>(
    &self,
    req: ConnLeaseReq,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
    can_refresh: F,
  ) -> TenantResult<ConnLease>
  where
    F: Fn() -> bool,
  {
    if can_refresh() {
      self.confirm_cdc_sync();
    }
    let mut state = self.state.borrow_mut();
    state.check_abort_deadline(deadline, Some(abort))?;
    state.acquire_lease_inner(req.tenant_id, req.principal_id, req.engine_id)
  }

  fn confirm_cdc_sync(&self) {
    let mut state = self.state.borrow_mut();
    let now = state.clock_ms;
    state.last_cdc_sync_ms = now;
    for (published_ms, _) in state.pending_gate_cdc_map.values_mut() {
      *published_ms = now;
    }
  }

  fn gate_is_stale(&self) -> bool {
    self.state.borrow().is_gate_cdc_stale()
  }

  async fn apply_cdc_page(&self, _key_li: &[&[u8]]) -> TenantResult<usize> {
    self.propagate_gate_cdc()
  }

  fn cached_gate_if_present(&self, tenant_id: TenantId) -> Option<TenantGate> {
    self.state.borrow().effective_gate_if_present(tenant_id)
  }

  fn cached_gate(&self, tenant_id: TenantId) -> TenantGate {
    self.state.borrow().effective_gate(tenant_id)
  }

  async fn load_gate(&self, tenant_id: TenantId) -> TenantResult<TenantGate> {
    Ok(self.state.borrow().effective_gate(tenant_id))
  }

  fn check_gate_fresh(&self, tenant_id: TenantId) -> TenantResult<TenantGate> {
    let state = self.state.borrow();
    if state.is_gate_cdc_stale() {
      return Err(TenantErr::GateBlocked);
    }
    Ok(state.effective_gate(tenant_id))
  }

  async fn refresh_gate(&self, meta: &TenantMeta) -> TenantResult<TenantGate> {
    let Some(tid) = TenantId::new(meta.tenant_id) else {
      return Err(TenantErr::InvalidRow(Box::from("zero tenant id")));
    };
    let mut state = self.state.borrow_mut();
    let rec = state.tenant_map.get_mut(&tid).ok_or(TenantErr::NotFound)?;
    rec.local_gate = meta.gate();
    Ok(state.effective_gate(tid))
  }

  async fn is_bootstrap_completed(&self) -> TenantResult<bool> {
    Ok(self.state.borrow().bootstrap_completed)
  }

  async fn bootstrap_root(&self, engine_mask: EngineMask) -> TenantResult<TenantMeta> {
    let mut state = self.state.borrow_mut();
    if !state.bootstrap_completed {
      state.bootstrap_completed = true;
      state.alloc_map.entry(1).or_insert(2);
      state.alloc_map.entry(2).or_insert(2);
      state.alloc_map.entry(4).or_insert(1);
      state.alloc_map.entry(5).or_insert(2);
      if let Some(root) = state.tenant_map.get_mut(&TenantId::ROOT) {
        root.local_gate.engine_mask = engine_mask;
      }
    }
    let root = state
      .tenant_map
      .get(&TenantId::ROOT)
      .ok_or(TenantErr::NotFound)?;
    Ok(root.to_meta(TenantId::ROOT))
  }

  async fn alloc_id(&self, category: AllocCategory) -> TenantResult<u64> {
    self.alloc_global_u8(category.code()).await
  }

  async fn alloc_global_u8(&self, category: u8) -> TenantResult<u64> {
    let Some(cat) = AllocCategory::from_code(category) else {
      return Err(TenantErr::InvalidArgument("unknown global_alloc category"));
    };
    let mut state = self.state.borrow_mut();
    let entry = state.alloc_map.entry(cat.code()).or_insert(1);
    let current = (*entry).max(1);
    *entry = current
      .checked_add(1)
      .ok_or(TenantErr::InvalidArgument("allocator id overflow"))?;
    Ok(current)
  }

  fn cached_tenant(&self, tenant_id: TenantId) -> Option<TenantMeta> {
    let state = self.state.borrow();
    state
      .tenant_map
      .get(&tenant_id)
      .filter(|rec| !matches!(rec.destroy_state, DestroyState::Destroyed { .. }))
      .map(|rec| rec.to_meta(tenant_id))
  }

  async fn load_tenant(&self, tenant_id: TenantId) -> TenantResult<Option<TenantMeta>> {
    Ok(self.cached_tenant(tenant_id))
  }

  async fn resolve_tenant_name(&self, raw: &str) -> TenantResult<Option<TenantId>> {
    let state = self.state.borrow();
    Ok(resolve_name_in_state(&state, raw))
  }

  async fn create_child(&self, req: CreateChildReq<'_>) -> TenantResult<TenantMeta> {
    let CreateChildReq {
      caller,
      parent_id,
      name,
      route_slug,
      requested,
      timeout,
    } = req;
    if name.trim().is_empty() {
      return Err(TenantErr::InvalidRow(Box::from(
        "tenant name cannot be empty",
      )));
    }
    if let Some(slug) = route_slug
      && !is_valid_route_slug(slug)
    {
      return Err(TenantErr::InvalidArgument("invalid tenant route slug"));
    }
    let mut state = self.state.borrow_mut();
    let parent_rec = state
      .tenant_map
      .get(&parent_id)
      .ok_or(TenantErr::NotFound)?;
    if !parent_rec.path.contains(caller) {
      return Err(TenantErr::PermissionDenied);
    }
    let child_limit = parent_rec.child_limit;
    if child_limit > 0 {
      let existing_children = state
        .tenant_map
        .values()
        .filter(|rec| rec.path.parent_id() == Some(parent_id))
        .count();
      if existing_children >= child_limit as usize {
        return Err(TenantErr::QuotaExceeded);
      }
    }
    let parent_path = parent_rec.path;
    let parent_gate = parent_rec.local_gate;
    let parent_res_limit = parent_rec.resource_limit;
    let parent_home = parent_rec.home_region;
    let parent_jurisdiction = parent_rec.jurisdiction_tag;
    let parent_custom = parent_rec.jurisdiction_custom;
    let parent_kek = parent_rec.default_kek_id;
    let child_id = match requested {
      Some(id) => id,
      None => {
        let mut next = state
          .alloc_map
          .get(&AllocCategory::Tenant.code())
          .copied()
          .unwrap_or(2)
          .max(2);
        while let Some(cand) = TenantId::new(next) {
          if !state.tenant_map.contains_key(&cand) {
            break;
          }
          next = next
            .checked_add(1)
            .ok_or(TenantErr::InvalidArgument("tenant id overflow"))?;
        }
        let id = TenantId::new(next).ok_or(TenantErr::InvalidId("tenant"))?;
        state
          .alloc_map
          .insert(AllocCategory::Tenant.code(), next.saturating_add(1));
        id
      }
    };
    if state.tenant_map.contains_key(&child_id) {
      return Err(TenantErr::Conflict);
    }
    if let Some(slug) = route_slug
      && state.route_slug_map.contains_key(slug)
    {
      return Err(TenantErr::Conflict);
    }
    let child_name: Box<str> = name.into();
    let path = parent_path.push(child_id)?;
    let now = state.clock_ms;
    let local_gate = TenantGate {
      suspended: false,
      require_tls: parent_gate.require_tls,
      quota_exceeded: false,
      engine_mask: parent_gate.engine_mask,
      timeout_ceiling: timeout.or(parent_gate.timeout_ceiling),
      epoch: Epoch::new(1),
      has_local_rule_mask: EngineMask::EMPTY,
      has_subtree_sys_rule: parent_gate.has_subtree_sys_rule,
    };
    let slug_box: Option<Box<str>> = route_slug.map(Box::from);
    if let Some(ref slug) = slug_box {
      state.route_slug_map.insert(slug.clone(), child_id);
    }
    state
      .tenant_name_map
      .entry(child_name.clone())
      .or_insert(child_id);
    let rec = TenantRecord {
      name: child_name,
      route_slug: slug_box,
      path,
      local_gate,
      generation: 1,
      destroy_state: DestroyState::Active,
      max_conn: None,
      child_limit,
      resource_limit: parent_res_limit,
      home_region: parent_home,
      jurisdiction_tag: parent_jurisdiction,
      jurisdiction_custom: parent_custom,
      default_kek_id: parent_kek,
      created_ms: now,
      updated_ms: now,
    };
    let meta = rec.to_meta(child_id);
    state.tenant_map.insert(child_id, rec);
    Ok(meta)
  }

  async fn mutate_tenant<F>(
    &self,
    caller: TenantId,
    target: TenantId,
    mutate: F,
  ) -> TenantResult<TenantMeta>
  where
    F: FnOnce(&mut TenantMeta),
  {
    let mut state = self.state.borrow_mut();
    let old = state
      .tenant_map
      .get(&target)
      .ok_or(TenantErr::NotFound)?
      .to_meta(target);
    if !old.managed_by(caller) {
      return Err(TenantErr::PermissionDenied);
    }
    let mut next = old.clone();
    mutate(&mut next);
    if next.tenant_id != old.tenant_id
      || next.parent_id != old.parent_id
      || next.ancestor_li != old.ancestor_li
      || next.created_ms != old.created_ms
    {
      return Err(TenantErr::InvalidRow(Box::from(
        "tenant identity and ancestry are immutable",
      )));
    }
    if next.epoch != old.epoch {
      return Err(TenantErr::Conflict);
    }
    if next.name.trim().is_empty() {
      return Err(TenantErr::InvalidRow(Box::from(
        "tenant name cannot be empty",
      )));
    }
    if let Some(ref slug) = next.route_slug
      && !is_valid_route_slug(slug)
    {
      return Err(TenantErr::InvalidArgument("invalid tenant route slug"));
    }
    if next.name != old.name
      && state
        .tenant_name_map
        .get(next.name.as_str())
        .is_some_and(|existing| *existing != target)
    {
      return Err(TenantErr::Conflict);
    }
    if next.route_slug != old.route_slug {
      if let Some(ref new_slug) = next.route_slug
        && state.route_slug_map.contains_key(new_slug.as_str())
      {
        return Err(TenantErr::Conflict);
      }
      if let Some(ref old_slug) = old.route_slug {
        state.route_slug_map.remove(old_slug.as_str());
      }
      if let Some(ref new_slug) = next.route_slug {
        state
          .route_slug_map
          .insert(Box::from(new_slug.as_str()), target);
      }
    }
    next.epoch = old
      .epoch
      .checked_add(1)
      .ok_or(TenantErr::InvalidRow(Box::from("tenant epoch exhausted")))?;
    if next.name != old.name {
      if state.tenant_name_map.get(old.name.as_str()) == Some(&target) {
        state.tenant_name_map.remove(old.name.as_str());
      }
      state
        .tenant_name_map
        .insert(Box::from(next.name.as_str()), target);
    }
    next.updated_ms = state.clock_ms;
    let updated_gate = next.gate();
    let rec = state
      .tenant_map
      .get_mut(&target)
      .ok_or(TenantErr::NotFound)?;
    rec.name = Box::from(next.name.as_str());
    rec.route_slug = next.route_slug.as_deref().map(Box::from);
    rec.local_gate = updated_gate;
    rec.generation = rec.generation.saturating_add(1);
    rec.child_limit = next.child_limit;
    rec.resource_limit = next.resource_limit;
    rec.home_region = next.home_region;
    rec.jurisdiction_tag = next.jurisdiction_tag;
    rec.jurisdiction_custom = next.jurisdiction_custom;
    rec.default_kek_id = next.default_kek_id;
    rec.updated_ms = next.updated_ms;
    Ok(next)
  }

  async fn set_suspended(
    &self,
    caller: TenantId,
    target: TenantId,
    suspended: bool,
  ) -> TenantResult<TenantMeta> {
    if target.is_root() && suspended {
      return Err(TenantErr::PermissionDenied);
    }
    self
      .mutate_tenant(caller, target, |meta| meta.suspended = suspended)
      .await
  }

  async fn collect_subtree_postorder(&self, root_id: TenantId) -> TenantResult<Vec<TenantId>> {
    let state = self.state.borrow();
    if !state.tenant_map.contains_key(&root_id) {
      return Err(TenantErr::NotFound);
    }
    let mut order = state.subtree_id_li(root_id);
    order.reverse();
    Ok(order)
  }

  async fn pending_retire_resources_of(
    &self,
    tenant_id: TenantId,
  ) -> TenantResult<Vec<PendingRetireResource>> {
    Ok(
      self
        .state
        .borrow()
        .pending_retire_map
        .get(&tenant_id)
        .cloned()
        .unwrap_or_default(),
    )
  }

  async fn finish_tenant_destroy_with_hub<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
    reclaim_token: u64,
    deadline: Option<DeadlineMs>,
  ) -> TenantResult<()> {
    let subtree = self.collect_subtree_postorder(tenant_id).await?;
    for node_id in subtree {
      let pending = self.pending_retire_resources_of(node_id).await?;
      if pending
        .iter()
        .any(|resource| !hub.is_registered(resource.engine()))
      {
        return Err(TenantErr::EngineNotRegistered);
      }
    }
    self
      .finish_tenant_destroy(tenant_id, reclaim_token, deadline)
      .await
  }

  async fn issue_api_token(&self, req: ApiTokenIssueReq<'_>) -> TenantResult<ApiTokenIssued> {
    token::issue_api_token(self, req).await
  }

  async fn list_api_tokens(&self, req: ApiTokenListReq) -> TenantResult<Vec<ApiTokenInfo>> {
    token::list_api_tokens(self, req).await
  }

  async fn revoke_api_token(&self, req: ApiTokenRevokeReq) -> TenantResult<bool> {
    token::revoke_api_token(self, req).await
  }

  async fn verify_api_token(&self, req: ApiTokenVerifyReq<'_>) -> TenantResult<ApiTokenPrincipal> {
    token::verify_api_token(self, req).await
  }
}

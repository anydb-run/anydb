//! Zero-`dyn` [`TenantPlaneSpi`] implementation for [`TenantPlane`].

use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{
  AllocCategory, ApiTokenInfo, ApiTokenIssueReq, ApiTokenIssued, ApiTokenListReq,
  ApiTokenPrincipal, ApiTokenRevokeReq, ApiTokenVerifyReq, AuthorizeSyncReq, ConnLease,
  ConnLeaseReq, CreateChildReq, EngineChain, EngineHub, PendingRetireResource, TenantErr,
  TenantGate, TenantMeta, TenantPlaneSpi, TenantResult, ValkeyBinding, ValkeyOp,
};
use anydb_spi_type::{DeadlineMs, EngineMask, PrincipalId, ResourceId, TenantId};
use anydb_store::KvRelEngine;
use hio_sync::AbortToken;

use crate::plane::TenantPlane;

impl<S: KvStore + Clone> TenantPlaneSpi for TenantPlane<S> {
  type Store = S;
  type Rel = KvRelEngine<S>;
  type Guard = ();

  #[inline]
  fn store(&self) -> &Self::Store {
    TenantPlane::store(self)
  }

  #[inline]
  fn rel(&self) -> &Self::Rel {
    TenantPlane::rel(self)
  }

  async fn authorize_with_sync<F>(
    &self,
    req: AuthorizeSyncReq<'_>,
    can_refresh: F,
  ) -> TenantResult<bool>
  where
    F: Fn() -> bool,
  {
    TenantPlane::authorize_with_sync(
      self,
      req.session,
      req.resource_id,
      req.cap,
      req.deadline,
      req.abort,
      can_refresh,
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
    TenantPlane::acquire_conn_lease_with_req(self, req, deadline, abort, can_refresh).await
  }

  async fn acquire_conn_lease_authoritative<F>(
    &self,
    req: ConnLeaseReq,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
    can_refresh: F,
  ) -> TenantResult<ConnLease>
  where
    F: Fn() -> bool,
  {
    TenantPlane::acquire_conn_lease_authoritative(self, req, deadline, abort, can_refresh).await
  }

  #[inline]
  fn confirm_cdc_sync(&self) {
    TenantPlane::confirm_cdc_sync(self);
  }

  async fn apply_cdc_page(&self, key_li: &[&[u8]]) -> TenantResult<usize> {
    TenantPlane::apply_cdc_keys(self, key_li)
      .await
      .map_err(TenantErr::from)
  }

  #[inline]
  fn gate_is_stale(&self) -> bool {
    TenantPlane::gate_is_stale(self)
  }

  #[inline]
  fn cached_gate_if_present(&self, tenant_id: TenantId) -> Option<TenantGate> {
    TenantPlane::cached_gate_if_present(self, tenant_id)
  }

  #[inline]
  fn cached_gate(&self, tenant_id: TenantId) -> TenantGate {
    TenantPlane::cached_gate(self, tenant_id)
  }

  async fn load_gate(&self, tenant_id: TenantId) -> TenantResult<TenantGate> {
    TenantPlane::load_gate(self, tenant_id)
      .await
      .map_err(TenantErr::from)
  }

  #[inline]
  fn check_gate_fresh(&self, tenant_id: TenantId) -> TenantResult<TenantGate> {
    TenantPlane::check_gate_fresh(self, tenant_id).map_err(TenantErr::from)
  }

  async fn refresh_gate(&self, meta: &TenantMeta) -> TenantResult<TenantGate> {
    TenantPlane::refresh_gate(self, meta)
      .await
      .map_err(TenantErr::from)
  }

  async fn is_bootstrap_completed(&self) -> TenantResult<bool> {
    TenantPlane::is_bootstrap_completed(self)
      .await
      .map_err(TenantErr::from)
  }

  async fn bootstrap_root(&self, engine_mask: EngineMask) -> TenantResult<TenantMeta> {
    TenantPlane::bootstrap_root(self, engine_mask)
      .await
      .map_err(TenantErr::from)
  }

  async fn alloc_id(&self, category: AllocCategory) -> TenantResult<u64> {
    TenantPlane::alloc_id(self, category)
      .await
      .map_err(TenantErr::from)
  }

  async fn alloc_global_u8(&self, category: u8) -> TenantResult<u64> {
    TenantPlane::alloc_global_u8(self, category)
      .await
      .map_err(TenantErr::from)
  }

  #[inline]
  fn cached_tenant(&self, tenant_id: TenantId) -> Option<TenantMeta> {
    TenantPlane::cached_tenant(self, tenant_id)
  }

  async fn load_tenant(&self, tenant_id: TenantId) -> TenantResult<Option<TenantMeta>> {
    TenantPlane::load_tenant(self, tenant_id)
      .await
      .map_err(TenantErr::from)
  }

  async fn resolve_tenant_name(&self, raw: &str) -> TenantResult<Option<TenantId>> {
    TenantPlane::resolve_tenant_name(self, raw)
      .await
      .map_err(TenantErr::from)
  }

  async fn create_child(&self, req: CreateChildReq<'_>) -> TenantResult<TenantMeta> {
    TenantPlane::create_child(
      self,
      req.caller,
      req.parent_id,
      req.name,
      req.route_slug,
      req.requested,
      req.timeout,
    )
    .await
    .map_err(TenantErr::from)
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
    TenantPlane::mutate_tenant(self, caller, target, mutate)
      .await
      .map_err(TenantErr::from)
  }

  async fn set_suspended(
    &self,
    caller: TenantId,
    target: TenantId,
    suspended: bool,
  ) -> TenantResult<TenantMeta> {
    TenantPlane::set_suspended(self, caller, target, suspended)
      .await
      .map_err(TenantErr::from)
  }

  async fn collect_subtree_postorder(&self, root_id: TenantId) -> TenantResult<Vec<TenantId>> {
    TenantPlane::collect_subtree_postorder(self, root_id)
      .await
      .map_err(TenantErr::from)
  }

  async fn pending_retire_resources_of(
    &self,
    tenant_id: TenantId,
  ) -> TenantResult<Vec<PendingRetireResource>> {
    let list = TenantPlane::pending_retire_resources_of(self, tenant_id).await?;
    Ok(list.into_iter().map(|r| r.pending_retire()).collect())
  }

  async fn finish_tenant_destroy_with_hub<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
    reclaim_token: u64,
    deadline: Option<DeadlineMs>,
  ) -> TenantResult<()> {
    TenantPlane::finish_tenant_destroy_with_hub(self, hub, tenant_id, reclaim_token, deadline).await
  }

  async fn issue_api_token(&self, req: ApiTokenIssueReq<'_>) -> TenantResult<ApiTokenIssued> {
    TenantPlane::issue_api_token(self, req)
      .await
      .map_err(TenantErr::from)
  }

  async fn list_api_tokens(&self, req: ApiTokenListReq) -> TenantResult<Vec<ApiTokenInfo>> {
    TenantPlane::list_api_tokens(self, req)
      .await
      .map_err(TenantErr::from)
  }

  async fn revoke_api_token(&self, req: ApiTokenRevokeReq) -> TenantResult<bool> {
    TenantPlane::revoke_api_token(self, req)
      .await
      .map_err(TenantErr::from)
  }

  async fn verify_api_token(&self, req: ApiTokenVerifyReq<'_>) -> TenantResult<ApiTokenPrincipal> {
    TenantPlane::verify_api_token(self, req)
      .await
      .map_err(TenantErr::from)
  }

  async fn valkey_control(
    &self,
    tenant: TenantId,
    caller: PrincipalId,
    op: ValkeyOp,
  ) -> TenantResult<ResourceId> {
    self
      .manage_valkey(tenant, caller, op)
      .await
      .map_err(TenantErr::from)
  }
  async fn valkey_binding(&self, session: &ApiTokenPrincipal) -> TenantResult<ValkeyBinding> {
    self.resolve_valkey(session).await.map_err(TenantErr::from)
  }
}

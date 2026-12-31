//! Zero-`dyn` static control-plane trait decoupling database engines from `anydb_tenant`.

use core::{
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
};

use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, PrincipalId, ResourceId, TenantId};
use hio_sync::AbortToken;

use crate::{
  AllocCategory, AuthSession, CapMask, ConnLease, ConnLeaseReq, EngineAuthSpi, EngineChain,
  EngineHub, LeaseRenewSpi, PendingRetireResource, TenantDestroySpi, TenantErr, TenantGate,
  TenantMeta, TenantResult,
};

/// Request to issue one self-routing `adb1` API token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiTokenIssueReq<'a> {
  /// Owning tenant of the token.
  pub tenant_id: TenantId,
  /// Authenticated principal performing the issuance.
  pub caller_principal_id: PrincipalId,
  /// Optional capability scope already applied to the caller token.
  pub caller_scope: Option<CapMask>,
  /// Optional engine scope already applied to the caller token.
  pub caller_engine_mask: Option<EngineMask>,
  /// Optional resource scope already applied to the caller token.
  pub caller_resource_id: Option<ResourceId>,
  /// Target `db_user` of the token, defaulting to the caller principal.
  pub principal_id: Option<PrincipalId>,
  /// Human-readable label stored in the token verifier.
  pub label: &'a str,
  /// Engines this token may authenticate against.
  pub engine_mask: EngineMask,
  /// Maximum capability bits this token may carry.
  pub cap_mask: CapMask,
  /// Optional resource scope narrowing the token.
  pub resource_id: Option<ResourceId>,
  /// Optional expiration timestamp in epoch milliseconds.
  pub expires_ms: Option<u64>,
}

/// Metadata of one API token created by [`TenantPlaneSpi::issue_api_token`].
#[derive(Clone, PartialEq, Eq)]
pub struct ApiTokenIssued {
  /// Allocated credential identifier.
  pub credential_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Bound principal identifier.
  pub principal_id: PrincipalId,
  /// Stored token label.
  pub label: String,
  /// Engine scope mask.
  pub engine_mask: EngineMask,
  /// Capability scope mask.
  pub cap_mask: CapMask,
  /// Optional resource scope.
  pub resource_id: Option<ResourceId>,
  /// Creation timestamp in epoch milliseconds.
  pub created_ms: u64,
  /// Optional expiration timestamp in epoch milliseconds.
  pub expires_ms: Option<u64>,
  /// One-time plaintext token returned only on creation.
  pub token: String,
}

impl Debug for ApiTokenIssued {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("ApiTokenIssued")
      .field("credential_id", &self.credential_id)
      .field("tenant_id", &self.tenant_id)
      .field("principal_id", &self.principal_id)
      .field("label", &self.label)
      .field("engine_mask", &self.engine_mask)
      .field("cap_mask", &self.cap_mask)
      .field("resource_id", &self.resource_id)
      .field("created_ms", &self.created_ms)
      .field("expires_ms", &self.expires_ms)
      .field("token", &"[REDACTED]")
      .finish()
  }
}

/// Request to list API token metadata for one tenant or principal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiTokenListReq {
  /// Owning tenant of the listing.
  pub tenant_id: TenantId,
  /// Authenticated principal performing the query.
  pub caller_principal_id: PrincipalId,
  /// Optional capability scope already applied to the caller token.
  pub caller_scope: Option<CapMask>,
  /// Optional engine scope already applied to the caller token.
  pub caller_engine_mask: Option<EngineMask>,
  /// Optional resource scope already applied to the caller token.
  pub caller_resource_id: Option<ResourceId>,
  /// Optional principal filter; ordinary callers are always limited to themselves.
  pub principal_id: Option<PrincipalId>,
}

/// Secret-free metadata of one stored API token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiTokenInfo {
  /// Credential identifier.
  pub credential_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Bound principal identifier.
  pub principal_id: PrincipalId,
  /// Stored token label.
  pub label: String,
  /// Engine scope mask.
  pub engine_mask: EngineMask,
  /// Capability scope mask.
  pub cap_mask: CapMask,
  /// Optional resource scope.
  pub resource_id: Option<ResourceId>,
  /// Creation timestamp in epoch milliseconds.
  pub created_ms: u64,
  /// Optional expiration timestamp in epoch milliseconds.
  pub expires_ms: Option<u64>,
  /// Optional last-used timestamp in epoch milliseconds.
  pub last_used_ms: Option<u64>,
  /// Whether the credential is currently enabled.
  pub enabled: bool,
}

/// Request to revoke one API token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiTokenRevokeReq {
  /// Owning tenant of the token.
  pub tenant_id: TenantId,
  /// Authenticated principal performing the revocation.
  pub caller_principal_id: PrincipalId,
  /// Optional capability scope already applied to the caller token.
  pub caller_scope: Option<CapMask>,
  /// Optional engine scope already applied to the caller token.
  pub caller_engine_mask: Option<EngineMask>,
  /// Optional resource scope already applied to the caller token.
  pub caller_resource_id: Option<ResourceId>,
  /// Credential identifier to disable.
  pub credential_id: u64,
}

/// Request to verify one self-routing `adb1` API token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiTokenVerifyReq<'a> {
  /// Raw Bearer token string.
  pub token: &'a str,
  /// Target engine whose gate and token scope must allow the request.
  pub engine_id: EngineId,
  /// Capability bits required by the route.
  pub required_cap: CapMask,
  /// Whether only a root-tenant `CAP_CLUSTER_ADMIN` principal may proceed.
  pub require_root_cluster_admin: bool,
  /// Optional resource identifier requested by the route.
  pub resource_id: Option<ResourceId>,
}

/// Verified API token principal snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiTokenPrincipal {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Bound principal identifier.
  pub principal_id: PrincipalId,
  /// Credential identifier that authenticated the call.
  pub credential_id: u64,
  /// Effective capability intersection of principal grant and token scope.
  pub effective_cap: CapMask,
  /// Engine scope of the token.
  pub engine_mask: EngineMask,
  /// Optional resource scope of the token.
  pub resource_id: Option<ResourceId>,
  /// Stored token label.
  pub label: String,
}

/// Pass-by-value request for [`TenantPlaneSpi::authorize_with_sync`].
pub struct AuthorizeSyncReq<'a> {
  /// Session whose tenant, principal, engine, and capability mask are checked.
  pub session: &'a AuthSession,
  /// Resource identifier that `cap` must be granted on.
  pub resource_id: ResourceId,
  /// Capability mask required for the access check.
  pub cap: CapMask,
  /// Optional deadline in milliseconds for the check.
  pub deadline: Option<DeadlineMs>,
  /// Abort token observed by the check.
  pub abort: &'a AbortToken,
}

/// Pass-by-value request for [`TenantPlaneSpi::create_child`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CreateChildReq<'a> {
  /// Tenant performing the creation and authorizing subtree authority.
  pub caller: TenantId,
  /// Parent tenant under which the child is created.
  pub parent_id: TenantId,
  /// New tenant name.
  pub name: &'a str,
  /// Optional globally unique route slug.
  pub route_slug: Option<&'a str>,
  /// Optional caller-requested child tenant identifier.
  pub requested: Option<TenantId>,
  /// Optional timeout ceiling in milliseconds overriding the parent gate.
  pub timeout: Option<u64>,
}

/// Static-dispatch tenant control-plane SPI implemented by `TenantPlane`
/// and mock control planes.
pub trait TenantPlaneSpi: EngineAuthSpi + LeaseRenewSpi + TenantDestroySpi {
  /// Underlying KV store backend bound to this plane.
  type Store;
  /// Relational table/transaction engine bound to this plane.
  type Rel;
  /// Optional scoped guard handle produced by control-plane checks.
  type Guard;

  /// Borrows the backing KV store.
  fn store(&self) -> &Self::Store;

  /// Borrows the mounted relational static-table engine.
  fn rel(&self) -> &Self::Rel;

  /// Authorizes `cap` on `resource_id`, refreshing CDC freshness when `can_refresh` certifies no gap.
  fn authorize_with_sync<F>(
    &self,
    req: AuthorizeSyncReq<'_>,
    can_refresh: F,
  ) -> impl Future<Output = TenantResult<bool>>
  where
    F: Fn() -> bool;

  /// Acquires a connection lease from [`ConnLeaseReq`] while respecting CDC freshness.
  fn acquire_conn_lease_with_req<F>(
    &self,
    req: ConnLeaseReq,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
    can_refresh: F,
  ) -> impl Future<Output = TenantResult<ConnLease>>
  where
    F: Fn() -> bool;

  /// Acquires a connection lease from the authoritative gate after the caller
  /// verified no CDC gap is open, rebuilding stale or uncached gate chains
  /// from committed metadata before re-checking the effective gate.
  fn acquire_conn_lease_authoritative<F>(
    &self,
    req: ConnLeaseReq,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
    can_refresh: F,
  ) -> impl Future<Output = TenantResult<ConnLease>>
  where
    F: Fn() -> bool,
  {
    self.acquire_conn_lease_with_req(req, deadline, abort, can_refresh)
  }

  /// Marks the local core gate cache synchronized with the latest tenant CDC batch.
  fn confirm_cdc_sync(&self);

  /// Applies one ordered CDC key slice onto local tenant/rule caches.
  fn apply_cdc_page(&self, key_li: &[&[u8]]) -> impl Future<Output = TenantResult<usize>>;

  /// Returns whether local gate CDC synchronization has exceeded its staleness ceiling.
  fn gate_is_stale(&self) -> bool;

  /// Returns the cached gate for `tenant_id` when resident on this core.
  fn cached_gate_if_present(&self, tenant_id: TenantId) -> Option<TenantGate>;

  /// Returns the cached gate for `tenant_id`, failing closed when absent.
  fn cached_gate(&self, tenant_id: TenantId) -> TenantGate;

  /// Loads and caches the effective gate chain for `tenant_id`.
  fn load_gate(&self, tenant_id: TenantId) -> impl Future<Output = TenantResult<TenantGate>>;

  /// Returns the effective gate if CDC is fresh, or [`crate::TenantErr::GateBlocked`] when stale.
  fn check_gate_fresh(&self, tenant_id: TenantId) -> TenantResult<TenantGate>;

  /// Refreshes cached gate state from a freshly loaded [`TenantMeta`].
  fn refresh_gate(&self, meta: &TenantMeta) -> impl Future<Output = TenantResult<TenantGate>>;

  /// Checks whether atomic root bootstrap has completed.
  fn is_bootstrap_completed(&self) -> impl Future<Output = TenantResult<bool>>;

  /// Ensures the root tenant (`id = 1`) and default seeds exist.
  fn bootstrap_root(
    &self,
    engine_mask: EngineMask,
  ) -> impl Future<Output = TenantResult<TenantMeta>>;

  /// Allocates one globally monotonic identifier for `category`.
  fn alloc_id(&self, category: AllocCategory) -> impl Future<Output = TenantResult<u64>>;

  /// Allocates one globally monotonic identifier for a single-byte `global_alloc` category code.
  fn alloc_global_u8(&self, category: u8) -> impl Future<Output = TenantResult<u64>>;

  /// Returns cached tenant metadata when resident on this core.
  fn cached_tenant(&self, tenant_id: TenantId) -> Option<TenantMeta>;

  /// Loads one tenant descriptor by identifier.
  fn load_tenant(
    &self,
    tenant_id: TenantId,
  ) -> impl Future<Output = TenantResult<Option<TenantMeta>>>;

  /// Resolves `#<tenant_id>`, `root`, or a globally unique route slug.
  fn resolve_tenant_name(&self, raw: &str) -> impl Future<Output = TenantResult<Option<TenantId>>>;

  /// Creates a child tenant under `parent_id`.
  fn create_child(&self, req: CreateChildReq<'_>)
  -> impl Future<Output = TenantResult<TenantMeta>>;

  /// Atomically updates one tenant descriptor after verifying caller subtree authority.
  fn mutate_tenant<F>(
    &self,
    caller: TenantId,
    target: TenantId,
    mutate: F,
  ) -> impl Future<Output = TenantResult<TenantMeta>>
  where
    F: FnOnce(&mut TenantMeta);

  /// Updates the administrative suspension flag on `target`.
  fn set_suspended(
    &self,
    caller: TenantId,
    target: TenantId,
    suspended: bool,
  ) -> impl Future<Output = TenantResult<TenantMeta>>;

  /// Collects the tenant subtree rooted at `root_id` in child-before-parent postorder.
  fn collect_subtree_postorder(
    &self,
    root_id: TenantId,
  ) -> impl Future<Output = TenantResult<Vec<TenantId>>>;

  /// Lists non-retired resources belonging to `tenant_id`.
  fn pending_retire_resources_of(
    &self,
    tenant_id: TenantId,
  ) -> impl Future<Output = TenantResult<Vec<PendingRetireResource>>>;

  /// Finishes tenant teardown against every engine registered in `hub`.
  fn finish_tenant_destroy_with_hub<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
    reclaim_token: u64,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = TenantResult<()>>;

  /// Issues one self-routing `adb1` API token and returns its plaintext secret once.
  fn issue_api_token(
    &self,
    req: ApiTokenIssueReq<'_>,
  ) -> impl Future<Output = TenantResult<ApiTokenIssued>>;

  /// Lists secret-free API token metadata visible to the caller.
  fn list_api_tokens(
    &self,
    req: ApiTokenListReq,
  ) -> impl Future<Output = TenantResult<Vec<ApiTokenInfo>>>;

  /// Disables one API token, making it fail immediately on the next verification.
  fn revoke_api_token(&self, req: ApiTokenRevokeReq) -> impl Future<Output = TenantResult<bool>>;

  /// Verifies one `adb1` API token and computes its effective capability intersection.
  fn verify_api_token(
    &self,
    req: ApiTokenVerifyReq<'_>,
  ) -> impl Future<Output = TenantResult<ApiTokenPrincipal>>;

  /// Dispatches a tenant-admin-only Valkey management operation.
  fn valkey_control(
    &self,
    _tenant: TenantId,
    _caller: PrincipalId,
    _op: crate::ValkeyOp,
  ) -> impl Future<Output = TenantResult<ResourceId>> {
    async { Err(TenantErr::EngineNotRegistered) }
  }

  /// Resolves the resource and principal grant once at authentication.
  fn valkey_binding(
    &self,
    _session: &ApiTokenPrincipal,
  ) -> impl Future<Output = TenantResult<crate::ValkeyBinding>> {
    async { Err(TenantErr::EngineNotRegistered) }
  }
}

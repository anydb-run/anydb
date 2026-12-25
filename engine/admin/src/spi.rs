//! Static-dispatch control-plane traits over R03 tables and `SessionIdentity`.

use core::future::Future;

use anydb_base::{DatabaseId, OrgId, RoleId, TimeoutBudget, UserId};
use anydb_spi_type::EngineId;

use crate::{
  error::Result,
  model::{
    AccountFrozen, AdminIdentity, DbEngine, DbGrantView, DbReceipt, DbRequest, DbView,
    MutationCommit, OrgView, Page, UsageDetail, UsageDetailRow, UsageManifest, UsageManifestRow,
    UsageReading, UserView,
  },
};

/// Request to provision a database and its default user from a request ticket.
pub struct DbCreateReq<'a, E: DbEngine> {
  pub identity: &'a AdminIdentity,
  pub req: DbRequest,
  pub engine: &'a E,
  pub name: &'a str,
  pub verifier: &'a [u8],
  pub budget: TimeoutBudget,
}

/// Request to bind an existing login role to an organization user.
pub struct UserBindReq<'a> {
  pub identity: &'a AdminIdentity,
  pub org_id: Option<OrgId>,
  pub user_id: UserId,
  pub engine: EngineId,
  pub role_id: RoleId,
  pub budget: TimeoutBudget,
}

/// Request to rotate the credential of an existing login role.
pub struct UserRotateReq<'a, E: DbEngine> {
  pub identity: &'a AdminIdentity,
  pub org_id: Option<OrgId>,
  pub engine: &'a E,
  pub role_id: RoleId,
  pub verifier: &'a [u8],
  pub budget: TimeoutBudget,
}

/// Request to register a pending monthly usage manifest.
pub struct UsagePendingReq<'a> {
  pub identity: &'a AdminIdentity,
  pub org_id: OrgId,
  pub month: u32,
  pub engine: EngineId,
  pub db_id: DatabaseId,
  pub name: &'a str,
  pub source: u64,
  pub budget: TimeoutBudget,
}

/// Request to read or validate one confirmed usage key.
pub struct UsageKeyReq<'a> {
  pub identity: &'a AdminIdentity,
  pub org_id: Option<OrgId>,
  pub month: u32,
  pub engine: EngineId,
  pub db_id: DatabaseId,
  pub budget: TimeoutBudget,
}

/// Request to read one published user usage detail.
pub struct UsageDetailReq<'a> {
  pub identity: &'a AdminIdentity,
  pub org_id: Option<OrgId>,
  pub month: u32,
  pub user_id: UserId,
  pub engine: EngineId,
  pub db_id: DatabaseId,
  pub budget: TimeoutBudget,
}

/// Request to scan published usage rows with an optional cursor page.
pub struct AdminScanReq<'a> {
  pub identity: &'a AdminIdentity,
  pub org_id: Option<OrgId>,
  pub month: Option<u32>,
  pub after: Option<&'a [u8]>,
  pub limit: usize,
  pub budget: TimeoutBudget,
}

/// Request to scan published user usage details with optional filters.
pub struct UsageDetailScanReq<'a> {
  pub identity: &'a AdminIdentity,
  pub org_id: Option<OrgId>,
  pub month: Option<u32>,
  pub user_id: Option<UserId>,
  pub after: Option<&'a [u8]>,
  pub limit: usize,
  pub budget: TimeoutBudget,
}

/// Organization and database directory operations.
pub trait OrgAdminSpi {
  /// Idempotently creates or fetches a tenant bound to `(source, binding)`.
  fn org_ensure(
    &self,
    identity: &AdminIdentity,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<OrgId>>;

  /// Suspends or resumes a tenant bound to `(source, binding)`.
  fn org_set_suspended(
    &self,
    identity: &AdminIdentity,
    source: u64,
    binding: u64,
    suspended: bool,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<MutationCommit>>;

  /// Looks up the tenant id bound to `(source, binding)`.
  fn org_get(
    &self,
    identity: &AdminIdentity,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<OrgId>>>;

  /// Reads one tenant view.
  fn org_view(
    &self,
    identity: &AdminIdentity,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<OrgView>>>;

  /// Paginates tenants visible to `identity`.
  fn org_list_page(
    &self,
    identity: &AdminIdentity,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Page<OrgView>>>;

  /// Provisions a database resource and its default owner principal from a request ticket.
  fn db_create<E: DbEngine>(
    &self,
    req: DbCreateReq<'_, E>,
  ) -> impl Future<Output = Result<DbReceipt>>;

  /// Looks up an existing database creation receipt.
  fn db_get(
    &self,
    identity: &AdminIdentity,
    req: DbRequest,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<DbReceipt>>>;

  /// Reads one database resource view by id.
  fn db_view(
    &self,
    identity: &AdminIdentity,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<DbView>>>;

  /// Paginates databases visible in the resolved target tenant.
  fn db_list_page(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Page<DbView>>>;

  /// Paginates principals granted access to one database resource.
  fn db_user_page(
    &self,
    identity: &AdminIdentity,
    db_id: DatabaseId,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Page<UserView>>>;

  /// Paginates database resources granted to one principal.
  fn user_db_page(
    &self,
    identity: &AdminIdentity,
    user_id: UserId,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Page<DbView>>>;
}

/// Organization principal and database admission grant operations.
pub trait UserAdminSpi {
  /// Creates a tenant principal record and returns its identifier and commit timestamp.
  fn user_create(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    name: &str,
    dedicated_db: Option<DatabaseId>,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<(UserId, MutationCommit)>>;

  /// Binds an existing role (`principal_member` + `principal_pg`) to a user principal.
  fn user_bind(&self, req: UserBindReq<'_>) -> impl Future<Output = Result<MutationCommit>>;

  /// Rotates the credential of an existing principal.
  fn user_rotate<E: DbEngine>(
    &self,
    req: UserRotateReq<'_, E>,
  ) -> impl Future<Output = Result<MutationCommit>>;

  /// Enables or disables a tenant principal.
  fn user_set_disabled(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    user_id: UserId,
    disabled: bool,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<MutationCommit>>;

  /// Reads one principal view by id.
  fn user_view(
    &self,
    identity: &AdminIdentity,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<UserView>>>;

  /// Paginates principals in the resolved target tenant.
  fn user_list_page(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Page<UserView>>>;

  /// Grants one principal admission (`GrantRow`) to one database resource.
  fn db_grant(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    db_id: DatabaseId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<MutationCommit>>;

  /// Revokes one principal's admission (`GrantRow`) from one database resource.
  fn db_revoke(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    db_id: DatabaseId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<MutationCommit>>;

  /// Lists all explicit database grants in the resolved target tenant.
  fn db_grant_list(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<DbGrantView>>>;
}

/// Management account freeze marker operations backed by R03 `principal.frozen`.
pub trait FrozenAdminSpi {
  /// Marks a management login as frozen for `org_id` (platform only).
  fn freeze_account(
    &self,
    identity: &AdminIdentity,
    login: &str,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>>;

  /// Unfreezes `(org_id, login)` (platform only).
  fn unfreeze_account(
    &self,
    identity: &AdminIdentity,
    login: &str,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>>;

  /// Reads whether `(org_id, login)` is frozen, returning `org_id` on a hit.
  fn get_frozen_org(
    &self,
    identity: &AdminIdentity,
    login: &str,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<u64>>>;

  /// Paginates frozen accounts visible to `identity`.
  fn list_frozen_page(
    &self,
    identity: &AdminIdentity,
    after: Option<&[u8]>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Page<AccountFrozen>>>;
}

/// Published monthly usage snapshot and gap recovery operations over R03 `usage_pub` (`13`).
pub trait UsageAdminSpi {
  /// Idempotently registers a pending monthly manifest row (platform only).
  fn publish_pending_usage(&self, req: UsagePendingReq<'_>) -> impl Future<Output = Result<bool>>;

  /// Atomically publishes user details and the whole-database manifest in one transaction (platform only).
  fn publish_database_usage(
    &self,
    identity: &AdminIdentity,
    receipt: &DbReceipt,
    month: u32,
    share_li: &[(u64, UsageReading)],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>>;

  /// Reads and validates one published database manifest.
  fn get_usage_manifest(
    &self,
    req: UsageKeyReq<'_>,
  ) -> impl Future<Output = Result<Option<UsageManifest>>>;

  /// Reads and validates one published user detail against its manifest watermark.
  fn get_usage_detail(
    &self,
    req: UsageDetailReq<'_>,
  ) -> impl Future<Output = Result<Option<UsageManifestDetail>>>;

  /// Scans published database usage manifests matching optional filters.
  fn scan_usage_manifest(
    &self,
    req: AdminScanReq<'_>,
  ) -> impl Future<Output = Result<Page<UsageManifestRow>>>;

  /// Scans published user usage details matching optional filters.
  fn scan_usage_detail(
    &self,
    req: UsageDetailScanReq<'_>,
  ) -> impl Future<Output = Result<Page<UsageDetailRow>>>;
}

/// Confirmed per-user detail paired with its effective manifest watermark.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UsageManifestDetail {
  /// Resource is pending confirmation; only display name is available.
  Pending,
  /// Confirmed user detail clipped to manifest watermark.
  Confirmed(UsageDetail),
}

/// Complete protocol-neutral control-plane capability bundle.
pub trait AdminPlaneSpi: OrgAdminSpi + UserAdminSpi + FrozenAdminSpi + UsageAdminSpi {}

impl<T> AdminPlaneSpi for T where T: OrgAdminSpi + UserAdminSpi + FrozenAdminSpi + UsageAdminSpi {}

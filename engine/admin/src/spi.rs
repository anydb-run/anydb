//! Static-dispatch control-plane traits shared across database engines.
//!
//! Every trait uses RPITIT (`impl Future<Output = ...>`) with zero `dyn`
//! dispatch, keeping all execution strictly `!Send` inside one `hio` worker or
//! infra core.

use core::{future::Future, num::NonZeroU32};

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UserId};
use anydb_org::{DbEngine, DbReceipt, DbRequest};
use anydb_usage::{GapEvidence, RecoveryReport};
use hio_sync::AbortToken;

use crate::{
  error::Result,
  model::{
    AccountFrozen, AdminIdentity, Bill, BillEntryRow, CpuGroup, DbGrantView, DbView,
    MutationCommit, OrgCpuGroup, OrgView, Page, Payment, PaymentEntryRow, UsageDetail,
    UsageDetailRow, UsageManifest, UsageManifestRow, UsageReading, UsageVersion, UserCpuGroup,
    UserView,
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
  pub engine: EngineKind,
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
  pub engine: EngineKind,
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
  pub engine: EngineKind,
  pub db_id: DatabaseId,
  pub budget: TimeoutBudget,
}

/// Request to read one published user usage detail.
pub struct UsageDetailReq<'a> {
  pub identity: &'a AdminIdentity,
  pub org_id: Option<OrgId>,
  pub month: u32,
  pub user_id: UserId,
  pub engine: EngineKind,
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

/// Request to publish or update one database bill.
pub struct BillPublishReq<'a> {
  pub identity: &'a AdminIdentity,
  pub org_id: OrgId,
  pub month: u32,
  pub engine: EngineKind,
  pub db_id: DatabaseId,
  pub bill: &'a Bill,
  pub budget: TimeoutBudget,
}

/// Request to read the confirmed usage version stamp for one database.
pub struct UsageVersionReq<'a> {
  pub identity: &'a AdminIdentity,
  pub org_id: OrgId,
  pub month: u32,
  pub engine: EngineKind,
  pub db_id: DatabaseId,
  pub budget: TimeoutBudget,
}

/// Organization and database directory operations.
pub trait OrgAdminSpi {
  /// Idempotently creates or fetches an organization bound to `(source, binding)`.
  fn org_ensure(
    &self,
    identity: &AdminIdentity,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<OrgId>>;

  /// Suspends or resumes an organization bound to `(source, binding)`.
  fn org_set_suspended(
    &self,
    identity: &AdminIdentity,
    source: u64,
    binding: u64,
    suspended: bool,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<MutationCommit>>;

  /// Looks up the organization id bound to `(source, binding)`.
  fn org_get(
    &self,
    identity: &AdminIdentity,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<OrgId>>>;

  /// Reads one organization view.
  fn org_view(
    &self,
    identity: &AdminIdentity,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<OrgView>>>;

  /// Paginates organizations visible to `identity`.
  fn org_list_page(
    &self,
    identity: &AdminIdentity,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Page<OrgView>>>;

  /// Provisions a database and its default user from a request ticket.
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

  /// Reads one database view by id.
  fn db_view(
    &self,
    identity: &AdminIdentity,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<DbView>>>;

  /// Paginates databases visible in the resolved target organization.
  fn db_list_page(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Page<DbView>>>;

  /// Paginates users granted access to one database.
  fn db_user_page(
    &self,
    identity: &AdminIdentity,
    db_id: DatabaseId,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Page<UserView>>>;

  /// Paginates databases granted to one user.
  fn user_db_page(
    &self,
    identity: &AdminIdentity,
    user_id: UserId,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Page<DbView>>>;
}

/// Organization user and database admission grant operations.
pub trait UserAdminSpi {
  /// Creates an organization user record and returns its identifier and commit timestamp.
  fn user_create(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    name: &str,
    dedicated_db: Option<DatabaseId>,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<(UserId, MutationCommit)>>;

  /// Binds an existing login role to an organization user.
  fn user_bind(
    &self,
    req: UserBindReq<'_>,
  ) -> impl Future<Output = Result<MutationCommit>>;

  /// Rotates the credential of an existing login role.
  fn user_rotate<E: DbEngine>(
    &self,
    req: UserRotateReq<'_, E>,
  ) -> impl Future<Output = Result<MutationCommit>>;

  /// Enables or disables an organization user.
  fn user_set_disabled(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    user_id: UserId,
    disabled: bool,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<MutationCommit>>;

  /// Reads one user view by id.
  fn user_view(
    &self,
    identity: &AdminIdentity,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<UserView>>>;

  /// Paginates users in the resolved target organization.
  fn user_list_page(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Page<UserView>>>;

  /// Grants one user admission to one database.
  fn db_grant(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    db_id: DatabaseId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<MutationCommit>>;

  /// Revokes one user's admission from one database.
  fn db_revoke(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    db_id: DatabaseId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<MutationCommit>>;

  /// Lists all explicit database grants in the resolved target organization.
  fn db_grant_list(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<DbGrantView>>>;
}

/// CPU group definition, org authorization and user selection operations.
pub trait GroupAdminSpi {
  /// Idempotently seeds missing default CPU groups without overwriting operator edits.
  fn init_default_groups(
    &self,
    identity: &AdminIdentity,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Creates or updates a CPU group limit (platform only).
  fn set_group(
    &self,
    identity: &AdminIdentity,
    group_id: u32,
    cpu_ms: u32,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Deletes a CPU group definition (platform only).
  fn delete_group(
    &self,
    identity: &AdminIdentity,
    group_id: u32,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>>;

  /// Reads one CPU group definition.
  fn get_group(
    &self,
    group_id: u32,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<CpuGroup>>>;

  /// Paginates all CPU group definitions.
  fn list_group_page(
    &self,
    after: Option<u32>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Page<CpuGroup>>>;

  /// Grants a CPU group to an organization (platform only).
  fn grant_org_group(
    &self,
    identity: &AdminIdentity,
    org_id: OrgId,
    group_id: u32,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>>;

  /// Revokes a CPU group from an organization (platform only).
  fn revoke_org_group(
    &self,
    identity: &AdminIdentity,
    org_id: OrgId,
    group_id: u32,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>>;

  /// Lists all CPU groups granted to an organization.
  fn list_org_group(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<OrgCpuGroup>>>;

  /// Atomically selects a granted CPU group for one active organization user.
  fn add_user_group(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    user_id: UserId,
    group_id: u32,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>>;

  /// Removes a CPU group selection for one organization user.
  fn remove_user_group(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    user_id: UserId,
    group_id: u32,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>>;

  /// Lists CPU group selections visible to `identity`.
  fn list_user_group(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    user_id: Option<UserId>,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<UserCpuGroup>>>;

  /// Computes the effective statement CPU limit in milliseconds for `owner`.
  fn effective_cpu_ms(
    &self,
    owner: Option<(OrgId, UserId)>,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u32>>;

  /// Sets the platform-authorized relative scheduling weight of an organization.
  fn set_org_weight(
    &self,
    identity: &AdminIdentity,
    org_id: OrgId,
    weight: u32,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Reads the effective relative scheduling weight of `org_id`.
  fn effective_org_weight(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<NonZeroU32>>;
}

/// Management account freeze marker operations.
pub trait FrozenAdminSpi {
  /// Marks a management login as frozen for `org_id` (platform only).
  fn freeze_account(
    &self,
    identity: &AdminIdentity,
    login: &str,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>>;

  /// Removes the freeze marker for `(org_id, login)` (platform only).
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
  ///
  /// `after` is the opaque key suffix returned by the previous page.
  fn list_frozen_page(
    &self,
    identity: &AdminIdentity,
    after: Option<&[u8]>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Page<AccountFrozen>>>;
}

/// Published monthly usage snapshot and gap recovery operations.
pub trait UsageAdminSpi {
  /// Idempotently registers a pending monthly manifest row (platform only).
  fn publish_pending_usage(
    &self,
    req: UsagePendingReq<'_>,
  ) -> impl Future<Output = Result<bool>>;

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
  ///
  /// Details whose manifest is missing, pending or omits the user are
  /// filtered out; conflicting details fail with `Error::Conflict`.
  fn scan_usage_detail(
    &self,
    req: UsageDetailScanReq<'_>,
  ) -> impl Future<Output = Result<Page<UsageDetailRow>>>;

  /// Reconciles one interrupted usage source from verified original evidence (platform only).
  fn recover_usage_gap(
    &self,
    identity: &AdminIdentity,
    engine: EngineKind,
    evidence: GapEvidence,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<RecoveryReport>>;
}

/// Confirmed per-user detail paired with its effective manifest watermark.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UsageManifestDetail {
  /// Resource is pending confirmation; only display name is available.
  Pending,
  /// Confirmed user detail clipped to manifest watermark.
  Confirmed(UsageDetail),
}

/// Published monthly bill and payment ledger operations.
pub trait BillAdminSpi {
  /// Atomically publishes or updates a database bill after checking confirmed usage (platform only).
  fn publish_bill(
    &self,
    req: BillPublishReq<'_>,
  ) -> impl Future<Output = Result<bool>>;

  /// Reads and validates one bill against its referenced usage manifest.
  ///
  /// Returns `Error::Conflict` when the referenced manifest is missing,
  /// unconfirmed or its version differs from the bill reference.
  fn get_bill(
    &self,
    req: UsageKeyReq<'_>,
  ) -> impl Future<Output = Result<Option<Bill>>>;

  /// Scans and validates bill rows visible to `identity`.
  ///
  /// Every returned row is checked against its referenced manifest in the same
  /// snapshot; missing or mismatched manifests fail with `Error::Conflict`.
  fn scan_bill_page(
    &self,
    req: AdminScanReq<'_>,
  ) -> impl Future<Output = Result<Page<BillEntryRow>>>;

  /// Atomically publishes an idempotent payment record (platform only).
  fn publish_payment(
    &self,
    identity: &AdminIdentity,
    org_id: OrgId,
    month: u32,
    payment: &Payment,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>>;

  /// Reads one payment record.
  fn get_payment(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    month: u32,
    transaction: &str,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<Payment>>>;

  /// Scans payment rows visible to `identity`.
  fn scan_payment_page(
    &self,
    req: AdminScanReq<'_>,
  ) -> impl Future<Output = Result<Page<PaymentEntryRow>>>;

  /// Reads the confirmed usage version stamp for `(org_id, month, engine, db_id)`.
  fn confirmed_usage_version(
    &self,
    req: UsageVersionReq<'_>,
  ) -> impl Future<Output = Result<UsageVersion>>;
}

/// Complete protocol-neutral control-plane capability bundle.
pub trait AdminPlaneSpi:
  OrgAdminSpi + UserAdminSpi + GroupAdminSpi + FrozenAdminSpi + UsageAdminSpi + BillAdminSpi
{
}

impl<T> AdminPlaneSpi for T where
  T: OrgAdminSpi + UserAdminSpi + GroupAdminSpi + FrozenAdminSpi + UsageAdminSpi + BillAdminSpi
{
}

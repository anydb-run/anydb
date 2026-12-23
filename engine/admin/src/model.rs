//! Protocol-neutral control-plane data models and capability authorization identity.

use core::{future::Future, num::NonZeroU64};
use std::pin::Pin;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, Tso, UserId};
use anydb_rel_sys::{PrincipalPgRow, PrincipalRow, ResourceRow, TenantRow};
use anydb_spi_tenant::{CapMask, SessionIdentity};
use anydb_spi_type::{DatabaseId as SpiDatabaseId, EngineId, PrincipalId, TenantId};
use itoa::Buffer;
use serde::{Deserialize, Serialize};

use crate::{
  error::{Error, Result},
  rule::{
    bill::{parse_nonzero_u64, valid_month},
    usage::{DetailView, ManifestView, as_of_month_matches, closes_month},
  },
};

mod billing;
pub use billing::{UsageDetailRow, UsageManifestRow};

/// Capability bit allowing read-only control-plane inspection.
pub const CAP_VIEW: CapMask = CapMask::from_raw(1 << 0);
/// Capability bit granting full tenant administration inside one's own tenant.
pub const CAP_TENANT_ADMIN: CapMask = CapMask::from_raw(1 << 1);
/// Capability bit granting platform-level control-plane administration when paired with `platform`.
pub const CAP_PLATFORM_ADMIN: CapMask = CapMask::from_raw(1 << 2);

/// Boxed future returned by [`DbEngine::install`].
pub type InstallFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + 'a>>;

/// Lifecycle state of one R03 engine resource projection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum DbResourceState {
  /// Provisioning started but not yet published to routing.
  Unpublished = 1,
  /// Active and published to routing.
  Published = 0,
  /// Suspended or temporarily unavailable.
  Unavailable = 2,
  /// Retired and pending or completed purge.
  Retired = 3,
}

impl DbResourceState {
  /// Converts an R03 `ResourceRow.state` tag into [`DbResourceState`].
  #[inline]
  #[must_use]
  pub const fn from_tag(tag: u8) -> Self {
    match tag {
      0 => Self::Published,
      1 => Self::Unpublished,
      2 => Self::Unavailable,
      _ => Self::Retired,
    }
  }

  /// Returns the R03 `ResourceRow.state` byte tag.
  #[inline]
  #[must_use]
  pub const fn to_tag(self) -> u8 {
    self as u8
  }
}

/// Request ticket used to idempotently create or look up one database resource.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DbRequest {
  /// Upstream organization/source idempotency domain.
  pub source: u64,
  /// Upstream binding identifier inside `source`.
  pub binding: u64,
  /// Optional explicit tenant identifier.
  pub org_id: Option<OrgId>,
  /// Engine-scoped namespace (e.g. schema/catalog group).
  pub namespace: u64,
  /// Target database engine identifier.
  pub engine: EngineId,
}

/// Idempotent provisioning receipt returned by `db_create` / `db_get`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DbReceipt {
  /// Owning tenant identifier.
  pub org_id: OrgId,
  /// Allocated database/resource identifier.
  pub db_id: DatabaseId,
  /// Default owner principal identifier.
  pub user_id: UserId,
  /// Default credential identifier.
  pub credential_id: u64,
  /// Target database engine identifier.
  pub engine: EngineId,
  /// Upstream namespace identifier.
  pub namespace: u64,
  /// Database display name.
  pub name: String,
}

/// Engine provisioning callback invoked during `db_create` and `user_rotate`.
pub trait DbEngine {
  /// Engine identifier served by this adapter.
  fn engine_id(&self) -> EngineId;

  /// Keyspace identifier hosting data-plane tables for this engine.
  fn keyspace_id(&self) -> u32;

  /// Encodes a protocol-specific credential `(kind, verifier_bytes)`.
  fn credential(&self, verifier: &[u8]) -> Result<(u8, Vec<u8>)>;

  /// Installs engine-side initial catalog objects after resource reservation commits.
  fn install<'a>(
    &'a self,
    receipt: &'a DbReceipt,
    budget: TimeoutBudget,
  ) -> InstallFuture<'a>;
}

/// Trusted management identity built from [`SessionIdentity`] and capability [`CapMask`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminIdentity {
  /// Underlying authenticated session (`tenant_id`, `principal_id`, `is_superuser`, `is_system`, ...).
  pub session: SessionIdentity,
  /// Resolved capability bitmask for this session.
  pub cap_mask: CapMask,
  /// Whether this session is bound to the trusted platform root tenant.
  pub platform: bool,
}

impl AdminIdentity {
  /// Constructs an [`AdminIdentity`] from explicit control-plane authorization components.
  #[must_use]
  pub fn new(
    org_id: OrgId,
    principal_id: u64,
    is_superuser: bool,
    cap_mask: CapMask,
    platform: bool,
  ) -> Self {
    let tid = TenantId::new(org_id.get().max(1)).unwrap_or(TenantId::ROOT);
    let pid = PrincipalId::new(principal_id)
      .unwrap_or_else(|| PrincipalId::from_nonzero(NonZeroU64::MIN));
    Self {
      session: SessionIdentity {
        engine_id: EngineId::SYS,
        tenant_id: tid,
        tenant_name: Box::from(""),
        db_id: SpiDatabaseId::new(0),
        db_name: Box::from(""),
        principal_id: pid,
        principal_name: Box::from(""),
        is_superuser,
        is_system: is_superuser && platform,
        can_replicate: false,
        require_tls: false,
        timeout_ceiling_ms: u64::MAX,
      },
      cap_mask,
      platform,
    }
  }

  /// Attaches human-readable tenant and principal names to this identity.
  #[must_use]
  pub fn with_names(
    mut self,
    org_name: impl Into<Box<str>>,
    principal_name: impl Into<Box<str>>,
  ) -> Self {
    self.session.tenant_name = org_name.into();
    self.session.principal_name = principal_name.into();
    self
  }

  /// Wraps an already-authenticated [`SessionIdentity`] with resolved capability flags.
  #[must_use]
  pub const fn from_session(session: SessionIdentity, cap_mask: CapMask, platform: bool) -> Self {
    Self {
      session,
      cap_mask,
      platform,
    }
  }

  /// Owning organization / tenant identifier.
  #[inline]
  #[must_use]
  pub const fn org_id(&self) -> OrgId {
    OrgId::new(self.session.tenant_id.get())
  }

  /// Authenticated principal identifier.
  #[inline]
  #[must_use]
  pub const fn principal_id(&self) -> PrincipalId {
    self.session.principal_id
  }

  /// Whether the caller holds platform-wide administrator authority.
  ///
  /// Requires both platform tenant binding and an explicit platform/superuser
  /// capability (`is_system`, `is_superuser`, or `CAP_PLATFORM_ADMIN`).
  #[inline]
  #[must_use]
  pub const fn is_platform_admin(&self) -> bool {
    self.platform
      && (self.session.is_system
        || self.session.is_superuser
        || self.cap_mask.contains(CAP_PLATFORM_ADMIN))
  }

  /// Ensures the caller is a platform administrator.
  #[inline]
  pub fn require_platform(&self) -> Result<()> {
    if self.is_platform_admin() {
      Ok(())
    } else {
      Err(Error::Forbidden("platform administrator required"))
    }
  }

  /// Ensures the caller holds tenant administrator capability (`CAP_TENANT_ADMIN`, `is_superuser`, or platform).
  #[inline]
  pub fn require_org_admin(&self) -> Result<()> {
    if self.is_platform_admin()
      || self.session.is_superuser
      || self.cap_mask.contains(CAP_TENANT_ADMIN)
    {
      Ok(())
    } else {
      Err(Error::Forbidden("organization administrator required"))
    }
  }

  /// Ensures the caller has read access to the control-plane view.
  #[inline]
  pub fn require_viewer(&self) -> Result<()> {
    if self.is_platform_admin()
      || self.session.is_superuser
      || self.cap_mask.contains(CAP_TENANT_ADMIN)
      || self.cap_mask.contains(CAP_VIEW)
    {
      Ok(())
    } else {
      Err(Error::Forbidden("management viewer permission required"))
    }
  }

  /// Resolves the target organization for a query or mutation.
  #[inline]
  pub fn resolve_org(&self, requested: Option<OrgId>) -> Result<OrgId> {
    if self.is_platform_admin() {
      return Ok(requested.unwrap_or(self.org_id()));
    }
    match requested {
      Some(org) if org != self.org_id() => {
        Err(Error::Forbidden("cross-organization access denied"))
      }
      _ => Ok(self.org_id()),
    }
  }
}

/// Paginated result slice returned by scan queries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page<T> {
  /// Items returned in ascending key order.
  pub item_li: Vec<T>,
  /// Cursor for fetching the subsequent page, if more items exist.
  pub next: Option<Vec<u8>>,
}

impl<T> Default for Page<T> {
  fn default() -> Self {
    Self {
      item_li: Vec::new(),
      next: None,
    }
  }
}

/// Projection of one tenant/organization entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrgView {
  /// Tenant identifier.
  pub org_id: u64,
  /// Upstream source identifier, when bound.
  pub source: Option<u64>,
  /// Upstream binding identifier, when bound.
  pub binding: Option<u64>,
  /// Routing tenant name.
  pub name: String,
  /// Whether the tenant is suspended.
  pub suspended: bool,
}

impl OrgView {
  /// Canonical status string (`"active"` or `"suspended"`).
  #[must_use]
  pub const fn status_str(&self) -> &'static str {
    if self.suspended {
      "suspended"
    } else {
      "active"
    }
  }
}

/// Projection of one database resource entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DbView {
  /// Resource / database identifier.
  pub db_id: u64,
  /// Owning tenant identifier.
  pub org_id: u64,
  /// Upstream namespace identifier.
  pub namespace: u64,
  /// Engine identifier.
  pub engine: EngineId,
  /// Database display name.
  pub name: String,
  /// Publication status.
  pub state: DbResourceState,
  /// Dedicated default user identifier, when present.
  pub default_user: Option<u64>,
}

impl DbView {
  /// Builds one projection from R03 `ResourceRow` and its optional default owner principal id.
  #[must_use]
  pub fn from_row(row: &ResourceRow, default_user: Option<u64>) -> Self {
    let namespace = row.namespace.parse::<u64>().unwrap_or(0);
    Self {
      db_id: row.resource_id,
      org_id: row.tenant_id,
      namespace,
      engine: EngineId::new(row.engine_id),
      name: row.name.clone(),
      state: DbResourceState::from_tag(row.state),
      default_user,
    }
  }

  /// Canonical status string.
  #[must_use]
  pub const fn status_str(&self) -> &'static str {
    match self.state {
      DbResourceState::Unpublished => "unpublished",
      DbResourceState::Published => "published",
      DbResourceState::Unavailable => "unavailable",
      DbResourceState::Retired => "retired",
    }
  }
}

/// Projection of one principal/user entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserView {
  /// Principal identifier.
  pub user_id: u64,
  /// Owning tenant identifier.
  pub org_id: u64,
  /// Principal display name.
  pub name: String,
  /// Whether the principal is not disabled/frozen and can log in.
  pub enabled: bool,
  /// Whether the principal can currently log in given tenant suspension and PG validity.
  pub effective: bool,
}

impl UserView {
  /// Builds a view from R03 `PrincipalRow`, optional `PrincipalPgRow`, and `TenantRow`.
  #[must_use]
  pub fn from_rows(
    principal: &PrincipalRow,
    pg: Option<&PrincipalPgRow>,
    tenant: Option<&TenantRow>,
    now_us: i64,
  ) -> Self {
    let active_principal = !principal.disabled && !principal.frozen;
    let can_login = pg.is_none_or(|p| p.can_login && p.conn_limit != 0);
    let enabled = active_principal && can_login;
    let tenant_ok = tenant.is_none_or(|t| !t.suspended);
    let valid_ok = pg.is_none_or(|p| p.valid_until_us.is_none_or(|until| until > now_us));
    Self {
      user_id: principal.principal_id,
      org_id: principal.tenant_id,
      name: principal.name.clone(),
      enabled,
      effective: enabled && tenant_ok && valid_ok,
    }
  }
}

/// One database admission grant record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DbGrantView {
  /// Owning tenant identifier.
  pub org_id: u64,
  /// Resource / database identifier.
  pub db_id: u64,
  /// Grantee principal identifier.
  pub user_id: u64,
}

/// Commit output of a directory or user mutation that affects local caches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MutationCommit {
  /// Target tenant identifier.
  pub org_id: OrgId,
  /// Optional commit timestamp when storage changed.
  pub commit_ts: Option<Tso>,
}

/// Management account freeze marker row (`PrincipalRow.frozen`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountFrozen {
  /// Login identifier (`PrincipalRow.name`).
  pub login: String,
  /// Frozen tenant identifier.
  pub org_id: u64,
}

/// Completeness of a published usage snapshot.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UsageGapStatus {
  /// Trusted progress covers every hour and no explicit gap remains.
  #[default]
  Confirmed,
  /// One or more source hours had an explicit accounting gap.
  Missing,
  /// Source hours have not yet reached confirmed persistence.
  Unconfirmed,
}

impl UsageGapStatus {
  /// Whether a zero reading must be rejected rather than published.
  #[must_use]
  pub const fn rejects_zero(self) -> bool {
    matches!(self, Self::Missing | Self::Unconfirmed)
  }

  /// Combines two gap statuses conservatively.
  #[must_use]
  pub const fn merge(self, other: Self) -> Self {
    match (self, other) {
      (Self::Missing, _) | (_, Self::Missing) => Self::Missing,
      (Self::Unconfirmed, _) | (_, Self::Unconfirmed) => Self::Unconfirmed,
      (Self::Confirmed, Self::Confirmed) => Self::Confirmed,
    }
  }
}

/// Cumulative raw counters for one database or user within a UTC month.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UsageReading {
  /// Exclusive upper bound of the reading in UTC milliseconds.
  pub as_of_ms: u64,
  /// Committed user rows read from storage.
  pub read_row_cnt: u64,
  /// Committed user rows written to storage.
  pub write_row_cnt: u64,
  /// Closing live logical storage bytes.
  pub storage_byte: u64,
  /// Logical bytes read from storage.
  #[serde(default)]
  pub read_byte: u64,
  /// Logical bytes written to storage.
  #[serde(default)]
  pub write_byte: u64,
  /// Logical business data bytes.
  #[serde(default)]
  pub data_byte: u64,
  /// Logical metadata bytes.
  #[serde(default)]
  pub meta_byte: u64,
  /// Source confirmation completeness.
  #[serde(default)]
  pub gap: UsageGapStatus,
}

impl UsageReading {
  /// Builds one reading from the three raw counters.
  #[must_use]
  pub const fn from_cumulative(
    as_of_ms: u64,
    read_row_cnt: u64,
    write_row_cnt: u64,
    storage_byte: u64,
  ) -> Self {
    Self {
      as_of_ms,
      read_row_cnt,
      write_row_cnt,
      storage_byte,
      read_byte: 0,
      write_byte: 0,
      data_byte: storage_byte,
      meta_byte: 0,
      gap: UsageGapStatus::Confirmed,
    }
  }

  /// Attaches logical read and write byte counters.
  #[must_use]
  pub const fn with_io_byte(mut self, read_byte: u64, write_byte: u64) -> Self {
    self.read_byte = read_byte;
    self.write_byte = write_byte;
    self
  }

  /// Attaches the data and metadata storage split.
  #[must_use]
  pub const fn with_space_split(mut self, data_byte: u64, meta_byte: u64) -> Self {
    self.data_byte = data_byte;
    self.meta_byte = meta_byte;
    self
  }

  /// Attaches an explicit gap status.
  #[must_use]
  pub const fn with_gap(mut self, gap: UsageGapStatus) -> Self {
    self.gap = gap;
    self
  }

  /// Aggregates user shares into the whole-database total.
  pub fn from_shares<'a>(share_li: impl IntoIterator<Item = &'a Self>) -> Result<Self> {
    let mut iter = share_li.into_iter();
    let Some(first) = iter.next() else {
      return Err(Error::Snapshot);
    };
    let mut total = *first;
    for share in iter {
      if share.as_of_ms != total.as_of_ms {
        return Err(Error::Snapshot);
      }
      total.read_row_cnt = total
        .read_row_cnt
        .checked_add(share.read_row_cnt)
        .ok_or(Error::Snapshot)?;
      total.write_row_cnt = total
        .write_row_cnt
        .checked_add(share.write_row_cnt)
        .ok_or(Error::Snapshot)?;
      total.read_byte = total
        .read_byte
        .checked_add(share.read_byte)
        .ok_or(Error::Snapshot)?;
      total.write_byte = total
        .write_byte
        .checked_add(share.write_byte)
        .ok_or(Error::Snapshot)?;
      total.data_byte = total
        .data_byte
        .checked_add(share.data_byte)
        .ok_or(Error::Snapshot)?;
      total.meta_byte = total
        .meta_byte
        .checked_add(share.meta_byte)
        .ok_or(Error::Snapshot)?;
      total.storage_byte = total
        .storage_byte
        .checked_add(share.storage_byte)
        .ok_or(Error::Snapshot)?;
      total.gap = total.gap.merge(share.gap);
    }
    Ok(total)
  }

  /// Rejects readings whose cutoff does not fall inside `month`.
  pub fn check_month(&self, month: u32) -> Result<()> {
    if !valid_month(month) || !as_of_month_matches(self.as_of_ms, month) {
      return Err(Error::Snapshot);
    }
    Ok(())
  }

  /// Whether `as_of_ms` is the exact closing midnight of `month`.
  pub fn closes_month(&self, month: u32) -> Result<bool> {
    closes_month(self.as_of_ms, month).ok_or(Error::Snapshot)
  }
}

/// Published whole-database monthly usage manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageManifest {
  /// Database display name.
  pub name: String,
  /// Confirmed usage reading, or `None` while pending.
  pub usage: Option<UsageReading>,
  /// Sorted user IDs participating in this confirmed reading.
  #[serde(default)]
  pub user_li: Vec<u64>,
  /// Authoritative directory source identifier.
  pub source: u64,
  /// Monotonic publication revision.
  #[serde(default)]
  pub revision: u64,
}

impl UsageManifest {
  /// Projects into the pure validation view.
  #[must_use]
  pub fn view(&self) -> ManifestView<'_> {
    ManifestView {
      name: &self.name,
      as_of_ms: self.usage.map(|u| u.as_of_ms),
      user_li: &self.user_li,
    }
  }

  /// Validates invariants against `month`.
  pub fn check(&self, month: u32) -> Result<()> {
    if self.name.is_empty()
      || self.source == 0
      || !valid_month(month)
      || self.user_li.windows(2).any(|pair| pair[0] >= pair[1])
    {
      return Err(Error::Snapshot);
    }
    match self.usage {
      None => {
        if !self.user_li.is_empty() {
          return Err(Error::Snapshot);
        }
      }
      Some(usage) => {
        if self.user_li.is_empty() {
          return Err(Error::Snapshot);
        }
        usage.check_month(month)?;
      }
    }
    Ok(())
  }
}

/// Published per-user monthly usage detail.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageDetail {
  /// User usage reading.
  pub usage: UsageReading,
}

impl UsageDetail {
  /// Projects into the pure validation view.
  #[must_use]
  pub const fn view(&self) -> DetailView {
    DetailView {
      as_of_ms: Some(self.usage.as_of_ms),
    }
  }
}

/// Canonical field key `<engine>:<db_id>` for usage and bill rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UsageField {
  /// Engine identifier.
  pub engine: EngineId,
  /// Database identifier.
  pub db_id: DatabaseId,
}

impl UsageField {
  /// Formats as canonical `<engine>:<db_id>`.
  #[must_use]
  pub fn encode(&self) -> String {
    let mut buf = Buffer::new();
    let name = self.engine.as_str().unwrap_or("custom");
    [name, ":", buf.format(self.db_id.get())].concat()
  }

  /// Parses canonical `<engine>:<db_id>`.
  #[must_use]
  pub fn parse(raw: &str) -> Option<Self> {
    let (eng_raw, db_raw) = raw.split_once(':')?;
    let engine = EngineId::from_name(eng_raw)?;
    if engine.as_str() != Some(eng_raw) {
      return None;
    }
    let db_id = parse_nonzero_u64(db_raw.as_bytes())?;
    Some(Self {
      engine,
      db_id: DatabaseId::new(db_id),
    })
  }
}

//! Protocol-neutral control-plane data models and authorization identity.

use core::{cmp::Ordering, fmt, result};
use std::iter::repeat_n;

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, RoleScope, Tso, UserId};
use anydb_org::{DbResourceEntry, DbResourceState, OrgMeta, OrgRole, UserRecord};
use itoa::Buffer;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as DeError};

use crate::{
  error::{Error, Result},
  rule::{
    bill::{
      BillRow, MoneyView, STATUS_PENDING, STATUS_PRICED, STATUS_ZERO, UserBillView,
      canonical_decimal, check_bill, check_payment, decimal_is_zero, parse_nonzero_u64,
      valid_month,
    },
    usage::{DetailView, ManifestView, as_of_month_matches, closes_month},
  },
};

/// Trusted identity captured from an authenticated management session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminIdentity {
  /// Trusted organization identifier.
  pub org_id: OrgId,
  /// Trusted organization routing name.
  pub org_name: String,
  /// Authenticated login role identifier.
  pub role_id: RoleId,
  /// Authenticated login role name.
  pub role_name: String,
  /// Bound organization user identifier, if present.
  pub user_id: Option<UserId>,
  /// Persistent role authorization scope.
  pub scope: RoleScope,
  /// Whether the authenticated session belongs to the platform system org.
  pub platform: bool,
}

impl AdminIdentity {
  /// Whether the caller is a platform administrator.
  ///
  /// Both the platform organization membership flag and the organizational
  /// administrator privilege tier are required, so a plain member of the
  /// platform organization can never inherit cluster-wide visibility.
  #[inline]
  pub fn is_platform_admin(&self) -> bool {
    self.platform && self.scope <= RoleScope::OrgAdmin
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

  /// Ensures the caller is at least an organization administrator.
  #[inline]
  pub fn require_org_admin(&self) -> Result<()> {
    if self.scope <= RoleScope::OrgAdmin {
      Ok(())
    } else {
      Err(Error::Forbidden("organization administrator required"))
    }
  }

  /// Ensures the caller has read access to the control-plane view.
  #[inline]
  pub fn require_viewer(&self) -> Result<()> {
    if self.is_platform_admin() || self.scope <= RoleScope::OrgAdmin {
      Ok(())
    } else {
      Err(Error::Forbidden("management viewer permission required"))
    }
  }

  /// Resolves the target organization for a query or mutation.
  ///
  /// Organization sessions are clamped to their own `org_id`. Platform
  /// sessions may inspect any requested organization or default to their own.
  #[inline]
  pub fn resolve_org(&self, requested: Option<OrgId>) -> Result<OrgId> {
    if self.is_platform_admin() {
      return Ok(requested.unwrap_or(self.org_id));
    }
    match requested {
      Some(org) if org != self.org_id => Err(Error::Forbidden("cross-organization access denied")),
      _ => Ok(self.org_id),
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

/// Projection of one organization entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrgView {
  /// Organization identifier.
  pub org_id: u64,
  /// Upstream source identifier, when bound.
  pub source: Option<u64>,
  /// Upstream binding identifier, when bound.
  pub binding: Option<u64>,
  /// Routing organization name.
  pub name: String,
  /// Whether the organization is suspended.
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
  /// Database identifier.
  pub db_id: u64,
  /// Owning organization identifier.
  pub org_id: u64,
  /// Upstream namespace identifier.
  pub namespace: u64,
  /// Engine kind (`pg`, `valkey`, `mariadb`, `oracle`).
  pub engine: EngineKind,
  /// Database display name.
  pub name: String,
  /// Publication status (`"unpublished"`, `"published"`, `"unavailable"`, `"retired"`).
  pub state: DbResourceState,
  /// Dedicated default user identifier, when present.
  pub default_user: Option<u64>,
}

impl DbView {
  /// Builds one projection from directory state and its optional default user.
  #[must_use]
  pub fn from_entry(entry: &DbResourceEntry, default_user: Option<u64>) -> Self {
    Self {
      db_id: entry.resource.db_id.get(),
      org_id: entry.resource.org_id.get(),
      namespace: entry.resource.namespace,
      engine: entry.resource.engine,
      name: entry.resource.name.to_string(),
      state: entry.state,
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

/// Projection of one organization user entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserView {
  /// User identifier.
  pub user_id: u64,
  /// Owning organization identifier.
  pub org_id: u64,
  /// User display name.
  pub name: String,
  /// Whether the user has at least one login-capable role and is not disabled.
  pub enabled: bool,
  /// Whether the user can currently log in given org state and role expiry.
  pub effective: bool,
}

impl UserView {
  /// Builds a view from directory records and current wall time in microseconds.
  #[must_use]
  pub fn from_record(
    user: &UserRecord,
    role_li: &[OrgRole],
    meta: Option<&OrgMeta>,
    now_us: u64,
  ) -> Self {
    let own: Vec<&OrgRole> = role_li
      .iter()
      .filter(|role| role.user_id == Some(user.user_id))
      .collect();
    let enabled = !user.disabled && own.iter().any(|role| role.can_login);
    let effective = !user.disabled
      && own.iter().any(|role| {
        let role_org_ok =
          meta.is_none_or(|m| !m.suspended && m.enabled_engine_set.contains(role.engine));
        role_org_ok
          && role.can_login
          && role.conn_limit != 0
          && role.valid_until_us.is_none_or(|until| until > now_us)
      });
    Self {
      user_id: user.user_id.get(),
      org_id: user.org_id.get(),
      name: user.name.to_string(),
      enabled,
      effective,
    }
  }
}

/// One database admission grant record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DbGrantView {
  /// Owning organization identifier.
  pub org_id: u64,
  /// Database identifier.
  pub db_id: u64,
  /// User identifier.
  pub user_id: u64,
}

/// Commit output of a directory or user mutation that affects local caches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MutationCommit {
  /// Target organization identifier.
  pub org_id: OrgId,
  /// Optional commit timestamp when storage changed.
  pub commit_ts: Option<Tso>,
}

/// CPU group definition row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CpuGroup {
  /// Positive CPU group identifier.
  pub group_id: u32,
  /// Per-statement CPU limit in milliseconds.
  pub cpu_ms: u32,
}

/// Organization CPU group grant row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrgCpuGroup {
  /// Organization identifier.
  pub org_id: u64,
  /// Granted CPU group identifier.
  pub group_id: u32,
}

/// User CPU group selection row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserCpuGroup {
  /// Organization identifier.
  pub org_id: u64,
  /// User identifier.
  pub user_id: u64,
  /// Selected CPU group identifier.
  pub group_id: u32,
}

/// Management account freeze marker row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountFrozen {
  /// Login identifier.
  pub login: String,
  /// Frozen organization identifier.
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

/// Cumulative usage counters for one database or user within a UTC month.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UsageReading {
  /// Exclusive upper bound of the reading in UTC milliseconds.
  pub as_of_ms: u64,
  /// Cumulative CPU time in microseconds.
  pub cpu_us: u128,
  /// Closing live logical storage bytes.
  pub storage_byte: u64,
  /// Cumulative logical storage occupancy in byte-days.
  pub storage_byte_day: u128,
  /// Source confirmation completeness.
  #[serde(default)]
  pub gap: UsageGapStatus,
}

impl UsageReading {
  /// Builds one reading from raw nanoseconds and byte-ms counters.
  #[must_use]
  pub const fn from_cumulative(
    as_of_ms: u64,
    cpu_ns: u128,
    storage_byte: u64,
    storage_byte_ms: u128,
  ) -> Self {
    const DAY_MS: u128 = 86_400_000;
    Self {
      as_of_ms,
      cpu_us: cpu_ns / 1_000,
      storage_byte,
      storage_byte_day: storage_byte_ms / DAY_MS,
      gap: UsageGapStatus::Confirmed,
    }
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
      total.cpu_us = total
        .cpu_us
        .checked_add(share.cpu_us)
        .ok_or(Error::Snapshot)?;
      total.storage_byte = total
        .storage_byte
        .checked_add(share.storage_byte)
        .ok_or(Error::Snapshot)?;
      total.storage_byte_day = total
        .storage_byte_day
        .checked_add(share.storage_byte_day)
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

/// Version stamp linking one bill row to a confirmed usage manifest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageVersion {
  /// Upstream source identifier.
  pub source: u64,
  /// Organization identifier.
  pub org: u64,
  /// UTC billing month (`YYYYMM`).
  pub month: u32,
  /// Manifest cutoff in UTC milliseconds.
  pub as_of_ms: u64,
  /// Manifest publication revision.
  #[serde(default)]
  pub revision: u64,
}

impl UsageVersion {
  /// Validates the version stamp against `org` and `month`.
  pub fn check(&self, org: u64, month: u32) -> Result<()> {
    if org == 0
      || self.source == 0
      || self.org != org
      || self.month != month
      || !valid_month(month)
      || !as_of_month_matches(self.as_of_ms, month)
    {
      return Err(Error::Snapshot);
    }
    Ok(())
  }
}

/// Canonical field key `<engine>:<db_id>` for usage and bill rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UsageField {
  /// Engine name.
  pub engine: EngineKind,
  /// Database identifier.
  pub db_id: DatabaseId,
}

impl UsageField {
  /// Formats as canonical `<engine>:<db_id>`.
  #[must_use]
  pub fn encode(&self) -> String {
    let mut buf = Buffer::new();
    [self.engine.as_str(), ":", buf.format(self.db_id.get())].concat()
  }

  /// Parses canonical `<engine>:<db_id>`.
  #[must_use]
  pub fn parse(raw: &str) -> Option<Self> {
    let (eng_raw, db_raw) = raw.split_once(':')?;
    let engine = EngineKind::from_name(eng_raw)?;
    if engine.as_str() != eng_raw {
      return None;
    }
    let db_id = parse_nonzero_u64(db_raw.as_bytes())?;
    Some(Self {
      engine,
      db_id: DatabaseId::new(db_id),
    })
  }
}

/// Lossless non-negative fixed-point decimal rendered without exponent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decimal(String);

impl Decimal {
  /// Parses and canonicalizes a decimal string.
  pub fn new(raw: impl AsRef<str>) -> Result<Self> {
    canonical_decimal(raw.as_ref())
      .map(Self)
      .ok_or(Error::Snapshot)
  }

  /// Returns canonical text.
  #[must_use]
  pub fn as_str(&self) -> &str {
    &self.0
  }

  /// Whether this decimal equals zero.
  #[must_use]
  pub fn is_zero(&self) -> bool {
    decimal_is_zero(&self.0)
  }

  /// Adds two canonical decimals without loss of precision.
  pub fn checked_add(&self, other: &Self) -> Option<Self> {
    let (a_int, a_frac) = self.0.split_once('.').unwrap_or((&self.0, ""));
    let (b_int, b_frac) = other.0.split_once('.').unwrap_or((&other.0, ""));
    let scale = a_frac.len().max(b_frac.len());
    let int_len = a_int.len().max(b_int.len());
    let pad = |int_part: &str, frac_part: &str| {
      let mut out = Vec::with_capacity(int_len + scale);
      out.extend(repeat_n(0_u8, int_len - int_part.len()));
      out.extend(int_part.bytes().map(|b| b - b'0'));
      out.extend(frac_part.bytes().map(|b| b - b'0'));
      out.extend(repeat_n(0_u8, scale - frac_part.len()));
      out
    };
    let a = pad(a_int, a_frac);
    let b = pad(b_int, b_frac);
    let mut sum = vec![0_u8; int_len + scale + 1];
    let mut carry = 0_u8;
    for idx in (0..a.len()).rev() {
      let total = a[idx] + b[idx] + carry;
      sum[idx + 1] = total % 10;
      carry = total / 10;
    }
    sum[0] = carry;
    let digits: String = sum.into_iter().map(|d| char::from(b'0' + d)).collect();
    let split = int_len + 1;
    let text = if scale == 0 {
      digits
    } else {
      [&digits[..split], ".", &digits[split..]].concat()
    };
    canonical_decimal(&text).map(Self)
  }
}

impl fmt::Display for Decimal {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl Decimal {
  /// Compares two canonical fixed-point decimals by numeric value.
  fn cmp_numeric(&self, other: &Self) -> Ordering {
    let (a_int, a_frac) = self.0.split_once('.').unwrap_or((&self.0, ""));
    let (b_int, b_frac) = other.0.split_once('.').unwrap_or((&other.0, ""));
    a_int
      .len()
      .cmp(&b_int.len())
      .then_with(|| a_int.as_bytes().cmp(b_int.as_bytes()))
      .then_with(|| a_frac.as_bytes().cmp(b_frac.as_bytes()))
  }
}

impl Ord for Decimal {
  fn cmp(&self, other: &Self) -> Ordering {
    self.cmp_numeric(other)
  }
}

impl PartialOrd for Decimal {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(Ord::cmp(self, other))
  }
}

impl Serialize for Decimal {
  fn serialize<S: Serializer>(&self, serializer: S) -> result::Result<S::Ok, S::Error> {
    serializer.serialize_str(&self.0)
  }
}

impl<'de> Deserialize<'de> for Decimal {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    let raw = String::deserialize(deserializer)?;
    let canonical =
      canonical_decimal(&raw).ok_or_else(|| DeError::custom("invalid fixed-point decimal"))?;
    Ok(Self(canonical))
  }
}

/// Currency and exact amount pair.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Money {
  /// Three-letter uppercase ISO currency code.
  pub currency: String,
  /// Canonical non-negative decimal amount.
  pub amount: Decimal,
}

/// Per-user fee detail inside one bill row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserBill {
  /// User identifier.
  pub user: u64,
  /// Three-letter uppercase ISO currency code.
  pub currency: String,
  /// Canonical non-negative decimal amount.
  pub amount: Decimal,
}

/// Pricing state of one whole-database bill entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BillStatus {
  /// Confirmed usage exists but no quote has been published.
  Pending,
  /// Confirmed zero fee.
  Zero,
  /// Confirmed positive fee.
  Priced,
}

impl BillStatus {
  /// Canonical lowercase status string.
  #[must_use]
  pub const fn text(self) -> &'static str {
    match self {
      Self::Pending => STATUS_PENDING,
      Self::Zero => STATUS_ZERO,
      Self::Priced => STATUS_PRICED,
    }
  }
}

/// One cumulative whole-database bill referencing a confirmed usage version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bill {
  /// Pricing status.
  pub status: BillStatus,
  /// Usage cutoff in UTC milliseconds.
  pub usage_as_of_ms: u64,
  /// Confirmed usage version reference.
  pub usage_version: UsageVersion,
  /// Monotonic settlement version.
  pub settlement_version: u64,
  /// Optional currency code (required when `Zero` or `Priced`).
  pub currency: Option<String>,
  /// Optional decimal amount (required when `Zero` or `Priced`).
  pub amount: Option<Decimal>,
  /// Optional per-user breakdown.
  #[serde(default)]
  pub user_detail: Vec<UserBill>,
  /// Optional upstream fee.
  #[serde(default)]
  pub upstream: Option<Money>,
  /// Optional downstream price.
  #[serde(default)]
  pub downstream: Option<Money>,
}

impl Bill {
  /// Validates the bill record against `org` and `month`.
  pub fn check(&self, org: u64, month: u32) -> Result<()> {
    if !valid_month(month)
      || self.settlement_version == 0
      || self.usage_as_of_ms == 0
      || self.usage_as_of_ms != self.usage_version.as_of_ms
    {
      return Err(Error::Snapshot);
    }
    self.usage_version.check(org, month)?;
    let detail_li: Vec<UserBillView<'_>> = self
      .user_detail
      .iter()
      .map(|detail| UserBillView {
        user: detail.user,
        currency: &detail.currency,
        amount: detail.amount.as_str(),
      })
      .collect();
    let upstream = self.upstream.as_ref().map(|money| MoneyView {
      currency: &money.currency,
      amount: money.amount.as_str(),
    });
    let downstream = self.downstream.as_ref().map(|money| MoneyView {
      currency: &money.currency,
      amount: money.amount.as_str(),
    });
    let row = BillRow {
      status: self.status.text(),
      usage_as_of_ms: self.usage_as_of_ms,
      usage_source: self.usage_version.source,
      usage_org: self.usage_version.org,
      usage_month: self.usage_version.month,
      usage_version_as_of_ms: self.usage_version.as_of_ms,
      usage_revision: self.usage_version.revision,
      settlement_version: self.settlement_version,
      currency: self.currency.as_deref(),
      amount: self.amount.as_ref().map(Decimal::as_str),
      user_detail: &detail_li,
      upstream,
      downstream,
    };
    if !check_bill(&row) {
      return Err(Error::Snapshot);
    }
    Ok(())
  }
}

/// One actual payment record keyed by its transaction identifier.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Payment {
  /// Upstream payment transaction identifier.
  pub transaction: String,
  /// Three-letter uppercase ISO currency code.
  pub currency: String,
  /// Canonical non-negative decimal amount.
  pub amount: Decimal,
}

impl Payment {
  /// Validates payment identity and monetary fields.
  pub fn check(&self) -> Result<()> {
    if !check_payment(&self.transaction, &self.currency, self.amount.as_str()) {
      return Err(Error::Snapshot);
    }
    Ok(())
  }
}

/// Row returned when scanning published usage manifests.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UsageManifestRow {
  /// Organization identifier.
  pub org_id: u64,
  /// UTC billing month (`YYYYMM`).
  pub month: u32,
  /// Canonical `<engine>:<db_id>` field.
  pub field: String,
  /// Manifest payload.
  pub manifest: UsageManifest,
}

/// Row returned when scanning published user usage details.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UsageDetailRow {
  /// Organization identifier.
  pub org_id: u64,
  /// UTC billing month (`YYYYMM`).
  pub month: u32,
  /// User identifier.
  pub user_id: u64,
  /// Canonical `<engine>:<db_id>` field.
  pub field: String,
  /// Detail payload.
  pub detail: UsageDetail,
}

/// Row returned when scanning published bills.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BillEntryRow {
  /// Organization identifier.
  pub org_id: u64,
  /// UTC billing month (`YYYYMM`).
  pub month: u32,
  /// Canonical `<engine>:<db_id>` field.
  pub field: String,
  /// Bill payload.
  pub bill: Bill,
}

/// Row returned when scanning published payments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PaymentEntryRow {
  /// Organization identifier.
  pub org_id: u64,
  /// UTC billing month (`YYYYMM`).
  pub month: u32,
  /// Transaction identifier.
  pub transaction: String,
  /// Payment payload.
  pub payment: Payment,
}

//! Protocol-agnostic tenant metadata, route slug validation, and allocator categories.

use anydb_spi_type::{EngineId, EngineMask, Epoch, TenantId};

use crate::{AncestorPath, TenantErr, TenantGate, TenantResult};

/// Closed set of allocator categories recorded in `global_alloc` (table 250).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum AllocCategory {
  /// Tenant identifiers.
  Tenant = 1,
  /// Principal identifiers.
  Principal = 2,
  /// Credential identifiers.
  Credential = 3,
  /// Logical resource identifiers.
  Resource = 4,
  /// Tenant-wide and resource grant identifiers.
  Grant = 5,
  /// Trigger error identifiers.
  TriggerError = 6,
  /// Trigger event identifiers.
  Event = 7,
  /// Background retirement task identifiers.
  RetireTask = 8,
  /// Object blob identifiers.
  S3Blob = 9,
  /// Multipart upload identifiers.
  S3Upload = 10,
}

impl AllocCategory {
  /// Returns the single-byte `global_alloc` category discriminant.
  #[inline]
  #[must_use]
  pub const fn code(self) -> u8 {
    match self {
      Self::Tenant => 1,
      Self::Principal => 2,
      Self::Credential => 3,
      Self::Resource => 4,
      Self::Grant => 5,
      Self::TriggerError => 6,
      Self::Event => 7,
      Self::RetireTask => 8,
      Self::S3Blob => 9,
      Self::S3Upload => 10,
    }
  }

  /// Restores one category from its single-byte `global_alloc` discriminant.
  #[inline]
  #[must_use]
  pub const fn from_code(raw: u8) -> Option<Self> {
    match raw {
      1 => Some(Self::Tenant),
      2 => Some(Self::Principal),
      3 => Some(Self::Credential),
      4 => Some(Self::Resource),
      5 => Some(Self::Grant),
      6 => Some(Self::TriggerError),
      7 => Some(Self::Event),
      8 => Some(Self::RetireTask),
      9 => Some(Self::S3Blob),
      10 => Some(Self::S3Upload),
      _ => None,
    }
  }

  /// Maps one named allocation key onto its closed allocator category.
  #[must_use]
  pub fn from_name(category: &[u8]) -> Option<Self> {
    match category {
      b"tenant_id" => Some(Self::Tenant),
      b"principal_id" => Some(Self::Principal),
      b"credential_id" => Some(Self::Credential),
      b"resource_id" => Some(Self::Resource),
      b"grant_id" => Some(Self::Grant),
      b"trigger_error" => Some(Self::TriggerError),
      b"event_id" => Some(Self::Event),
      b"retire_task" => Some(Self::RetireTask),
      b"s3_blob" => Some(Self::S3Blob),
      b"s3_upload" => Some(Self::S3Upload),
      _ => None,
    }
  }
}

/// Validates one single-label DNS route slug.
#[must_use]
pub fn is_valid_route_slug(slug: &str) -> bool {
  if slug.is_empty() || slug.len() > 63 {
    return false;
  }
  if slug.starts_with('-') || slug.ends_with('-') {
    return false;
  }
  slug
    .bytes()
    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

/// Parses `#<tenant_id>` flat routes without a global index lookup.
#[must_use]
pub fn parse_tenant_route(raw: &str) -> Option<TenantId> {
  let digits = raw.strip_prefix('#')?;
  if digits.is_empty() {
    return None;
  }
  let mut val = 0_u64;
  for byte in digits.bytes() {
    if !byte.is_ascii_digit() {
      return None;
    }
    val = val.checked_mul(10)?.checked_add(u64::from(byte - b'0'))?;
  }
  TenantId::new(val)
}

/// Tenant node metadata row.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TenantMeta {
  /// Tenant identifier.
  pub tenant_id: u64,
  /// Parent tenant identifier; `0` or `1` on root.
  pub parent_id: u64,
  /// Root-to-self ancestor path.
  pub ancestor_li: Vec<u64>,
  /// Display name unique within the parent.
  pub name: String,
  /// Optional globally unique route slug.
  pub route_slug: Option<String>,
  /// Subtree freeze flag.
  pub suspended: bool,
  /// TLS enforcement flag.
  pub require_tls: bool,
  /// Quota tripped flag.
  pub quota_exceeded: bool,
  /// Enabled engine bit mask.
  pub engine_mask: u64,
  /// Timeout ceiling in milliseconds.
  pub timeout_ceiling: u64,
  /// Maximum direct children; `0` means unlimited.
  pub child_limit: u32,
  /// Maximum live resources; `0` means unlimited.
  pub resource_limit: u32,
  /// Policy epoch.
  pub epoch: u64,
  /// Local trigger rule engine bitmap.
  pub has_local_rule_mask: u64,
  /// Whether a control-plane subtree rule exists.
  pub has_subtree_sys_rule: bool,
  /// Authoritative home region identifier (`0` = default unset).
  pub home_region: u16,
  /// Data residency jurisdiction policy tag (`0` = unrestricted default).
  pub jurisdiction_tag: u8,
  /// Reserved custom jurisdiction sub-tag (`0` = none).
  pub jurisdiction_custom: u8,
  /// Default KEK key identifier for tenant-scoped encryption (`0` = cluster default).
  pub default_kek_id: u32,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Last update timestamp.
  pub updated_ms: u64,
}

impl TenantMeta {
  /// Builds the immutable ancestor path of this node.
  pub fn ancestor_path(&self) -> TenantResult<AncestorPath> {
    let mut id_li = Vec::with_capacity(self.ancestor_li.len());
    for raw in &self.ancestor_li {
      let Some(id) = TenantId::new(*raw) else {
        return Err(TenantErr::InvalidRow(Box::from("zero ancestor id")));
      };
      id_li.push(id);
    }
    AncestorPath::from_slice(&id_li)
  }

  /// Converts this metadata row into its policy gate.
  #[must_use]
  pub fn gate(&self) -> TenantGate {
    TenantGate {
      suspended: self.suspended,
      require_tls: self.require_tls,
      quota_exceeded: self.quota_exceeded,
      engine_mask: EngineMask::from_raw(self.engine_mask),
      timeout_ceiling: (self.timeout_ceiling != u64::MAX).then_some(self.timeout_ceiling),
      epoch: Epoch::new(self.epoch),
      has_local_rule_mask: EngineMask::from_raw(self.has_local_rule_mask),
      has_subtree_sys_rule: self.has_subtree_sys_rule,
    }
  }

  /// Whether `caller` may manage this tenant subtree.
  #[must_use]
  pub fn managed_by(&self, caller: TenantId) -> bool {
    self.ancestor_path().is_ok_and(|path| path.contains(caller))
  }
}

/// Summary of a non-retired resource participating in tenant teardown.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PendingRetireResource {
  /// Globally unique resource id.
  pub resource_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Engine identifier.
  pub engine_id: u16,
  /// Resource lifecycle state.
  pub state: u8,
  /// Monotonic incarnation.
  pub incarnation: u64,
}

impl PendingRetireResource {
  /// Returns the typed engine identifier for this resource.
  #[inline]
  #[must_use]
  pub const fn engine(self) -> EngineId {
    EngineId::new(self.engine_id)
  }
}

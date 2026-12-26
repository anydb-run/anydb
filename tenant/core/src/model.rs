//! Domain models and R03 row conversions for the tenant control plane.

use core::fmt;

use anydb_rel_sys::{
  CredentialRow, GrantRow, PrincipalRow, RESOURCE_STATE_ACTIVE, RESOURCE_STATE_PROVISIONING,
  RESOURCE_STATE_RETIRED, RESOURCE_STATE_RETIRING, ResourceRow, TenantRow,
};
use anydb_spi_tenant::{AncestorPath, TenantGate, TriggerCtx};
use anydb_spi_type::{EngineMask, Epoch, TenantId};

use crate::error::{Error, Result};

/// Resource is active.
pub const RESOURCE_ACTIVE: u8 = RESOURCE_STATE_ACTIVE;
/// Resource is retiring its old generation.
pub const RESOURCE_RETIRING: u8 = RESOURCE_STATE_RETIRING;
/// Resource generation retired.
pub const RESOURCE_RETIRED: u8 = RESOURCE_STATE_RETIRED;
/// Resource quota is reserved while engine provisioning is in flight.
pub const RESOURCE_PROVISIONING: u8 = RESOURCE_STATE_PROVISIONING;

/// Trigger rule scope encoded in storage.
pub const RULE_SCOPE_SELF: u8 = 0;
/// Trigger rule scope encoded in storage for control-plane subtree rules.
pub const RULE_SCOPE_SUBTREE: u8 = 1;

/// Trigger terminal error code for hop depth exhaustion.
pub const ERR_LOOP_DEPTH_EXCEEDED: u16 = 1001;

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
  /// Creation timestamp.
  pub created_ms: u64,
  /// Last update timestamp.
  pub updated_ms: u64,
}

impl TenantMeta {
  /// Builds the immutable ancestor path of this node.
  pub fn ancestor_path(&self) -> Result<AncestorPath> {
    let mut id_li = Vec::with_capacity(self.ancestor_li.len());
    for raw in &self.ancestor_li {
      let Some(id) = TenantId::new(*raw) else {
        return Err(Error::InvalidRow("zero ancestor id"));
      };
      id_li.push(id);
    }
    Ok(AncestorPath::from_slice(&id_li)?)
  }

  /// Converts this metadata row into its policy gate.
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
  pub fn managed_by(&self, caller: TenantId) -> bool {
    self
      .ancestor_path()
      .map(|path| path.contains(caller))
      .unwrap_or(false)
  }

  pub(crate) fn from_row(row: TenantRow) -> Self {
    Self {
      tenant_id: row.tenant_id,
      parent_id: row.parent_id,
      ancestor_li: row.ancestor_path,
      name: row.name,
      route_slug: row.route_slug,
      suspended: row.suspended,
      require_tls: row.require_tls,
      quota_exceeded: row.quota_exceeded,
      engine_mask: row.engine_mask,
      timeout_ceiling: row.timeout_ceiling,
      child_limit: row.child_limit,
      resource_limit: row.resource_limit,
      epoch: row.epoch,
      has_local_rule_mask: row.has_local_rule_mask,
      has_subtree_sys_rule: row.has_subtree_sys_rule,
      created_ms: row.created_ms,
      updated_ms: row.updated_ms,
    }
  }

  pub(crate) fn to_row(&self) -> TenantRow {
    let depth = u8::try_from(self.ancestor_li.len().saturating_sub(1)).unwrap_or(u8::MAX);
    TenantRow {
      tenant_id: self.tenant_id,
      parent_id: self.parent_id,
      depth,
      ancestor_path: self.ancestor_li.clone(),
      name: self.name.clone(),
      route_slug: self.route_slug.clone(),
      suspended: self.suspended,
      require_tls: self.require_tls,
      quota_exceeded: self.quota_exceeded,
      engine_mask: self.engine_mask,
      timeout_ceiling: self.timeout_ceiling,
      child_limit: self.child_limit,
      resource_limit: self.resource_limit,
      epoch: self.epoch,
      has_local_rule_mask: self.has_local_rule_mask,
      has_subtree_sys_rule: self.has_subtree_sys_rule,
      created_ms: self.created_ms,
      updated_ms: self.updated_ms,
    }
  }
}

/// Capability bit marking a tenant administrator principal.
pub const CAP_TENANT_ADMIN: u64 = 1 << 63;

/// Parses `#<tenant_id>` flat routes without a global index lookup.
pub fn parse_tenant_route(raw: &str) -> Option<TenantId> {
  let digits = raw.strip_prefix('#')?;
  if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  digits.parse::<u64>().ok().and_then(TenantId::new)
}

/// Validates one single-label DNS route slug.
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

/// Pending background cascade retirement task.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RetireTask {
  /// Target tenant id.
  pub tenant_id: u64,
  /// Parent tenant id.
  pub parent_id: u64,
  /// Frozen flag; always true when persisted.
  pub frozen: bool,
  /// Creation timestamp.
  pub created_ms: u64,
}

/// Principal login identity.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PrincipalRecord {
  /// Principal identifier.
  pub principal_id: u64,
  /// Owning tenant.
  pub tenant_id: u64,
  /// Tenant-local unique name.
  pub name: String,
  /// Capability mask.
  pub cap_mask: u64,
  /// Whether login is enabled.
  pub enabled: bool,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Last update timestamp.
  pub updated_ms: u64,
}

impl PrincipalRecord {
  pub(crate) fn from_row(row: PrincipalRow, cap_mask: u64) -> Self {
    Self {
      principal_id: row.principal_id,
      tenant_id: row.tenant_id,
      name: row.name,
      cap_mask,
      enabled: !row.disabled && !row.frozen,
      created_ms: row.created_ms,
      updated_ms: row.updated_ms,
    }
  }

  pub(crate) fn to_row(&self) -> PrincipalRow {
    PrincipalRow {
      principal_id: self.principal_id,
      tenant_id: self.tenant_id,
      name: self.name.clone(),
      kind: 0,
      disabled: !self.enabled,
      frozen: false,
      created_ms: self.created_ms,
      updated_ms: self.updated_ms,
    }
  }
}

/// Protocol credential binding.
#[derive(Clone, PartialEq, Eq)]
pub struct CredentialRecord {
  /// Credential identifier.
  pub credential_id: u64,
  /// Owning tenant.
  pub tenant_id: u64,
  /// Owning principal.
  pub principal_id: u64,
  /// Target engine id.
  pub engine_id: u16,
  /// Protocol credential kind tag.
  pub kind: u8,
  /// Raw secret bytes.
  pub secret: Vec<u8>,
  /// Whether the credential is active.
  pub enabled: bool,
  /// Creation timestamp.
  pub created_ms: u64,
}

impl CredentialRecord {
  pub(crate) fn from_row(row: CredentialRow) -> Self {
    Self {
      credential_id: row.credential_id,
      tenant_id: row.tenant_id,
      principal_id: row.principal_id,
      engine_id: row.engine_id,
      kind: row.kind,
      secret: row.verifier,
      enabled: !row.disabled,
      created_ms: row.created_ms,
    }
  }

  pub(crate) fn to_row(&self, cred_key: String) -> CredentialRow {
    CredentialRow {
      credential_id: self.credential_id,
      tenant_id: self.tenant_id,
      principal_id: self.principal_id,
      engine_id: self.engine_id,
      kind: self.kind,
      cred_key,
      verifier: self.secret.clone(),
      created_ms: self.created_ms,
      expires_ms: None,
      last_used_ms: None,
      disabled: !self.enabled,
    }
  }
}

impl fmt::Debug for CredentialRecord {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("CredentialRecord")
      .field("credential_id", &self.credential_id)
      .field("tenant_id", &self.tenant_id)
      .field("principal_id", &self.principal_id)
      .field("engine_id", &self.engine_id)
      .field("kind", &self.kind)
      .field("secret_len", &self.secret.len())
      .field("enabled", &self.enabled)
      .finish()
  }
}

impl Default for CredentialRecord {
  fn default() -> Self {
    Self {
      credential_id: 0,
      tenant_id: 0,
      principal_id: 0,
      engine_id: 0,
      kind: 0,
      secret: Vec::new(),
      enabled: true,
      created_ms: 0,
    }
  }
}

/// Cross-engine logical resource record.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ResourceRecord {
  /// Globally unique resource id.
  pub resource_id: u64,
  /// Owning tenant.
  pub tenant_id: u64,
  /// Logical namespace inside the tenant.
  pub namespace: String,
  /// Engine identifier.
  pub engine_id: u16,
  /// Engine-local resource name.
  pub name: String,
  /// Lifecycle state.
  pub state: u8,
  /// Monotonic incarnation.
  pub incarnation: u64,
  /// Normalized versioned configuration bytes.
  pub config: Vec<u8>,
  /// Optional attached credential id.
  pub credential_id: Option<u64>,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Last update timestamp.
  pub updated_ms: u64,
}

impl ResourceRecord {
  pub(crate) fn from_row(row: ResourceRow, credential_id: Option<u64>) -> Self {
    let updated_ms = row.retired_ms.unwrap_or(row.created_ms);
    Self {
      resource_id: row.resource_id,
      tenant_id: row.tenant_id,
      namespace: row.namespace,
      engine_id: row.engine_id,
      name: row.name,
      state: row.state,
      incarnation: row.incarnation,
      config: row.config,
      credential_id,
      created_ms: row.created_ms,
      updated_ms,
    }
  }

  pub(crate) fn to_row(&self) -> ResourceRow {
    ResourceRow {
      resource_id: self.resource_id,
      tenant_id: self.tenant_id,
      namespace: self.namespace.clone(),
      engine_id: self.engine_id,
      name: self.name.clone(),
      incarnation: self.incarnation,
      state: self.state,
      tier: 0,
      config: self.config.clone(),
      created_ms: self.created_ms,
      retired_ms: (self.state == RESOURCE_RETIRED).then_some(self.updated_ms),
    }
  }
}

/// Resource grant row.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GrantRecord {
  /// Owning tenant.
  pub tenant_id: u64,
  /// Granted resource id.
  pub resource_id: u64,
  /// Granted principal id.
  pub principal_id: u64,
  /// Capability mask granted.
  pub cap_mask: u64,
  /// Creation timestamp.
  pub created_ms: u64,
}

impl GrantRecord {
  pub(crate) fn from_row(row: GrantRow) -> Self {
    Self {
      tenant_id: row.tenant_id,
      resource_id: row.resource_id,
      principal_id: row.principal_id,
      cap_mask: row.cap_mask,
      created_ms: row.created_ms,
    }
  }
}

/// Builds an event envelope from one rule and staged input.
pub fn envelope_for_rule(
  origin_tenant_id: TenantId,
  runner_tenant_id: TenantId,
  engine_id: anydb_spi_type::EngineId,
  input: anydb_spi_tenant::EventInputRef<'_>,
  ctx: TriggerCtx,
  commit_ts: u64,
) -> anydb_spi_tenant::EventEnvelope {
  let limit = anydb_spi_tenant::MAX_INLINE_PAYLOAD_BYTE;
  let (truncated, locator, inline_payload) = if input.payload.len() > limit {
    let hash = ihash::hash64(input.payload);
    (true, Some(hash.to_be_bytes().to_vec()), Vec::new())
  } else {
    (false, None, input.payload.to_vec())
  };
  anydb_spi_tenant::EventEnvelope {
    origin_tenant_id,
    runner_tenant_id,
    engine_id,
    source_path: input.source_path.to_owned(),
    event_kind: input.event_kind.to_owned(),
    commit_ts,
    trace_id: ctx.trace_id,
    hop_depth: ctx.hop_depth,
    truncated,
    locator,
    inline_payload,
  }
}

/// Length of one self-routing S3/API access key identifier.
pub const ACCESS_KEY_LEN: usize = 16;

/// Self-routing access key identifier embedding a tenant id and checksum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AccessKeyId([u8; ACCESS_KEY_LEN]);

impl AccessKeyId {
  /// Encodes a tenant id and sequence number with a 32-bit checksum.
  pub fn encode(tenant_id: TenantId, seq: u32) -> Self {
    let mut raw = [0u8; ACCESS_KEY_LEN];
    raw[..8].copy_from_slice(&tenant_id.get().to_be_bytes());
    raw[8..12].copy_from_slice(&seq.to_be_bytes());
    let checksum = ihash::hash64(&raw[..12]) as u32;
    raw[12..16].copy_from_slice(&checksum.to_be_bytes());
    Self(raw)
  }

  /// Wraps raw access key bytes after validating length and checksum.
  pub fn from_raw(raw: &[u8]) -> Option<Self> {
    let bytes: [u8; ACCESS_KEY_LEN] = raw.try_into().ok()?;
    let expected = ihash::hash64(&bytes[..12]) as u32;
    if expected.to_be_bytes() != bytes[12..16] {
      return None;
    }
    Some(Self(bytes))
  }

  /// Returns the raw encoded bytes.
  pub fn as_bytes(&self) -> &[u8] {
    &self.0
  }

  /// Extracts the embedded tenant id after checksum validation.
  pub fn tenant_id(&self) -> Option<TenantId> {
    let raw: [u8; 8] = self.0[..8].try_into().ok()?;
    TenantId::new(u64::from_be_bytes(raw))
  }

  /// Extracts the embedded sequence number.
  pub fn seq(&self) -> u32 {
    u32::from_be_bytes([self.0[8], self.0[9], self.0[10], self.0[11]])
  }
}

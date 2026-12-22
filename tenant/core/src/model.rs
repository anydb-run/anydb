//! Versioned `icode` records stored in tenant-shard system tables.

use core::fmt;

use anydb_spi_type::{EngineMask, TenantId};
use anydb_spi_tenant::{AncestorPath, TenantGate, TriggerCtx};

use crate::error::{Error, Result};

/// Resource is active.
pub const RESOURCE_ACTIVE: u8 = 0;
/// Resource is retiring its old generation.
pub const RESOURCE_RETIRING: u8 = 1;
/// Resource generation retired.
pub const RESOURCE_RETIRED: u8 = 2;

/// Trigger rule scope encoded in storage.
pub const RULE_SCOPE_SELF: u8 = 0;
/// Trigger rule scope encoded in storage for control-plane subtree rules.
pub const RULE_SCOPE_SUBTREE: u8 = 1;

/// Trigger terminal error code for hop depth exhaustion.
pub const ERR_LOOP_DEPTH_EXCEEDED: u16 = 1001;

/// Tenant node metadata row.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct TenantMeta {
  /// Tenant identifier.
  pub tenant_id: u64,
  /// Parent tenant identifier; `0` on root.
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
      timeout_ceiling: self.timeout_ceiling,
      epoch: self.epoch,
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
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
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
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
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

/// Protocol credential binding.
#[derive(Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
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
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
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

/// Resource grant row.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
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

/// Trigger rule row.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct TriggerRuleRecord {
  /// Rule identifier.
  pub rule_id: u64,
  /// Owner tenant.
  pub tenant_id: u64,
  /// Rule visibility scope.
  pub scope: u8,
  /// Target engine.
  pub engine_id: u16,
  /// Canonical source path pattern.
  pub source_pattern: String,
  /// Worker function path.
  pub target_fn_path: String,
  /// Maximum retry count.
  pub max_retry: u32,
  /// Base backoff milliseconds.
  pub base_backoff_ms: u64,
  /// Maximum causal hop depth.
  pub max_depth: u8,
  /// Whether this alert rule is protected from recursion.
  pub is_alert_rule: bool,
  /// Enabled flag.
  pub enabled: bool,
  /// Creation timestamp.
  pub created_ms: u64,
}

/// Trigger terminal error or loop breaker row.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct TriggerErrorRecord {
  /// Error row identifier.
  pub error_id: u64,
  /// Owning tenant.
  pub tenant_id: u64,
  /// Matched rule id.
  pub rule_id: u64,
  /// Trace identifier.
  pub trace_id: u64,
  /// Observed hop depth.
  pub hop_depth: u8,
  /// Error code.
  pub error_code: u16,
  /// Short diagnostic message.
  pub message: String,
  /// Creation timestamp.
  pub created_ms: u64,
}

/// Tenant-shard outbox entry staged in the producer transaction.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct OutboxEntry {
  /// Unique event id.
  pub event_id: u64,
  /// Tenant that produced the event.
  pub origin_tenant_id: u64,
  /// Tenant context the subscriber runs in.
  pub runner_tenant_id: u64,
  /// Originating engine.
  pub engine_id: u16,
  /// Canonical source path.
  pub source_path: String,
  /// Event kind.
  pub event_kind: String,
  /// Producer commit timestamp.
  pub commit_ts: u64,
  /// Causal trace id.
  pub trace_id: u64,
  /// Trigger hop count.
  pub hop_depth: u8,
  /// Whether payload was truncated.
  pub truncated: bool,
  /// Compact locator bytes for truncated payloads.
  pub locator: Vec<u8>,
  /// Inline payload bytes.
  pub inline_payload: Vec<u8>,
  /// Next delivery attempt timestamp.
  pub next_attempt_ms: u64,
  /// Matched rule identifier.
  pub rule_id: u64,
  /// Target worker module path.
  pub target_module: String,
  /// Target worker bundle subpath.
  pub target_sub_path: String,
  /// Optional immutable worker version pin.
  pub target_version: Option<String>,
  /// Current delivery attempt number.
  pub attempt: u32,
  /// Maximum delivery attempts before terminal failure.
  pub max_retry: u32,
  /// Base exponential backoff delay in milliseconds.
  pub base_backoff_ms: u64,
  /// Whether the target rule is an alert rule.
  pub is_alert_rule: bool,
}

/// Placeholder usage summary row for the usage control table.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct UsageRecord {
  /// Owning tenant.
  pub tenant_id: u64,
  /// Target engine.
  pub engine_id: u16,
  /// Used bytes.
  pub used_byte: u64,
  /// Update timestamp.
  pub updated_ms: u64,
}

/// Builds an event envelope from one rule and staged input.
pub fn envelope_for_rule(
  origin_tenant_id: TenantId,
  runner_tenant_id: TenantId,
  engine_id: anydb_spi_type::EngineId,
  input: &anydb_spi_tenant::EventInput,
  ctx: TriggerCtx,
  commit_ts: u64,
) -> anydb_spi_tenant::EventEnvelope {
  let limit = anydb_spi_tenant::MAX_INLINE_PAYLOAD_BYTE;
  let (truncated, locator, inline_payload) = if input.payload.len() > limit {
    let hash = ihash::hash64(&input.payload);
    (true, Some(hash.to_be_bytes().to_vec()), Vec::new())
  } else {
    (false, None, input.payload.clone())
  };
  anydb_spi_tenant::EventEnvelope {
    origin_tenant_id,
    runner_tenant_id,
    engine_id,
    source_path: input.source_path.clone(),
    event_kind: input.event_kind.clone(),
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
    let raw: [u8; 4] = self.0[8..12].try_into().unwrap_or([0; 4]);
    u32::from_be_bytes(raw)
  }
}

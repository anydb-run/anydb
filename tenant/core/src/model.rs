//! Domain models and R03 row conversions for the tenant control plane.

use core::fmt;

use anydb_base::crypto::{ct_eq, sha256};
use anydb_rel_sys::{
  CredentialRow, GrantRow, PrincipalRow, RESOURCE_STATE_ACTIVE, RESOURCE_STATE_PROVISIONING,
  RESOURCE_STATE_RETIRED, RESOURCE_STATE_RETIRING, ResourceRow, TenantRow,
};
use anydb_spi_tenant::TriggerCtx;
pub use anydb_spi_tenant::{CAP_CLUSTER_ADMIN, CAP_TENANT_ADMIN, TenantMeta, is_valid_route_slug};
use anydb_spi_type::TenantId;
use byte_hex::decode_hex_array;

use crate::error::{Error, Result};

/// Resource is active.
pub const RESOURCE_ACTIVE: u8 = RESOURCE_STATE_ACTIVE;
/// Resource is retiring its old generation.
pub const RESOURCE_RETIRING: u8 = RESOURCE_STATE_RETIRING;
/// Resource generation retired.
pub const RESOURCE_RETIRED: u8 = RESOURCE_STATE_RETIRED;
/// Resource quota is reserved while engine provisioning is in flight.
pub const RESOURCE_PROVISIONING: u8 = RESOURCE_STATE_PROVISIONING;

/// Strongly typed lifecycle state of a logical resource.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResourceState {
  /// Resource is active and routable.
  Active = RESOURCE_STATE_ACTIVE,
  /// Resource is retiring its old generation or cleanup retry is pending.
  Retiring = RESOURCE_STATE_RETIRING,
  /// Resource generation is retired and quota has been returned.
  Retired = RESOURCE_STATE_RETIRED,
  /// Resource quota is reserved while engine provisioning is in flight.
  Provisioning = RESOURCE_STATE_PROVISIONING,
}

impl ResourceState {
  /// Converts a persisted `u8` state discriminant into [`ResourceState`].
  #[must_use]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      RESOURCE_STATE_ACTIVE => Some(Self::Active),
      RESOURCE_STATE_RETIRING => Some(Self::Retiring),
      RESOURCE_STATE_RETIRED => Some(Self::Retired),
      RESOURCE_STATE_PROVISIONING => Some(Self::Provisioning),
      _ => None,
    }
  }

  /// Returns the persisted `u8` discriminant.
  #[must_use]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }
}

/// Strongly typed external `(source, binding)` identity attached to a bound tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SourceBinding {
  /// External source identifier (non-zero).
  pub source: u64,
  /// External source-local binding identifier (non-zero).
  pub binding: u64,
}

impl SourceBinding {
  /// Validates and constructs a non-zero `(source, binding)` pair.
  pub const fn new(source: u64, binding: u64) -> Result<Self> {
    if source == 0 || binding == 0 {
      return Err(Error::InvalidRow("invalid tenant binding"));
    }
    Ok(Self { source, binding })
  }
}

/// Trigger rule scope encoded in storage.
pub const RULE_SCOPE_SELF: u8 = 0;
/// Trigger rule scope encoded in storage for control-plane subtree rules.
pub const RULE_SCOPE_SUBTREE: u8 = 1;

/// Trigger terminal error code for hop depth exhaustion.
pub const ERR_LOOP_DEPTH_EXCEEDED: u16 = 1001;

pub(crate) fn tenant_meta_from_row(row: TenantRow) -> TenantMeta {
  TenantMeta {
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
    home_region: row.home_region,
    jurisdiction_tag: row.jurisdiction_tag,
    jurisdiction_custom: row.jurisdiction_custom,
    default_kek_id: row.default_kek_id,
    created_ms: row.created_ms,
    updated_ms: row.updated_ms,
  }
}

pub(crate) fn tenant_meta_into_row(meta: TenantMeta) -> Result<TenantRow> {
  let depth = meta
    .ancestor_li
    .len()
    .checked_sub(1)
    .and_then(|raw| u8::try_from(raw).ok())
    .ok_or(Error::InvalidRow("invalid tenant ancestor path"))?;
  Ok(TenantRow {
    tenant_id: meta.tenant_id,
    parent_id: meta.parent_id,
    depth,
    ancestor_path: meta.ancestor_li,
    name: meta.name,
    route_slug: meta.route_slug,
    suspended: meta.suspended,
    require_tls: meta.require_tls,
    quota_exceeded: meta.quota_exceeded,
    engine_mask: meta.engine_mask,
    timeout_ceiling: meta.timeout_ceiling,
    child_limit: meta.child_limit,
    resource_limit: meta.resource_limit,
    epoch: meta.epoch,
    has_local_rule_mask: meta.has_local_rule_mask,
    has_subtree_sys_rule: meta.has_subtree_sys_rule,
    home_region: meta.home_region,
    jurisdiction_tag: meta.jurisdiction_tag,
    jurisdiction_custom: meta.jurisdiction_custom,
    default_kek_id: meta.default_kek_id,
    created_ms: meta.created_ms,
    updated_ms: meta.updated_ms,
  })
}

/// Parses `#<tenant_id>` flat routes without a global index lookup.
pub fn parse_tenant_route(raw: &str) -> Option<TenantId> {
  let digits = raw.strip_prefix('#')?;
  if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  digits.parse::<u64>().ok().and_then(TenantId::new)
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
  /// Optional expiration timestamp.
  pub expires_ms: Option<u64>,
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
      expires_ms: row.expires_ms,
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
      expires_ms: self.expires_ms,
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
      expires_ms: None,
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
  /// Authoritative home region identifier (`0` = inherit tenant default).
  pub home_region: u16,
  /// Data residency jurisdiction policy tag (`0` = inherit tenant default).
  pub jurisdiction_tag: u8,
  /// Reserved custom jurisdiction sub-tag (`0` = none).
  pub jurisdiction_custom: u8,
  /// Resource KEK key identifier (`0` = inherit tenant default).
  pub default_kek_id: u32,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Last update timestamp.
  pub updated_ms: u64,
}

impl ResourceRecord {
  /// Returns the strongly typed lifecycle state of this resource.
  #[must_use]
  pub const fn lifecycle_state(&self) -> Option<ResourceState> {
    ResourceState::from_u8(self.state)
  }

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
      home_region: row.home_region,
      jurisdiction_tag: row.jurisdiction_tag,
      jurisdiction_custom: row.jurisdiction_custom,
      default_kek_id: row.default_kek_id,
      created_ms: row.created_ms,
      updated_ms,
    }
  }

  /// Converts this record into its compact SPI teardown summary.
  #[must_use]
  pub const fn pending_retire(&self) -> anydb_spi_tenant::PendingRetireResource {
    anydb_spi_tenant::PendingRetireResource {
      resource_id: self.resource_id,
      tenant_id: self.tenant_id,
      engine_id: self.engine_id,
      state: self.state,
      incarnation: self.incarnation,
    }
  }
}

/// Tenant-wide or resource-specific grant.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GrantRecord {
  /// Stable grant identifier.
  pub grant_id: u64,
  /// Local principal that issued the grant, if any.
  pub grantor_id: Option<u64>,
  /// Owning tenant.
  pub tenant_id: u64,
  /// Target resource, or no resource for tenant-wide capabilities.
  pub resource_id: Option<u64>,
  /// Granted principal id.
  pub principal_id: u64,
  /// Capability mask granted.
  pub cap_mask: u64,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Optional expiration timestamp.
  pub expires_ms: Option<u64>,
}

impl GrantRecord {
  pub(crate) fn from_row(row: GrantRow) -> Self {
    Self {
      grant_id: row.grant_id,
      grantor_id: row.grantor_id,
      tenant_id: row.tenant_id,
      resource_id: row.resource_id,
      principal_id: row.principal_id,
      cap_mask: row.cap_mask,
      created_ms: row.created_ms,
      expires_ms: row.expires_ms,
    }
  }
}

/// Returns `true` when a grant with `expires_ms` is still active at `now_ms`.
pub const fn is_grant_active(expires_ms: Option<u64>, now_ms: u64) -> bool {
  match expires_ms {
    Some(exp) => now_ms < exp,
    None => true,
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

const AK2_PREFIX: &str = "AK2";
const AK2_VERSION: u8 = 2;
const AK2_TAG_LEN: usize = 7;
const AK2_PAYLOAD_LEN: usize = 1 + 8 + 8;
const AK2_DOMAIN: &[u8] = b"anydb-s3-ak2-v1";

/// Byte length of one self-routing `AK2` S3/API access key identifier (`version + tenant_id + cred_id + tag`).
pub const ACCESS_KEY_LEN: usize = AK2_PAYLOAD_LEN + AK2_TAG_LEN;

fn ak2_tag(payload: &[u8; AK2_PAYLOAD_LEN]) -> [u8; AK2_TAG_LEN] {
  let mut msg = [0_u8; 32];
  msg[..15].copy_from_slice(AK2_DOMAIN);
  msg[15..].copy_from_slice(payload);
  let digest = sha256(&msg);
  let mut tag = [0_u8; AK2_TAG_LEN];
  tag.copy_from_slice(&digest[..AK2_TAG_LEN]);
  tag
}

/// Self-routing `AK2` access key identifier embedding a tenant id, 64-bit credential id, and SHA-256 domain tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AccessKeyId([u8; ACCESS_KEY_LEN]);

impl AccessKeyId {
  /// Encodes a tenant id and full 64-bit credential id with a 7-byte SHA-256 domain tag.
  #[must_use]
  pub fn encode_u64(tenant_id: TenantId, cred_id: u64) -> Self {
    let mut payload = [0_u8; AK2_PAYLOAD_LEN];
    payload[0] = AK2_VERSION;
    payload[1..9].copy_from_slice(&tenant_id.get().to_be_bytes());
    payload[9..17].copy_from_slice(&cred_id.to_be_bytes());
    let tag = ak2_tag(&payload);
    let mut raw = [0_u8; ACCESS_KEY_LEN];
    raw[..AK2_PAYLOAD_LEN].copy_from_slice(&payload);
    raw[AK2_PAYLOAD_LEN..].copy_from_slice(&tag);
    Self(raw)
  }

  /// Encodes a tenant id and 32-bit sequence id in `AK2` format.
  #[must_use]
  pub fn encode(tenant_id: TenantId, seq: u32) -> Self {
    Self::encode_u64(tenant_id, u64::from(seq))
  }

  /// Wraps raw access key bytes after validating version, non-zero tenant id, and domain tag.
  #[must_use]
  pub fn from_raw(raw: &[u8]) -> Option<Self> {
    let bytes: [u8; ACCESS_KEY_LEN] = raw.try_into().ok()?;
    if bytes[0] != AK2_VERSION {
      return None;
    }
    let mut payload = [0_u8; AK2_PAYLOAD_LEN];
    payload.copy_from_slice(&bytes[..AK2_PAYLOAD_LEN]);
    let expected = ak2_tag(&payload);
    if !ct_eq(&bytes[AK2_PAYLOAD_LEN..], &expected) {
      return None;
    }
    let mut tid_bytes = [0_u8; 8];
    tid_bytes.copy_from_slice(&bytes[1..9]);
    TenantId::new(u64::from_be_bytes(tid_bytes))?;
    Some(Self(bytes))
  }

  /// Formats this key as `AK2` followed by 48 uppercase hexadecimal digits.
  #[must_use]
  pub fn format_ak2(&self) -> String {
    const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(AK2_PREFIX.len() + ACCESS_KEY_LEN * 2);
    out.push_str(AK2_PREFIX);
    for &b in &self.0 {
      out.push(HEX_UPPER[usize::from(b >> 4)] as char);
      out.push(HEX_UPPER[usize::from(b & 0x0f)] as char);
    }
    out
  }

  /// Parses an `AK2` access key string (`AK2<48hex>`) and verifies its tag.
  #[must_use]
  pub fn parse_ak2(raw: &str) -> Option<Self> {
    let hex_part = raw
      .strip_prefix(AK2_PREFIX)
      .or_else(|| raw.strip_prefix("ak2"))?;
    if hex_part.len() != ACCESS_KEY_LEN * 2 {
      return None;
    }
    let bytes = decode_hex_array::<ACCESS_KEY_LEN>(hex_part.as_bytes())?;
    Self::from_raw(&bytes)
  }

  /// Returns the raw encoded bytes.
  #[must_use]
  pub fn as_bytes(&self) -> &[u8] {
    &self.0
  }

  /// Extracts the embedded tenant id.
  #[must_use]
  pub fn tenant_id(&self) -> Option<TenantId> {
    let mut raw = [0_u8; 8];
    raw.copy_from_slice(&self.0[1..9]);
    TenantId::new(u64::from_be_bytes(raw))
  }

  /// Extracts the embedded 64-bit credential identifier.
  #[must_use]
  pub fn credential_id(&self) -> u64 {
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(&self.0[9..17]);
    u64::from_be_bytes(buf)
  }
}

//! Small engine helpers shared by the construction and lookup modules.

use super::*;

pub(crate) fn overload_match_score(actual_li: &[SqlType], target_li: &[SqlType]) -> Option<u32> {
  let mut score = 0_u32;
  for (&actual, &target) in actual_li.iter().zip(target_li) {
    if actual == target {
      continue;
    }
    if actual == SqlType::Unknown {
      score = score.saturating_add(2);
    } else if matches!(
      target,
      SqlType::Any | SqlType::AnyArray | SqlType::AnyElement | SqlType::AnyNonArray
    ) {
      score = score.saturating_add(4);
    } else if can_cast(actual, target, CastContext::Implicit) {
      let step = if actual.is_integer() && target.is_integer() {
        6
      } else if actual.is_numeric() && target.is_numeric() {
        8
      } else {
        12
      };
      score = score.saturating_add(step);
    } else {
      return None;
    }
  }
  Some(score)
}

/// Derives a stable non-zero identifier from a namespace and a name.
#[inline]
pub fn seed_id(namespace: &str, name: &str) -> u64 {
  let mut raw = Vec::with_capacity(namespace.len() + name.len() + 1);
  raw.extend_from_slice(namespace.as_bytes());
  raw.push(b'@');
  raw.extend_from_slice(name.as_bytes());
  // Keep seeded IDs within positive signed 64-bit bounds so index/table encoding never overflows.
  (hash64(&raw) & 0x7fff_ffff_ffff_ffff).max(1)
}

/// Derives a stable user OID from a name.
#[inline]
pub(crate) fn seed_oid(name: &str) -> u32 {
  FIRST_USER_OID.saturating_add((hash64(name.as_bytes()) & 0x3fff_ffff) as u32)
}

/// Maps one catalog role onto its `<prefix>_sys` control-plane row.
pub(crate) fn snapshot_role(role: RoleMeta) -> TenantRole {
  TenantRole {
    tenant_id: role.tenant_id,
    role_id: role.role_id,
    engine: EngineKind::Pg,
    name: role.name,
    credential: role
      .scram_verifier
      .map_or(AuthCredential::None, AuthCredential::ScramSha256),
    scope: role.scope,
    can_login: role.can_login,
    bypass_rls: role.bypass_rls,
    can_replicate: role.can_replicate,
    conn_limit: role.conn_limit,
    valid_until_us: role
      .valid_until_us
      .and_then(|value| u64::try_from(value).ok()),
    timeout_ceiling: role.timeout_ceiling,
  }
}

/// Creates one mock client over `cluster`.
#[inline]
pub(crate) fn mock_backend(cluster: &MockCluster, keyspace: &KeyspaceCodec) -> KvBackend {
  KvBackend::Mock(MockTiKvClient::new(cluster.clone(), keyspace.clone()))
}

/// Derives a non-zero compute-node identifier from per-process startup entropy.
///
/// Every compute node must be distinguishable in usage rows, node leases and
/// cancellation signals; taking the first TiKV store id made every node share
/// one identity.
pub(crate) fn unique_node_id() -> u32 {
  let raw = LeaseOwnerId::generate().get();
  let mut bytes = [0_u8; 4];
  bytes.copy_from_slice(&raw[..4]);
  u32::from_le_bytes(bytes).max(1)
}

/// Resolves the configured keyspace against the mock cluster.
pub(crate) fn resolve_mock_keyspace(
  cluster: &MockCluster,
  cfg: &AnyDbConfig,
) -> Result<KeyspaceCodec> {
  if let Some(id) = cfg.keyspace_id {
    return Ok(KeyspaceCodec::new(id, &cfg.keyspace));
  }
  match cluster.codec(&cfg.keyspace) {
    Ok(codec) => Ok(codec),
    Err(_) if cfg.auto_create_keyspace => {
      cluster.add_keyspace(&cfg.keyspace);
      cluster.codec(&cfg.keyspace).map_err(Error::Kv)
    }
    Err(err) => Err(Error::Kv(err)),
  }
}

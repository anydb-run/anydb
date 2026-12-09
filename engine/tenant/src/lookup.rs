//! Login lookup payload, database policy and the `<prefix>_sys` load seam.

use core::{future::Future, net::IpAddr};

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, RoleScope, TenantId, TimeoutBudget, TimeoutCeiling,
};
use anydb_engine_spi::{EngineLoginReq, SessionIdentity};
use hipstr::LocalHipStr;

use crate::{
  cache::TenantEntry,
  error::{Error, Result},
  model::{AclRecord, TenantSnapshot},
  quota::conn_limit_to_cap,
};

/// Loads a tenant snapshot from `<prefix>_sys` after a local cache miss.
///
/// The trait is statically dispatched so a protocol engine binds its own
/// storage seam without a trait object, lock or `Send` requirement.
pub trait TenantLoader {
  /// Loads the snapshot of one routing name under `budget`.
  fn load_by_name(
    &self,
    name: &str,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<TenantSnapshot>>>;

  /// Loads the snapshot of one tenant identifier under `budget`.
  fn load_by_id(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<TenantSnapshot>>>;
}

/// Loader for a plane that only serves snapshots installed by its owner.
#[cfg(feature = "test-support")]
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopLoader;

#[cfg(feature = "test-support")]
impl TenantLoader for NoopLoader {
  async fn load_by_name(
    &self,
    _name: &str,
    _budget: TimeoutBudget,
  ) -> Result<Option<TenantSnapshot>> {
    Ok(None)
  }

  async fn load_by_id(
    &self,
    _tenant_id: TenantId,
    _budget: TimeoutBudget,
  ) -> Result<Option<TenantSnapshot>> {
    Ok(None)
  }
}

/// Tenant metadata and verifier returned by [`anydb_engine_spi::EngineAuthSpi::resolve_auth`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthLookup {
  /// Immutable authenticated session identity.
  pub identity: SessionIdentity,
  /// Coarse Unix microsecond expiry of the role, if one was configured.
  pub valid_until_us: Option<u64>,
  /// Protocol verifier used by the engine-specific handshake.
  pub credential: AuthCredential,
  /// Row-level security bypass privilege of the authenticated role.
  pub bypass_rls: bool,
  /// Tenant `max_conn` cap; zero disables the check.
  pub tenant_cap: u32,
  /// Engine allocation `max_conn` cap; zero disables the check.
  ///
  /// A positive value is a hard cap on this engine's connections. `0` means
  /// the engine inherits the tenant layer instead of being unlimited; the
  /// access layer must keep that distinction when it fills
  /// `db/pg/proto::AuthLookup`.
  pub engine_cap: u32,
  /// Database `max_conn` cap; zero disables the check.
  pub db_cap: u32,
  /// Role `conn_limit`, copied verbatim from `pg_authid.rolconnlimit`.
  ///
  /// The conversion contract shared with `db/pg/proto::AuthLookup` is:
  /// a negative value inherits the tenant/engine/database cap, `0` forbids
  /// every login of the role, and a positive value is a hard cap. An access
  /// layer must never turn `0` into "unlimited"; use [`Self::role_cap`] to get
  /// the normalized `Option<u32>`.
  pub role_conn_limit: i32,
  /// Cached ACL records of this engine-local role.
  ///
  /// The list is captured from the resident tenant snapshot at login time, so an
  /// engine never keeps a stale sidecar copy that a peer's ACL change cannot
  /// invalidate.
  pub acl_li: Vec<AclRecord>,
}

impl AuthLookup {
  /// Cached ACL records of the authenticated role.
  #[inline]
  pub fn acl_li(&self) -> &[AclRecord] {
    &self.acl_li
  }

  /// Whether `host` matches the supplied ACL host pattern.
  #[inline]
  pub fn host_match(&self, pattern: &str, host: &str) -> bool {
    host_match(pattern, host)
  }

  /// Selects the verifier allowed for `peer_host`.
  ///
  /// A role with no host-scoped ACL keeps its base credential. Once any ACL
  /// restricts the role, only a matching pattern may supply a credential, so a
  /// revoked host can never fall back to the unrestricted verifier.
  pub fn credential_for_host(&self, peer_host: Option<&str>) -> Option<&AuthCredential> {
    let host = peer_host.unwrap_or("");
    let mut restricted = false;
    for acl in &self.acl_li {
      restricted = true;
      if host_match(acl.pattern.as_str(), host) {
        return Some(match &acl.credential {
          AuthCredential::None => &self.credential,
          credential => credential,
        });
      }
    }
    if restricted {
      None
    } else {
      Some(&self.credential)
    }
  }
  /// SCRAM-SHA-256 verifier bytes, or `None` when password login is disabled.
  #[inline]
  pub fn scram_verifier(&self) -> Option<&[u8]> {
    self.credential.scram_bytes()
  }

  /// Role connection cap, matching [`anydb_base::resolve_conn_limit`].
  ///
  /// Returns `None` for a negative `rolconnlimit` (the role inherits the
  /// outer layers), `Some(0)` when logins are forbidden, and `Some(n)` for a
  /// positive hard cap. The access layer must preserve `Some(0)` as a denial
  /// instead of folding it into the unlimited `None`.
  #[inline]
  pub fn role_cap(&self) -> Option<u32> {
    conn_limit_to_cap(self.role_conn_limit)
  }

  /// Attaches the resolved database policy to this lookup.
  #[inline]
  pub fn with_database(
    mut self,
    db_id: DatabaseId,
    db_ceiling: TimeoutCeiling,
    db_cap: u32,
  ) -> Self {
    self.identity.db_id = db_id;
    self.identity.db_ceiling = db_ceiling;
    self.db_cap = db_cap;
    self
  }
}

/// Database-level connection cap and timeout policy of one login.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DatabasePolicy {
  /// Resolved database identifier.
  pub db_id: DatabaseId,
  /// Database timeout ceiling.
  pub db_ceiling: TimeoutCeiling,
  /// Database connection cap; zero disables the check.
  pub db_cap: u32,
}

impl DatabasePolicy {
  /// Builds one database policy.
  #[inline]
  pub const fn new(db_id: DatabaseId, db_ceiling: TimeoutCeiling, db_cap: u32) -> Self {
    Self {
      db_id,
      db_ceiling,
      db_cap,
    }
  }
}

/// Builds the authenticated identity from one resident entry.
pub(crate) fn build_lookup(
  entry: &TenantEntry,
  req: &EngineLoginReq<'_>,
  role_name: &str,
) -> Result<AuthLookup> {
  let meta = &entry.snapshot().meta;
  if !meta.enabled_engine_set.contains(req.engine) {
    return Err(Error::EngineDisabled {
      engine: req.engine,
      tenant_id: meta.tenant_id,
    });
  }
  let allocation = entry.allocation(req.engine).ok_or(Error::EngineDisabled {
    engine: req.engine,
    tenant_id: meta.tenant_id,
  })?;
  if meta.require_tls && !req.is_tls {
    return Err(Error::TlsRequired {
      tenant_id: meta.tenant_id,
    });
  }
  let role = entry
    .role(req.engine, role_name)
    .filter(|role| role.can_login)
    .ok_or(Error::RoleNotAuthorized)?;
  // A platform binding may widen the engine-local role scope, never narrow it:
  // `RoleScope` orders the cluster superuser first. The binding is keyed by the
  // engine, so another engine's role cannot be silently promoted.
  let scope = entry
    .binding(req.engine, role.role_id)
    .map_or(role.scope, |binding| binding.scope.min(role.scope));
  let identity = SessionIdentity {
    engine: req.engine,
    tenant_id: meta.tenant_id,
    tenant_name: meta.name.clone(),
    db_id: parse_database_id(req.engine, req.database_name)?,
    db_name: LocalHipStr::from(req.database_name),
    role_id: role.role_id,
    role_name: role.name.clone(),
    scope,
    is_superuser: scope == RoleScope::ClusterSuperuser,
    can_replicate: role.can_replicate,
    require_tls: meta.require_tls,
    tenant_ceiling: meta.timeout_ceiling,
    db_ceiling: TimeoutCeiling::default(),
    role_ceiling: role.timeout_ceiling,
  };
  let acl_li = entry.acl_li(req.engine, role.role_id).cloned().collect();
  Ok(AuthLookup {
    identity,
    valid_until_us: role.valid_until_us,
    credential: role.credential.clone(),
    bypass_rls: role.bypass_rls,
    tenant_cap: meta.max_conn,
    engine_cap: allocation.max_conn,
    db_cap: 0,
    role_conn_limit: role.conn_limit,
    acl_li,
  })
}

/// Whether `host` matches the ACL host `pattern`.
///
/// MariaDB-style `%`/`_` globs, backslash escapes and CIDR prefixes all resolve
/// here so every engine reads the cached ACL truth from the tenant plane instead
/// of keeping a stale sidecar copy.
#[must_use]
pub fn host_match(pattern: &str, host: &str) -> bool {
  if pattern.contains('/')
    && let Some(matched) = cidr_match(pattern, host)
  {
    return matched;
  }
  glob_match(pattern, host)
}

/// Whether `host` falls inside the CIDR `pattern`.
fn cidr_match(pattern: &str, host: &str) -> Option<bool> {
  let (network, prefix) = pattern.split_once('/')?;
  let network: IpAddr = network.parse().ok()?;
  let prefix: u8 = prefix.parse().ok()?;
  let host: IpAddr = host.parse().ok()?;
  match (network, host) {
    (IpAddr::V4(network), IpAddr::V4(host)) if prefix <= 32 => {
      let mask = v4_mask(prefix);
      Some(u32::from(network) & mask == u32::from(host) & mask)
    }
    (IpAddr::V6(network), IpAddr::V6(host)) if prefix <= 128 => {
      let mask = v6_mask(prefix);
      Some(u128::from(network) & mask == u128::from(host) & mask)
    }
    _ => Some(false),
  }
}

/// Mask of one IPv4 prefix length.
fn v4_mask(prefix: u8) -> u32 {
  if prefix == 0 {
    0
  } else {
    u32::MAX << (32 - prefix)
  }
}

/// Mask of one IPv6 prefix length.
fn v6_mask(prefix: u8) -> u128 {
  if prefix == 0 {
    0
  } else {
    u128::MAX << (128 - prefix)
  }
}

/// Linear wildcard scan with backslash escapes.
fn glob_match(pattern: &str, host: &str) -> bool {
  let pat = pattern.as_bytes();
  let raw = host.as_bytes();
  let (mut pi, mut hi) = (0_usize, 0_usize);
  let mut star: Option<(usize, usize)> = None;
  while hi < raw.len() {
    if pi < pat.len() {
      match pat[pi] {
        b'%' => {
          star = Some((pi, hi));
          pi += 1;
          continue;
        }
        b'_' => {
          pi += 1;
          hi += 1;
          continue;
        }
        b'\\' => {
          let (literal, width) = escaped_literal(pat, pi);
          if literal.eq_ignore_ascii_case(&raw[hi]) {
            pi += width;
            hi += 1;
            continue;
          }
        }
        byte if byte.eq_ignore_ascii_case(&raw[hi]) => {
          pi += 1;
          hi += 1;
          continue;
        }
        _ => {}
      }
    }
    match star {
      Some((star_pi, star_hi)) => {
        pi = star_pi + 1;
        hi = star_hi + 1;
        star = Some((star_pi, star_hi + 1));
      }
      None => return false,
    }
  }
  tail_is_wildcard(pat, pi)
}

/// Literal byte behind an escape and the pattern width it consumes.
fn escaped_literal(pat: &[u8], pos: usize) -> (u8, usize) {
  match pat.get(pos + 1) {
    Some(&literal) => (literal, 2),
    None => (b'\\', 1),
  }
}

/// Whether the pattern tail starting at `pos` matches only wildcards.
fn tail_is_wildcard(pat: &[u8], pos: usize) -> bool {
  let mut idx = pos;
  while idx < pat.len() {
    match pat[idx] {
      b'%' => idx += 1,
      _ => return false,
    }
  }
  true
}

/// Parses the numeric database index of one login request.
///
/// Only Valkey routes databases by a `u64` index. SQL engines keep the reserved
/// zero placeholder and resolve the named database in their own binder, so a
/// PostgreSQL database literally named `42` is never mistaken for index 42.
#[inline]
pub(crate) fn parse_database_id(engine: EngineKind, name: &str) -> Result<DatabaseId> {
  if engine != EngineKind::Valkey {
    return Ok(DatabaseId::new(0));
  }
  if name.is_empty() {
    return Ok(DatabaseId::new(0));
  }
  name
    .parse::<u64>()
    .map(DatabaseId::new)
    .map_err(|_| Error::InvalidDatabaseId)
}

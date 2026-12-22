//! Login lookup payload, database policy and the `<prefix>_sys` load seam.

use core::{cell::OnceCell, future::Future};

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, OrgId, RoleScope, TimeoutBudget, TimeoutCeiling,
};
use anydb_engine_spi::{EngineLoginReq, SessionIdentity};
use byte_wild::like_match_ci;
use hipstr::LocalHipStr;
use mapped_cidr::CidrNet;

use crate::{
  cache::OrgEntry,
  error::{Error, Result},
  model::{AclRecord, OrgSnapshot},
  quota::conn_limit_to_cap,
};

/// Loads an org snapshot from `<prefix>_sys` after a local cache miss.
///
/// The trait is statically dispatched so a protocol engine binds its own
/// storage seam without a trait object, lock or `Send` requirement.
pub trait OrgLoader {
  /// Loads the snapshot of one routing name under `budget`.
  fn load_by_name(
    &self,
    name: &str,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<OrgSnapshot>>>;

  /// Loads the snapshot of one org identifier under `budget`.
  fn load_by_id(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<OrgSnapshot>>>;
}

/// Org metadata and verifier returned by [`anydb_engine_spi::EngineAuthSpi::resolve_auth`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthLookup {
  /// A provisioned database is selected by the login itself.
  pub bound_db: bool,
  /// Immutable authenticated session identity.
  pub identity: SessionIdentity,
  /// Coarse Unix microsecond expiry of the role, if one was configured.
  pub valid_until_us: Option<u64>,
  /// Protocol verifier used by the engine-specific handshake.
  pub credential: AuthCredential,
  /// Row-level security bypass privilege of the authenticated role.
  pub bypass_rls: bool,
  /// Org `max_conn` cap; zero disables the check.
  pub org_cap: u32,
  /// Engine allocation `max_conn` cap; zero disables the check.
  ///
  /// A positive value is a hard cap on this engine's connections. `0` means
  /// the engine inherits the org layer instead of being unlimited; the
  /// access layer must keep that distinction when it fills
  /// `db/pg/proto::AuthLookup`.
  pub engine_cap: u32,
  /// Database `max_conn` cap; zero disables the check.
  pub db_cap: u32,
  /// Role `conn_limit`, copied verbatim from `pg_authid.rolconnlimit`.
  ///
  /// The conversion contract shared with `db/pg/proto::AuthLookup` is:
  /// a negative value inherits the org/engine/database cap, `0` forbids
  /// every login of the role, and a positive value is a hard cap. An access
  /// layer must never turn `0` into "unlimited"; use [`Self::role_cap`] to get
  /// the normalized `Option<u32>`.
  pub role_conn_limit: i32,
  /// Cached ACL records of this engine-local role.
  ///
  /// The list is captured from the resident org snapshot at login time, so an
  /// engine never keeps a stale sidecar copy that a peer's ACL change cannot
  /// invalidate.
  pub acl_li: Vec<AclRecord>,
  /// Dedicated database of a default login user, if any.
  pub dedicated_db_id: Option<DatabaseId>,
  /// Databases explicitly granted to this user through `ANYDB.DB.GRANT`.
  pub grant_db_li: Vec<DatabaseId>,
}

impl AuthLookup {
  /// Selects the verifier allowed for `peer_host`.
  ///
  /// A role with no host-scoped ACL keeps its base credential. Once any ACL
  /// restricts the role, only a matching pattern may supply a credential, so a
  /// revoked host can never fall back to the unrestricted verifier.
  pub fn credential_for_host(&self, peer_host: Option<&str>) -> Option<&AuthCredential> {
    if self.acl_li.is_empty() {
      return Some(&self.credential);
    }
    let host = peer_host.unwrap_or_default();
    // Parse the peer only once, and only if a network rule needs it.
    let address = OnceCell::new();
    let acl = self.acl_li.iter().find(|acl| {
      let pattern = acl.pattern.as_str();
      match CidrNet::parse(pattern) {
        Some(net) => address
          .get_or_init(|| host.parse().ok())
          .is_some_and(|ip| net.contains(ip)),
        // Only a real match admits the host, so a malformed pattern (a
        // dangling escape) restricts the role instead of widening it.
        None => like_match_ci(pattern, host) == Ok(true),
      }
    })?;
    Some(match &acl.credential {
      AuthCredential::None => &self.credential,
      credential => credential,
    })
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
  entry: &OrgEntry,
  req: &EngineLoginReq<'_>,
  role_name: &str,
) -> Result<AuthLookup> {
  let meta = &entry.snapshot().meta;
  meta.check_engine(req.engine)?;
  let allocation = entry.allocation(req.engine).ok_or(Error::EngineDisabled {
    engine: req.engine,
    org_id: meta.org_id,
  })?;
  if meta.require_tls && !req.is_tls {
    return Err(Error::TlsRequired {
      org_id: meta.org_id,
    });
  }
  // A role is a single-org row: the name index is already scoped to this
  // org, and the org id is rechecked so a snapshot mix-up can never
  // authorize a foreign role.
  let role = entry
    .role(req.engine, role_name)
    .filter(|role| role.org_id == meta.org_id && role.can_login)
    .ok_or(Error::RoleNotAuthorized)?;
  // A login explicitly bound to a user is valid only while that user record
  // exists in the same org and is not disabled. Pure authorization roles carry
  // no user id and therefore no billing identity.
  let user = match role.user_id {
    Some(user_id) => {
      let user = entry
        .user(user_id)
        .filter(|user| user.org_id == meta.org_id)
        .ok_or(Error::RoleNotAuthorized)?;
      if user.disabled {
        return Err(Error::RoleNotAuthorized);
      }
      Some(user)
    }
    None => None,
  };
  let dedicated_db_id = user.and_then(|user| user.dedicated_db_id);
  if let Some(dedicated) = dedicated_db_id
    && role.user_id.is_some()
    && role.allowed_db_id.is_some_and(|id| id != dedicated)
  {
    return Err(Error::RoleNotAuthorized);
  }
  let grant_db_li = role
    .user_id
    .map(|user_id| entry.snapshot().grant_db_li(user_id))
    .unwrap_or_default();
  let selected = parse_database_id(req.engine, req.database_name)?;
  // A normal member reaches a named database only through an explicit grant.
  // The target comes either from the login database name or from a role that
  // is already scoped to that database.
  let bound_target = if req.engine == EngineKind::Valkey && role.user_id.is_some() {
    dedicated_db_id.or_else(|| {
      if selected.get() != 0 && grant_db_li.binary_search(&selected).is_ok() {
        Some(selected)
      } else {
        role
          .allowed_db_id
          .filter(|id| id.get() != 0 && grant_db_li.binary_search(id).is_ok())
      }
    })
  } else {
    None
  };
  let bound_db = bound_target.is_some();
  let db_id = bound_target.unwrap_or(selected);
  if !bound_db
    && req.engine == EngineKind::Valkey
    && role.allowed_db_id.is_some_and(|id| id != selected)
  {
    return Err(Error::RoleNotAuthorized);
  }
  if req.engine == EngineKind::Valkey
    && !bound_db
    && role.user_id.is_some()
    && selected.get() != 0
    && grant_db_li.binary_search(&selected).is_err()
  {
    return Err(Error::RoleNotAuthorized);
  }
  // A platform binding may widen the engine-local role scope, never narrow it:
  // `RoleScope` orders the cluster superuser first. The binding is keyed by the
  // engine, so another engine's role cannot be silently promoted.
  let scope = entry
    .binding(req.engine, role.role_id)
    .map_or(role.scope, |binding| binding.scope.min(role.scope));
  let identity = SessionIdentity {
    user_id: role.user_id,
    engine: req.engine,
    org_id: meta.org_id,
    org_name: meta.name.clone(),
    db_id,
    db_name: LocalHipStr::from(req.database_name),
    role_id: role.role_id,
    role_name: role.name.clone(),
    scope,
    is_superuser: scope == RoleScope::ClusterSuperuser,
    can_replicate: role.can_replicate,
    require_tls: meta.require_tls,
    org_ceiling: meta.timeout_ceiling,
    db_ceiling: TimeoutCeiling::default(),
    role_ceiling: role.timeout_ceiling,
  };
  let acl_li = entry.acl_li(req.engine, role.role_id).cloned().collect();
  Ok(AuthLookup {
    bound_db,
    identity,
    valid_until_us: role.valid_until_us,
    credential: role.credential.clone(),
    bypass_rls: role.bypass_rls,
    org_cap: meta.max_conn,
    engine_cap: allocation.max_conn,
    db_cap: 0,
    role_conn_limit: role.conn_limit,
    acl_li,
    dedicated_db_id,
    grant_db_li,
  })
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

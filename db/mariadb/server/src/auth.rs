//! MariaDB multi-tenant login resolution, host ACL matching and connection
//! leases.
//!
//! [`MariaDbAuth`] reuses the frozen [`anydb_tenant::TenantPlane`] for
//! `<prefix>_sys` role metadata, four-level timeout ceilings and
//! `SYS_CONN_LEASE` accounting. On top of that plane it indexes the
//! `SYS_TENANT_ACL` host patterns of every installed snapshot, so an account
//! can be restricted to `'user'@'host'` exactly like a native server.

use core::{cell::RefCell, fmt, result::Result as CoreResult};

use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, LeaseOwnerId, RoleId, TenantId, TimeoutBudget,
};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq};
use anydb_kv::{KvClient, TiKvClient};
use anydb_mariadb_proto::AuthPlugin;
use anydb_tenant::{
  AuthLookup, ConnLeaseStore, TenantLoader, TenantPlane, TenantSnapshot, TiKvTenantStore,
};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use crate::{error::Result, host::host_match};

/// One host restriction read from `SYS_TENANT_ACL`.
#[derive(Debug, Clone)]
struct HostAcl {
  /// Tenant owning the ACL record.
  tenant_id: TenantId,
  /// Role the pattern applies to.
  role_id: RoleId,
  /// `'user'@'host'` host glob.
  pattern: LocalHipStr<'static>,
  /// Verifier attached to the ACL record; `None` inherits the role verifier.
  credential: AuthCredential,
}

/// Resolved MariaDB login returned by [`EngineAuthSpi::resolve_auth`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MariaDbLogin {
  /// Tenant, database and role metadata resolved from `<prefix>_sys`.
  pub auth: AuthLookup,
  /// Verifier selected for this login after host ACL matching.
  pub credential: AuthCredential,
  /// Authentication plugin the verifier requires.
  pub plugin: AuthPlugin,
}

/// Tenant loader and quota store bound to the shared KV backend.
pub type MariaDbTenantStore<B = TiKvClient> = TiKvTenantStore<B>;

/// Login plane bound to one static backend.
pub type MariaDbAuthPlane<B = TiKvClient> =
  MariaDbAuth<MariaDbTenantStore<B>, MariaDbTenantStore<B>>;

/// MariaDB login resolver and connection-slot accounting.
///
/// The plane type parameters let a deployment bind the durable
/// `SYS_CONN_LEASE` store and the `<prefix>_sys` reload seam.
pub struct MariaDbAuth<L = MariaDbTenantStore, S = MariaDbTenantStore> {
  plane: TenantPlane<L, S>,
  host_acl_li: RefCell<Vec<HostAcl>>,
}

impl<B: KvClient> MariaDbAuth<TiKvTenantStore<B>, TiKvTenantStore<B>> {
  /// Creates a plane over one shared TiKV-backed tenant store with a per-worker identity.
  ///
  /// `cluster_node_id` is assigned once per compute node and `core_id` must be
  /// unique within the process, so two worker cores never share one
  /// `SYS_CONN_LEASE` slice key.
  ///
  /// # Errors
  ///
  /// Returns the tenant cache or worker identity construction failure.
  pub fn with_tikv_node(
    cap: usize,
    store: MariaDbTenantStore<B>,
    cluster_node_id: u32,
    core_id: u32,
  ) -> Result<Self> {
    let plane = TenantPlane::with_node(
      cap,
      store.clone(),
      store,
      cluster_node_id,
      core_id,
      LeaseOwnerId::generate()?,
    )?;
    Ok(Self::new(plane))
  }
}

impl<L, S> MariaDbAuth<L, S> {
  /// Binds the resolver to one per-core tenant plane.
  #[must_use]
  pub fn new(plane: TenantPlane<L, S>) -> Self {
    Self {
      plane,
      host_acl_li: RefCell::new(Vec::new()),
    }
  }

  /// Tenant plane shared with the other listeners of this core.
  #[inline]
  #[must_use]
  pub fn plane(&self) -> &TenantPlane<L, S> {
    &self.plane
  }
}

impl<L: TenantLoader, S: ConnLeaseStore> MariaDbAuth<L, S> {
  /// Installs one `<prefix>_sys` snapshot and indexes its MariaDB host ACLs.
  ///
  /// A replacement snapshot first drops every ACL of the same tenant, so a
  /// revoked host pattern can never survive a reload.
  ///
  /// A snapshot reloaded by a [`TenantLoader`] lands in the shared plane cache,
  /// which does not expose its ACL rows. A loader-backed deployment must route
  /// the loaded snapshot through this method as well, so the host ACL index and
  /// the resident snapshot never diverge.
  pub fn install_snapshot(&self, snapshot: TenantSnapshot) {
    let tenant_id = snapshot.meta.tenant_id;
    self.remove_tenant(tenant_id);
    {
      let mut acl_li = self.host_acl_li.borrow_mut();
      for acl in &snapshot.acl_li {
        if acl.engine == EngineKind::MariaDb {
          acl_li.push(HostAcl {
            tenant_id,
            role_id: acl.role_id,
            pattern: acl.pattern.clone(),
            credential: acl.credential.clone(),
          });
        }
      }
    }
    self.plane.install_snapshot(snapshot);
  }

  /// Drops every indexed host ACL of one tenant.
  ///
  /// Call this whenever the owning plane evicts or invalidates the tenant, so
  /// a removed snapshot cannot keep admitting a revoked host pattern.
  pub fn remove_tenant(&self, tenant_id: TenantId) {
    self
      .host_acl_li
      .borrow_mut()
      .retain(|acl| acl.tenant_id != tenant_id);
  }

  /// Resolves one login against the local snapshot and the peer host.
  ///
  /// `peer_host` is the client address used by `'user'@'host'` matching. A
  /// login with no host information matches only an unrestricted pattern.
  ///
  /// # Errors
  ///
  /// Returns [`BaseError::Auth`] for a foreign engine, a missing verifier, an
  /// unknown role or a host outside every ACL of the account.
  pub async fn resolve_with_host(
    &self,
    req: &EngineLoginReq<'_>,
    peer_host: Option<&str>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<MariaDbLogin, BaseError> {
    if req.engine != EngineKind::MariaDb {
      return Err(BaseError::Protocol(
        "MariaDB listener received a foreign engine login",
      ));
    }
    if abort.is_aborted() {
      return Err(BaseError::Canceled);
    }
    let auth = EngineAuthSpi::resolve_auth(&self.plane, req, timeout, abort).await?;
    // The host ACL may override both the verifier and its plugin, and a role
    // without a credential can still log in through a per-host credential.
    let credential = self.host_credential(&auth, peer_host)?;
    let plugin = plugin_of(&credential).ok_or(BaseError::Auth)?;
    Ok(MariaDbLogin {
      auth,
      credential,
      plugin,
    })
  }

  /// Selects the verifier allowed for `peer_host`.
  fn host_credential(
    &self,
    auth: &AuthLookup,
    peer_host: Option<&str>,
  ) -> CoreResult<AuthCredential, BaseError> {
    let identity = &auth.identity;
    let host = peer_host.unwrap_or("");
    let acl_li = self.host_acl_li.borrow();
    let mut restricted = false;
    for acl in acl_li.iter() {
      if acl.tenant_id != identity.tenant_id || acl.role_id != identity.role_id {
        continue;
      }
      restricted = true;
      if host_match(acl.pattern.as_str(), host) {
        return Ok(match &acl.credential {
          AuthCredential::None => auth.credential.clone(),
          credential => credential.clone(),
        });
      }
    }
    if restricted {
      return Err(BaseError::Auth);
    }
    Ok(auth.credential.clone())
  }
}

/// Selects the wire plugin that verifies one stored credential.
#[must_use]
fn plugin_of(credential: &AuthCredential) -> Option<AuthPlugin> {
  match credential {
    AuthCredential::MysqlNative(_) => Some(AuthPlugin::MysqlNativePassword),
    AuthCredential::CachingSha2(_) => Some(AuthPlugin::CachingSha2Password),
    AuthCredential::Ed25519(_) => Some(AuthPlugin::ClientEd25519),
    _ => None,
  }
}

impl<L, S> fmt::Debug for MariaDbAuth<L, S> {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("MariaDbAuth")
      .field("acl_cnt", &self.host_acl_li.borrow().len())
      .finish_non_exhaustive()
  }
}

impl<L: TenantLoader, S: ConnLeaseStore> EngineAuthSpi for MariaDbAuth<L, S> {
  type Lookup = MariaDbLogin;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<Self::Lookup, BaseError> {
    self.resolve_with_host(req, None, timeout, abort).await
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<ConnLease, BaseError> {
    EngineAuthSpi::acquire_conn_lease(&self.plane, &lookup.auth, timeout, abort).await
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> CoreResult<(), BaseError> {
    EngineAuthSpi::release_conn_lease(&self.plane, lease).await
  }
}

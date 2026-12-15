//! MariaDB multi-org login resolution, host ACL matching and connection
//! leases.
//!
//! [`MariaDbAuth`] reuses the frozen [`anydb_org::OrgPlane`] for
//! `<prefix>_sys` role metadata, four-level timeout ceilings and
//! `SYS_CONN_LEASE` accounting. The plane's `resolve_with_host` already selects
//! the verifier admitted for the peer address, so this listener keeps no second
//! `SYS_ORG_ACL` copy.

use core::{fmt, result::Result as CoreResult};

use anydb_base::{AuthCredential, EngineKind, Error as BaseError, LeaseOwnerId, TimeoutBudget};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq};
use anydb_kv::{KvClient, TiKvClient};
use anydb_mariadb_proto::AuthPlugin;
use anydb_org::{AuthLookup, ConnLeaseStore, OrgLoader, OrgPlane, OrgSnapshot, TiKvOrgStore};
use hio_sync::AbortToken;

use crate::error::Result;

/// Resolved MariaDB login returned by [`EngineAuthSpi::resolve_auth`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MariaDbLogin {
  /// Org, database and role metadata resolved from `<prefix>_sys`.
  pub auth: AuthLookup,
  /// Verifier selected for this login after host ACL matching.
  pub credential: AuthCredential,
  /// Authentication plugin the verifier requires.
  pub plugin: AuthPlugin,
}

/// Org loader and quota store bound to the shared KV backend.
pub type MariaDbOrgStore<B = TiKvClient> = TiKvOrgStore<B>;

/// Login plane bound to one static backend.
pub type MariaDbAuthPlane<B = TiKvClient> = MariaDbAuth<MariaDbOrgStore<B>, MariaDbOrgStore<B>>;

/// MariaDB login resolver and connection-slot accounting.
///
/// The plane type parameters let a deployment bind the durable
/// `SYS_CONN_LEASE` store and the `<prefix>_sys` reload seam.
pub struct MariaDbAuth<L = MariaDbOrgStore, S = MariaDbOrgStore> {
  plane: OrgPlane<L, S>,
}

impl<B: KvClient> MariaDbAuth<TiKvOrgStore<B>, TiKvOrgStore<B>> {
  /// Creates a plane over one shared TiKV-backed org store with a per-worker identity.
  ///
  /// `cluster_node_id` is assigned once per compute node and `core_id` must be
  /// unique within the process, so two worker cores never share one
  /// `SYS_CONN_LEASE` slice key.
  ///
  /// # Errors
  ///
  /// Returns the org cache or worker identity construction failure.
  pub fn with_tikv_node(
    cap: usize,
    store: MariaDbOrgStore<B>,
    cluster_node_id: u32,
    core_id: u32,
  ) -> Result<Self> {
    let plane = OrgPlane::with_node(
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
  /// Binds the resolver to one per-core org plane.
  #[must_use]
  pub fn new(plane: OrgPlane<L, S>) -> Self {
    Self { plane }
  }

  /// Org plane shared with the other listeners of this core.
  #[inline]
  #[must_use]
  pub fn plane(&self) -> &OrgPlane<L, S> {
    &self.plane
  }
}

impl<L: OrgLoader, S: ConnLeaseStore> MariaDbAuth<L, S> {
  /// Installs one `<prefix>_sys` snapshot into the shared org plane.
  pub fn install_snapshot(&self, snapshot: OrgSnapshot) {
    self.plane.install_snapshot(snapshot);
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
    let auth = self
      .plane
      .resolve_with_host(req, peer_host, timeout, abort)
      .await?;
    let credential = auth.credential.clone();
    let plugin = plugin_of(&credential).ok_or(BaseError::Auth)?;
    Ok(MariaDbLogin {
      auth,
      credential,
      plugin,
    })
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
    f.debug_struct("MariaDbAuth").finish_non_exhaustive()
  }
}

impl<L: OrgLoader, S: ConnLeaseStore> EngineAuthSpi for MariaDbAuth<L, S> {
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

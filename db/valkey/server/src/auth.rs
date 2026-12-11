//! Multi-tenant Valkey login resolution and connection-slot leases.
//!
//! [`ValkeyAuth`] reuses the frozen [`anydb_tenant::TenantPlane`] for
//! `<prefix>_sys` role metadata, `EngineKind::Valkey`,
//! `AuthCredential::ValkeySha256`, TLS policy and `SYS_CONN_LEASE` accounting.
//! On top of the plane it indexes `SYS_TENANT_ACL` rows into [`AclPolicy`]
//! values, so key patterns, command categories and peer-host restrictions are
//! enforced without a second system table.

use core::{cell::RefCell, fmt, result::Result as CoreResult};
use std::rc::Rc;

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, Error as BaseError, LeaseOwnerId, RoleId, TenantId,
  TimeoutBudget,
};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq};
use anydb_kv::{KvClient, TiKvClient};
use anydb_tenant::{
  AclRecord, AuthLookup, ConnLeaseStore, TenantLoader, TenantPlane, TenantSnapshot, TiKvTenantStore,
};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};
use sha2::{Digest, Sha256};

use crate::{acl::AclPolicy, acl_host::canonical_host, error::Error};

/// SHA-256 digest of one plaintext password.
#[must_use]
pub fn sha256(raw: &[u8]) -> [u8; 32] {
  let digest = Sha256::digest(raw);
  let mut out = [0_u8; 32];
  out.copy_from_slice(&digest);
  out
}

/// Constant-time equality of two SHA-256 verifiers.
#[must_use]
pub fn constant_time_eq(left: &[u8; 32], right: &[u8; 32]) -> bool {
  left
    .iter()
    .zip(right)
    .fold(0_u8, |acc, (a, b)| acc | (a ^ b))
    == 0
}

/// Resolved ACL user bound to one login attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValkeyAclUser {
  /// Tenant, database, role and timeout metadata resolved from `<prefix>_sys`.
  pub auth: AuthLookup,
  /// Verifier selected for this login after the ACL override.
  pub credential: AuthCredential,
  /// Compiled key, command and host policy.
  pub policy: AclPolicy,
}

impl ValkeyAclUser {
  /// Tenant owning the ACL user.
  #[inline]
  #[must_use]
  pub fn tenant_id(&self) -> TenantId {
    self.auth.identity.tenant_id
  }

  /// Selected logical database.
  #[inline]
  #[must_use]
  pub fn db_id(&self) -> DatabaseId {
    self.auth.identity.db_id
  }

  /// ACL user identifier.
  #[inline]
  #[must_use]
  pub fn role_id(&self) -> RoleId {
    self.auth.identity.role_id
  }
}

/// One runtime ACL user created by `ACL SETUSER`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclUserRecord {
  /// Tenant the user belongs to.
  pub tenant_name: LocalHipStr<'static>,
  /// User name inside the tenant.
  pub name: LocalHipStr<'static>,
  /// Whether the user may log in.
  pub enabled: bool,
  /// Compiled key, command and host policy.
  pub policy: AclPolicy,
  /// Per-user verifier, or `None` to inherit the `SYS_TENANT_ROLE` verifier.
  pub credential: Option<AuthCredential>,
  /// Whether the password was explicitly cleared by `resetpass`/`reset`.
  ///
  /// A cleared password keeps [`Self::credential`] at `None` but must not fall
  /// back to the resident role verifier, so `resetpass` disables login until
  /// `><password>` or `nopass` is set again.
  pub pass_reset: bool,
}

/// Key of one runtime ACL user: tenant name and user name.
type UserKey = (LocalHipStr<'static>, LocalHipStr<'static>);

/// Key of one resident role: tenant name and role name.
type RoleKey = (LocalHipStr<'static>, LocalHipStr<'static>);

/// Runtime ACL users of one core.
type UserMap = HashMap<UserKey, AclUserRecord>;

/// Tenant name to tenant identifier index populated from snapshots.
type TenantIdMap = HashMap<LocalHipStr<'static>, TenantId>;

/// Shared compiled policy of every resident tenant role.
type PolicyMap = HashMap<(TenantId, RoleId), Rc<AclPolicy>>;

/// Tenant loader and quota store bound to the shared KV backend.
pub type ValkeyTenantStore<B = TiKvClient> = TiKvTenantStore<B>;

/// Login plane bound to one static backend.
pub type ValkeyAuthPlane<B = TiKvClient> = ValkeyAuth<ValkeyTenantStore<B>, ValkeyTenantStore<B>>;

/// Valkey login resolver and connection-slot accounting.
pub struct ValkeyAuth<L = ValkeyTenantStore, S = ValkeyTenantStore> {
  plane: TenantPlane<L, S>,
  role_id_map: RefCell<HashMap<RoleKey, RoleId>>,
  user_map: RefCell<UserMap>,
  tenant_map: RefCell<TenantIdMap>,
  /// Shared compiled policy of every resident tenant role.
  policy_map: RefCell<PolicyMap>,
  default_tenant: Option<LocalHipStr<'static>>,
}

impl<L, S> fmt::Debug for ValkeyAuth<L, S> {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ValkeyAuth")
      .field("role_cnt", &self.role_id_map.borrow().len())
      .field("user_cnt", &self.user_map.borrow().len())
      .finish_non_exhaustive()
  }
}

impl<B: KvClient + 'static> ValkeyAuth<TiKvTenantStore<B>, TiKvTenantStore<B>> {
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
    store: ValkeyTenantStore<B>,
    cluster_node_id: u32,
    core_id: u32,
  ) -> CoreResult<Self, Error> {
    let plane = TenantPlane::with_node(
      cap,
      store.clone(),
      store,
      cluster_node_id,
      core_id,
      LeaseOwnerId::generate()?,
    )
    .map_err(BaseError::from)?;
    Ok(Self::new(plane))
  }
}

impl<L: TenantLoader, S: ConnLeaseStore> ValkeyAuth<L, S> {
  /// Replaces the runtime ACL user overrides for `tenant_name` with `record_li`.
  pub(crate) fn replace_tenant_user_li(&self, tenant_name: &str, record_li: Vec<AclUserRecord>) {
    let mut map = self.user_map.borrow_mut();
    map.retain(|(tenant, _), _| tenant.as_str() != tenant_name);
    for record in record_li {
      let key = (record.tenant_name.clone(), record.name.clone());
      map.insert(key, record);
    }
  }

  /// Inserts or replaces one runtime ACL user record in memory.
  pub(crate) fn upsert_user(&self, record: AclUserRecord) {
    let key = (record.tenant_name.clone(), record.name.clone());
    self.user_map.borrow_mut().insert(key, record);
  }

  /// Binds the resolver to one per-core tenant plane.
  #[must_use]
  pub fn new(plane: TenantPlane<L, S>) -> Self {
    Self {
      plane,
      role_id_map: RefCell::new(HashMap::new()),
      user_map: RefCell::new(UserMap::new()),
      tenant_map: RefCell::new(TenantIdMap::new()),
      policy_map: RefCell::new(PolicyMap::new()),
      default_tenant: None,
    }
  }

  /// Returns the shared policy handle of one resident tenant role.
  ///
  /// A role without a runtime ACL override reuses one compiled policy across
  /// every idle slot of the same tenant and role. A runtime override keeps its
  /// own copy because `ACL SETUSER` may replace it at any time.
  pub(crate) fn shared_policy(
    &self,
    tenant_id: TenantId,
    role_id: RoleId,
    tenant_name: &str,
    role_name: &str,
    policy: &AclPolicy,
  ) -> Rc<AclPolicy> {
    let covered = self.user_map.borrow().contains_key(&(
      LocalHipStr::from(tenant_name.to_owned()),
      LocalHipStr::from(role_name.to_owned()),
    ));
    if covered {
      return Rc::new(policy.clone());
    }
    let mut map = self.policy_map.borrow_mut();
    if let Some(shared) = map.get(&(tenant_id, role_id)) {
      return Rc::clone(shared);
    }
    let shared = Rc::new(policy.clone());
    map.insert((tenant_id, role_id), Rc::clone(&shared));
    shared
  }

  /// Tenant plane shared with the other listeners of this core.
  #[inline]
  #[must_use]
  pub fn plane(&self) -> &TenantPlane<L, S> {
    &self.plane
  }

  /// Binds a deployment tenant used when no routing hint is present.
  #[must_use]
  pub fn with_default_tenant(mut self, tenant: impl Into<LocalHipStr<'static>>) -> Self {
    self.default_tenant = Some(tenant.into());
    self
  }

  /// Deployment default tenant, when configured.
  #[inline]
  #[must_use]
  pub fn default_tenant(&self) -> Option<&str> {
    self.default_tenant.as_ref().map(LocalHipStr::as_str)
  }

  /// Identifiers of every tenant resident on this core, sorted and deduplicated.
  #[must_use]
  pub fn tenant_id_li(&self) -> Vec<TenantId> {
    let mut id_li: Vec<TenantId> = self.tenant_map.borrow().values().copied().collect();
    id_li.sort_unstable_by_key(|id| id.get());
    id_li.dedup();
    id_li
  }

  /// Builds the routing request with the deployment default tenant filled in.
  fn effective_req<'a>(&'a self, req: &'a EngineLoginReq<'a>) -> EngineLoginReq<'a> {
    EngineLoginReq {
      default_tenant: req.default_tenant.or(self.default_tenant()),
      ..*req
    }
  }

  /// ACL users of one tenant: resident roles first, runtime overrides after.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] when a persisted ACL row of a resident role is
  /// invalid instead of silently serving a permissive default policy.
  pub fn user_li(&self, tenant_name: &str) -> Result<Vec<AclUserRecord>, Error> {
    let mut user_li = Vec::new();
    let tenant_id = self.tenant_map.borrow().get(tenant_name).copied();
    if let Some(tenant_id) = tenant_id {
      for ((tenant, role_name), role_id) in self.role_id_map.borrow().iter() {
        if tenant.as_str() != tenant_name {
          continue;
        }
        user_li.push(AclUserRecord {
          tenant_name: tenant.clone(),
          name: role_name.clone(),
          enabled: true,
          policy: self.role_policy(tenant_id, *role_id)?,
          credential: None,
          pass_reset: false,
        });
      }
    }
    for record in self
      .user_map
      .borrow()
      .values()
      .filter(|record| record.tenant_name.as_str() == tenant_name)
    {
      match user_li.iter_mut().find(|entry| entry.name == record.name) {
        Some(entry) => *entry = record.clone(),
        None => user_li.push(record.clone()),
      }
    }
    Ok(user_li)
  }

  /// Runtime or resident ACL user of one tenant.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] when a persisted ACL row of the resident role
  /// is invalid, so the caller never reports a permissive default policy.
  pub fn get_user(&self, tenant_name: &str, name: &str) -> Result<Option<AclUserRecord>, Error> {
    if let Some(record) = self.user(tenant_name, name) {
      return Ok(Some(record));
    }
    let role_id = self
      .role_id_map
      .borrow()
      .get(&(
        LocalHipStr::from(tenant_name.to_owned()),
        LocalHipStr::from(name.to_owned()),
      ))
      .copied();
    let tenant_id = self.tenant_map.borrow().get(tenant_name).copied();
    let (Some(role_id), Some(tenant_id)) = (role_id, tenant_id) else {
      return Ok(None);
    };
    Ok(Some(AclUserRecord {
      tenant_name: LocalHipStr::from(tenant_name.to_owned()),
      name: LocalHipStr::from(name.to_owned()),
      enabled: true,
      policy: self.role_policy(tenant_id, role_id)?,
      credential: None,
      pass_reset: false,
    }))
  }

  /// Runtime ACL user of one tenant.
  #[must_use]
  pub fn user(&self, tenant_name: &str, name: &str) -> Option<AclUserRecord> {
    self
      .user_map
      .borrow()
      .get(&(
        LocalHipStr::from(tenant_name.to_owned()),
        LocalHipStr::from(name.to_owned()),
      ))
      .cloned()
  }

  /// Validates and previews one `ACL SETUSER` invocation without mutating state.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for a malformed clause.
  /// Validates and previews `ACL SETUSER` over an explicit base record.
  ///
  /// A runtime ACL CAS reads the persisted document inside its transaction and
  /// passes that record here, so two peers never merge clauses over stale local
  /// state.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for a malformed clause.
  pub(crate) fn preview_set_user_from(
    &self,
    tenant_name: &str,
    name: &str,
    clause_li: &[Vec<u8>],
    existing: Option<AclUserRecord>,
  ) -> Result<AclUserRecord, Error> {
    validate_clause_li(clause_li)?;
    let mut record = match existing {
      Some(record) => record,
      None => AclUserRecord {
        tenant_name: LocalHipStr::from(tenant_name.to_owned()),
        name: LocalHipStr::from(name.to_owned()),
        enabled: true,
        policy: self.resident_policy(tenant_name, name)?,
        credential: None,
        pass_reset: false,
      },
    };
    apply_user_clause_li(&mut record, clause_li)?;
    Ok(record)
  }

  /// Applies one `ACL SETUSER` invocation.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for a malformed clause.
  pub fn set_user(
    &self,
    tenant_name: &str,
    name: &str,
    clause_li: &[Vec<u8>],
  ) -> Result<(), Error> {
    validate_clause_li(clause_li)?;
    let key = (
      LocalHipStr::from(tenant_name.to_owned()),
      LocalHipStr::from(name.to_owned()),
    );
    // A new override starts from the role binding installed by `<prefix>_sys`,
    // so an `ACL SETUSER` that only adds key patterns keeps the host and
    // category restrictions of the resident role.
    let seed = self.resident_policy(tenant_name, name)?;
    let mut map = self.user_map.borrow_mut();
    let record = map.entry(key).or_insert_with(move || AclUserRecord {
      tenant_name: LocalHipStr::from(tenant_name.to_owned()),
      name: LocalHipStr::from(name.to_owned()),
      enabled: true,
      policy: seed,
      credential: None,
      pass_reset: false,
    });
    apply_user_clause_li(record, clause_li)
  }

  fn resident_policy(&self, tenant_name: &str, name: &str) -> Result<AclPolicy, Error> {
    let role_key = (
      LocalHipStr::from(tenant_name.to_owned()),
      LocalHipStr::from(name.to_owned()),
    );
    let role_id = self.role_id_map.borrow().get(&role_key).copied();
    let tenant_id = self.tenant_map.borrow().get(tenant_name).copied();
    let (Some(role_id), Some(tenant_id)) = (role_id, tenant_id) else {
      return Ok(AclPolicy::default());
    };
    self.role_policy(tenant_id, role_id)
  }

  /// Compiles the resident ACL records of one engine-local role.
  ///
  /// A malformed persisted row is returned as an error instead of falling back
  /// to the permissive default policy.
  fn role_policy(&self, tenant_id: TenantId, role_id: RoleId) -> Result<AclPolicy, Error> {
    let record_li = self.plane.acl_li(tenant_id, EngineKind::Valkey, role_id);
    AclPolicy::try_from_record_li(&record_li)
  }

  /// Removes one runtime ACL user.
  #[must_use]
  pub fn del_user(&self, tenant_name: &str, name: &str) -> bool {
    self
      .user_map
      .borrow_mut()
      .remove(&(
        LocalHipStr::from(tenant_name.to_owned()),
        LocalHipStr::from(name.to_owned()),
      ))
      .is_some()
  }
}

impl<L: TenantLoader, S: ConnLeaseStore> ValkeyAuth<L, S> {
  /// Installs one `<prefix>_sys` snapshot and indexes its Valkey ACL rows.
  ///
  /// A replacement snapshot first drops every indexed binding and runtime user
  /// of the same tenant, so a revoked pattern can never survive a reload.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] if any persisted ACL clause is invalid, and
  /// leaves the indexed state untouched in that case.
  pub fn install_snapshot(&self, snapshot: TenantSnapshot) -> Result<(), Error> {
    let tenant_name = snapshot.meta.name.clone();
    let tenant_id = snapshot.meta.tenant_id;
    let mut role_li = Vec::with_capacity(snapshot.role_li.len());
    for role in &snapshot.role_li {
      if role.engine != EngineKind::Valkey {
        continue;
      }
      let acl_li: Vec<AclRecord> = snapshot
        .acl_li
        .iter()
        .filter(|acl| acl.engine == EngineKind::Valkey && acl.role_id == role.role_id)
        .cloned()
        .collect();
      // Validate every persisted clause before the snapshot becomes visible.
      let _ = AclPolicy::try_from_record_li(&acl_li)?;
      role_li.push((role.name.clone(), role.role_id));
    }
    {
      let mut slot = self.role_id_map.borrow_mut();
      slot.retain(|(tenant, _), _| tenant != &tenant_name);
      for (role_name, role_id) in role_li {
        slot.insert((tenant_name.clone(), role_name), role_id);
      }
    }
    self
      .tenant_map
      .borrow_mut()
      .insert(tenant_name.clone(), tenant_id);
    self
      .user_map
      .borrow_mut()
      .retain(|(tenant, _), _| tenant != &tenant_name);
    // A reloaded snapshot may carry different ACL clauses for the same role,
    // so the shared policy of that tenant is dropped and rebuilt on demand.
    self
      .policy_map
      .borrow_mut()
      .retain(|(tenant, _), _| *tenant != tenant_id);
    self.plane.install_snapshot(snapshot);
    Ok(())
  }

  /// Resolves the target `(TenantId, tenant_name)` for routing without checking
  /// `default` user password, enabled state, or peer host restrictions.
  ///
  /// # Errors
  ///
  /// Returns [`Error::ForeignEngine`], [`Error::Base`], or [`Error::Auth`].
  pub(crate) async fn resolve_tenant(
    &self,
    req: &EngineLoginReq<'_>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<(TenantId, LocalHipStr<'static>), Error> {
    if req.engine != EngineKind::Valkey {
      return Err(Error::ForeignEngine);
    }
    if abort.is_aborted() {
      return Err(BaseError::Canceled.into());
    }
    let effective = self.effective_req(req);
    let resolved = effective.resolve();
    let Some(tenant_name) = resolved.tenant_name else {
      return Err(Error::Auth);
    };
    if let Some(tid) = self.tenant_map.borrow().get(tenant_name).copied() {
      return Ok((tid, LocalHipStr::from(tenant_name.to_owned())));
    }
    let route_default = EngineLoginReq {
      role_name: "default",
      tenant_hint: Some(tenant_name),
      ..effective
    };
    // The TiKV tenant store state machine is large, so box each nested lookup
    // instead of inlining it into this future.
    let lookup = match Box::pin(EngineAuthSpi::resolve_auth(
      &self.plane,
      &route_default,
      timeout,
      abort,
    ))
    .await
    {
      Ok(auth) => auth,
      Err(err) => {
        if resolved.role_name.eq_ignore_ascii_case("default") {
          return Err(Error::from(err));
        }
        let route_role = EngineLoginReq {
          role_name: resolved.role_name,
          tenant_hint: Some(tenant_name),
          ..effective
        };
        Box::pin(EngineAuthSpi::resolve_auth(
          &self.plane,
          &route_role,
          timeout,
          abort,
        ))
        .await
        .map_err(Error::from)?
      }
    };
    let tid = lookup.identity.tenant_id;
    let name = lookup.identity.tenant_name;
    self.tenant_map.borrow_mut().insert(name.clone(), tid);
    Ok((tid, name))
  }

  /// Resolves one login together with its peer-host restriction.
  ///
  /// `peer_host` is canonicalized before matching, so an IPv4-mapped IPv6 peer
  /// reaches the same CIDR rule as its IPv4 form.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Auth`] for a foreign engine, a disabled runtime user, a
  /// missing verifier or a peer outside every host rule.
  pub async fn resolve_with_host(
    &self,
    req: &EngineLoginReq<'_>,
    peer_host: Option<&str>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<ValkeyAclUser, Error> {
    if req.engine != EngineKind::Valkey {
      return Err(Error::ForeignEngine);
    }
    if abort.is_aborted() {
      return Err(BaseError::Canceled.into());
    }
    let effective = self.effective_req(req);
    let auth_res = Box::pin(EngineAuthSpi::resolve_auth(
      &self.plane,
      &effective,
      timeout,
      abort,
    ))
    .await
    .map_err(Error::from);
    let (auth, credential, policy) = match auth_res {
      Ok(auth) => {
        let tenant_name = auth.identity.tenant_name.clone();
        let role_name = auth.identity.role_name.clone();
        let runtime = self
          .user_map
          .borrow()
          .get(&(tenant_name.clone(), role_name))
          .cloned();
        match runtime {
          Some(record) => {
            if !record.enabled {
              return Err(Error::Auth);
            }
            let credential = match record.credential {
              Some(credential) => credential,
              // An explicit `resetpass`/`reset` must not resurrect the
              // resident `SYS_TENANT_ROLE` verifier; only an untouched
              // runtime override inherits it.
              None if record.pass_reset => return Err(Error::Auth),
              None => auth.credential.clone(),
            };
            (auth, credential, record.policy)
          }
          None => {
            let policy = AclPolicy::try_from_record_li(auth.acl_li())?;
            let credential = auth.credential.clone();
            (auth, credential, policy)
          }
        }
      }
      Err(err) if !req.role_name.eq_ignore_ascii_case("default") => {
        let (role_only, explicit_tenant) = match req.role_name.rsplit_once('@') {
          Some((role, tenant)) if !role.is_empty() && !tenant.is_empty() => (role, Some(tenant)),
          _ => (req.role_name, None),
        };
        let fallback = EngineLoginReq {
          role_name: "default",
          tenant_hint: explicit_tenant.or(effective.tenant_hint),
          ..effective
        };
        let mut base_auth = Box::pin(EngineAuthSpi::resolve_auth(
          &self.plane,
          &fallback,
          timeout,
          abort,
        ))
        .await
        .map_err(Error::from)?;
        let runtime = self
          .user_map
          .borrow()
          .get(&(
            base_auth.identity.tenant_name.clone(),
            LocalHipStr::from(role_only.to_owned()),
          ))
          .cloned()
          .ok_or(err)?;
        if !runtime.enabled {
          return Err(Error::Auth);
        }
        let Some(credential) = runtime.credential else {
          return Err(Error::Auth);
        };
        base_auth.identity.role_name = runtime.name;
        base_auth.credential = credential.clone();
        (base_auth, credential, runtime.policy)
      }
      Err(err) => return Err(err),
    };
    let host = peer_host.map(canonical_host);
    if !policy.allows_host(host.as_deref()) {
      return Err(Error::Auth);
    }
    Ok(ValkeyAclUser {
      auth,
      credential,
      policy,
    })
  }
}

impl<L: TenantLoader, S: ConnLeaseStore> EngineAuthSpi for ValkeyAuth<L, S> {
  type Lookup = ValkeyAclUser;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<Self::Lookup, BaseError> {
    // Box the host matcher so the login state machine stays off the caller's
    // default thread stack.
    Box::pin(self.resolve_with_host(req, None, timeout, abort))
      .await
      .map_err(BaseError::from)
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<ConnLease, BaseError> {
    Box::pin(EngineAuthSpi::acquire_conn_lease(
      &self.plane,
      &lookup.auth,
      timeout,
      abort,
    ))
    .await
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> CoreResult<(), BaseError> {
    Box::pin(EngineAuthSpi::release_conn_lease(&self.plane, lease)).await
  }
}

fn validate_clause_li(clause_li: &[Vec<u8>]) -> CoreResult<(), Error> {
  if clause_li
    .iter()
    .any(|clause| clause.iter().any(u8::is_ascii_control))
  {
    return Err(Error::Protocol("ACL clause contains a control byte"));
  }
  Ok(())
}

fn apply_user_clause_li(
  record: &mut AclUserRecord,
  clause_li: &[Vec<u8>],
) -> CoreResult<(), Error> {
  for clause in clause_li {
    if clause.eq_ignore_ascii_case(b"on") {
      record.enabled = true;
    } else if clause.eq_ignore_ascii_case(b"off") {
      record.enabled = false;
    } else if clause.eq_ignore_ascii_case(b"nopass") {
      record.credential = Some(AuthCredential::None);
      record.pass_reset = false;
    } else if clause.eq_ignore_ascii_case(b"resetpass") {
      record.credential = None;
      record.pass_reset = true;
    } else if let Some(password) = clause.strip_prefix(b">") {
      record.credential = Some(AuthCredential::ValkeySha256(sha256(password)));
      record.pass_reset = false;
    } else if clause.eq_ignore_ascii_case(b"reset") {
      record.enabled = true;
      record.policy = AclPolicy::default();
      record.credential = None;
      record.pass_reset = true;
    } else {
      record.policy.apply_clause(clause)?;
    }
  }
  Ok(())
}

//! Authoritative login routing and runtime-user resolution over `<prefix>_sys`.

use core::result::Result as CoreResult;

use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, RoleScope, TenantId, TimeoutBudget,
  TimeoutCeiling,
};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq};
use anydb_tenant::{ConnLeaseStore, TenantLoader, TenantRole, TenantSnapshot};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use super::{
  AclUserRecord, TenantMetaInfo, ValkeyAclUser, ValkeyAuth, resident_verifier_li, runtime_lookup,
  runtime_verifier_li,
};
use crate::{
  acl::{AclPolicy, canonical_host},
  error::Error,
};

impl<L: TenantLoader, S: ConnLeaseStore> ValkeyAuth<L, S> {
  /// Resolves the target `(TenantId, tenant_name)` directly from `<prefix>_sys`.
  ///
  /// The tenant snapshot is loaded by routing name through the authoritative
  /// loader; no role of the target tenant is borrowed to discover its identity.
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
    if let Some(tid) = self.tenant_map.borrow().get(tenant_name) {
      return Ok((tid, LocalHipStr::from(tenant_name.to_owned())));
    }
    let meta = self.tenant_meta_info(tenant_name, timeout).await?;
    Ok((meta.meta.tenant_id, meta.meta.name))
  }

  /// Resolves one login together with its peer-host restriction.
  ///
  /// A resident role is resolved by [`EngineAuthSpi::resolve_auth`]. A user that
  /// exists only as an `ACL SETUSER` document is resolved from the authoritative
  /// tenant snapshot and that document, never from a borrowed `default` role.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Auth`] for a foreign engine, a disabled user, a missing
  /// verifier or a peer outside every host rule.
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
    let resolved = effective.resolve();
    let Some(tenant_name) = resolved.tenant_name else {
      return Err(Error::Auth);
    };
    let role_name = resolved.role_name;
    let runtime = self.user(tenant_name, role_name);
    let auth_res = Box::pin(EngineAuthSpi::resolve_auth(
      &self.plane,
      &effective,
      timeout,
      abort,
    ))
    .await
    .map_err(Error::from);
    let (auth, policy, nopass, verifier_li) = match auth_res {
      Ok(auth) => match runtime {
        Some(record) => {
          if !record.enabled {
            return Err(Error::Auth);
          }
          // A persisted runtime user never inherits the resident credential;
          // an override of a resident role does.
          let inherit = !record.is_runtime_role;
          let (nopass, verifier_li) = runtime_verifier_li(&record, &auth, inherit)?;
          let policy = self.effective_policy(tenant_name, &record);
          (auth, policy, nopass, verifier_li)
        }
        None => {
          let policy = AclPolicy::try_from_record_li(auth.acl_li())?;
          let nopass = matches!(auth.credential, AuthCredential::None);
          let verifier_li = resident_verifier_li(&auth.credential);
          (auth, policy, nopass, verifier_li)
        }
      },
      Err(err) => {
        // Only a missing resident role may fall back to a runtime ACL
        // document. A timeout, a storage fault, a cancellation, a disabled
        // tenant or a disabled role must reach the caller unchanged.
        if !matches!(err, Error::Base(BaseError::Auth))
          || !self.runtime_role_missing(&effective, tenant_name, role_name)
        {
          return Err(err);
        }
        let Some(record) = runtime else {
          return Err(err);
        };
        if !record.enabled || (!record.nopass && record.verifier_li.is_empty()) {
          return Err(Error::Auth);
        }
        let meta = self.tenant_meta_info(tenant_name, timeout).await?;
        let auth = runtime_lookup(&meta, &effective, &record);
        let (nopass, verifier_li) = runtime_verifier_li(&record, &auth, false)?;
        let policy = self.effective_policy(tenant_name, &record);
        (auth, policy, nopass, verifier_li)
      }
    };
    let host = peer_host.map(canonical_host);
    if !policy.allows_host(host.as_deref()) {
      return Err(Error::Auth);
    }
    Ok(ValkeyAclUser {
      auth,
      policy,
      nopass,
      verifier_li,
    })
  }

  /// Whether the login failure is an explicit missing resident role.
  ///
  /// The tenant must already be resident and loggable, and the requested role
  /// must be absent from its snapshot; anything else is a real failure.
  fn runtime_role_missing(
    &self,
    req: &EngineLoginReq<'_>,
    tenant_name: &str,
    role_name: &str,
  ) -> bool {
    let Some(meta) = self.tenant_meta_map.borrow().get(tenant_name) else {
      return false;
    };
    if !meta.meta.enabled_engine_set.contains(EngineKind::Valkey)
      || (meta.meta.require_tls && !req.is_tls)
    {
      return false;
    }
    let role_key = (
      LocalHipStr::from(tenant_name.to_owned()),
      LocalHipStr::from(role_name.to_owned()),
    );
    !self.role_id_map.borrow().contains_key(&role_key)
  }

  /// Loads and caches the authoritative metadata of one tenant.
  async fn tenant_meta_info(
    &self,
    tenant_name: &str,
    timeout: TimeoutBudget,
  ) -> CoreResult<TenantMetaInfo, Error> {
    if let Some(meta) = self.tenant_meta_map.borrow().get(tenant_name) {
      return Ok(meta);
    }
    let snapshot = self
      .loader
      .load_by_name(tenant_name, timeout)
      .await
      .map_err(|err| Error::Base(err.to_base()))?
      .ok_or(Error::Auth)?;
    let meta = TenantMetaInfo::from_snapshot(&snapshot);
    self.install_snapshot(snapshot)?;
    Ok(meta)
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

/// Builds the login role row of one runtime-only ACL user.
pub(super) fn runtime_tenant_role(
  record: &AclUserRecord,
  tenant_id: TenantId,
  existing: Option<&TenantRole>,
) -> TenantRole {
  let credential = record
    .verifier_li
    .first()
    .cloned()
    .unwrap_or(AuthCredential::None);
  let can_login = record.enabled;
  let (
    pg_oid,
    scope,
    allowed_db_id,
    can_create_db,
    can_create_role,
    bypass_rls,
    can_replicate,
    conn_limit,
    valid_until_us,
    timeout_ceiling,
  ) = existing.map_or(
    (
      0_u32,
      RoleScope::DatabaseScoped,
      None,
      false,
      false,
      false,
      false,
      -1_i32,
      None,
      TimeoutCeiling::default(),
    ),
    |role| {
      (
        role.pg_oid,
        role.scope,
        role.allowed_db_id,
        role.can_create_db,
        role.can_create_role,
        role.bypass_rls,
        role.can_replicate,
        role.conn_limit,
        role.valid_until_us,
        role.timeout_ceiling,
      )
    },
  );
  TenantRole {
    user_id: existing.and_then(|role| role.user_id),
    tenant_id,
    role_id: record.role_id,
    engine: EngineKind::Valkey,
    pg_oid,
    name: record.name.clone(),
    credential,
    scope,
    allowed_db_id,
    can_login,
    can_create_db,
    can_create_role,
    bypass_rls,
    can_replicate,
    conn_limit,
    valid_until_us,
    timeout_ceiling,
  }
}

/// Inserts or replaces one role row inside a snapshot.
pub(super) fn upsert_snapshot_role(snapshot: &mut TenantSnapshot, role: TenantRole) {
  snapshot.role_li.retain(|current| {
    current.engine != role.engine || (current.role_id != role.role_id && current.name != role.name)
  });
  snapshot.role_li.push(role);
}

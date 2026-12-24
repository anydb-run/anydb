//! Per-core tenant authentication, `EngineAuthSpi`, `LeaseRenewSpi`, and authorization.

use anydb_rel_sys::{GlobalRouteRow, GlobalRouteRowKey, PrincipalPgRow, PrincipalPgRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{
  AuthReq, AuthSession, CapMask, ConnLease, EngineAuthSpi, EngineLoginReq, Error as SpiError,
  LeaseRenewSpi, Result as SpiResult, TenantAuthSpi, TenantGate, TriggerCtx,
};
use anydb_spi_type::{DeadlineMs, EngineId, PrincipalId, ResourceId, TenantId};
use hio_sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  model::{CredentialRecord, PrincipalRecord, TenantMeta},
  plane::{TenantPlane, resource_owner_route_key},
};

/// Resolved engine-authentication snapshot produced by [`TenantPlane::resolve_auth`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineAuthLookup {
  /// Protocol engine handling this connection.
  pub engine_id: EngineId,
  /// Resolved target tenant metadata.
  pub tenant: TenantMeta,
  /// Fresh effective gate evaluated at login resolution time.
  pub gate: TenantGate,
  /// Resolved principal identity.
  pub principal: PrincipalRecord,
  /// Optional PostgreSQL role capability attributes.
  pub pg: Option<PrincipalPgRow>,
  /// Engine credentials bound to the principal.
  pub cred_li: Vec<CredentialRecord>,
  /// Requested database or resource name.
  pub database_name: Box<str>,
}

pub(crate) fn to_spi_err(err: Error) -> SpiError {
  match err {
    Error::Spi(inner) => inner,
    Error::Conflict => SpiError::Conflict,
    Error::NotFound => SpiError::NotFound,
    Error::GateBlocked => SpiError::GateBlocked,
    Error::PermissionDenied => SpiError::PermissionDenied,
    Error::InvalidRow(reason) => SpiError::InvalidRow(Box::from(reason)),
    Error::Unsupported(reason) => SpiError::InvalidArgument(reason),
    other => SpiError::Backend(other.to_string().into_boxed_str()),
  }
}

impl<S: KvStore + Clone> TenantAuthSpi for TenantPlane<S> {
  fn check_gate(&self, tenant_id: TenantId) -> TenantGate {
    if self.gate_is_stale() {
      return TenantGate {
        suspended: true,
        quota_exceeded: true,
        ..TenantGate::default()
      };
    }
    self.cached_gate(tenant_id)
  }

  async fn authenticate(&self, req: &AuthReq<'_>) -> SpiResult<Option<AuthSession>> {
    if self.gate_is_stale() {
      return Err(SpiError::GateBlocked);
    }
    let login = EngineLoginReq {
      engine_id: req.engine_id,
      principal_name: req.principal_name,
      database_name: "",
      tenant_hint: req.route_slug,
      sni_host: req.sni_host,
      is_tls: req.is_tls,
      default_tenant: Some("root"),
    };
    let resolved = login.resolve();
    let tenant_id = if let Some(tid) = req.tenant_hint {
      tid
    } else {
      let Some(name) = resolved.tenant_name else {
        return Ok(None);
      };
      let Some(tid) = self.resolve_tenant_name(name).await.map_err(to_spi_err)? else {
        return Ok(None);
      };
      tid
    };
    if self.retired_gate_set.borrow().contains(&tenant_id.get()) {
      return Err(SpiError::GateBlocked);
    }
    if self
      .load_tenant(tenant_id)
      .await
      .map_err(to_spi_err)?
      .is_none()
    {
      if self
        .load_retire_done_token(tenant_id)
        .await
        .map_err(to_spi_err)?
        .is_some()
      {
        return Err(SpiError::GateBlocked);
      }
      return Ok(None);
    }
    self.ensure_gate_slot(tenant_id).await.map_err(to_spi_err)?;
    let gate = self.check_gate_fresh(tenant_id).map_err(to_spi_err)?;
    if gate.blocks_engine(req.engine_id) {
      return Err(SpiError::GateBlocked);
    }
    if gate.require_tls && !req.is_tls {
      return Err(SpiError::PermissionDenied);
    }
    let Some(principal) = self
      .principal_by_name(tenant_id, resolved.principal_name)
      .await
      .map_err(to_spi_err)?
    else {
      return Ok(None);
    };
    if !principal.enabled {
      return Ok(None);
    }
    let cred_li = self
      .credentials_of(tenant_id, principal.principal_id, req.engine_id)
      .await
      .map_err(to_spi_err)?;
    let matched = cred_li.iter().any(|cred| {
      cred.enabled && cred.kind == req.credential_kind && ct_eq(&cred.secret, req.credential)
    });
    if !matched {
      return Ok(None);
    }
    let Some(principal_id) = PrincipalId::new(principal.principal_id) else {
      return Err(SpiError::InvalidRow(Box::from("zero principal id")));
    };
    Ok(Some(AuthSession {
      tenant_id,
      principal_id,
      engine_id: req.engine_id,
      cap_mask: CapMask::from_raw(principal.cap_mask),
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    }))
  }

  async fn authorize(
    &self,
    session: &AuthSession,
    resource_id: ResourceId,
    cap: CapMask,
  ) -> SpiResult<bool> {
    if self.gate_is_stale() {
      return Ok(false);
    }
    if self.retired_gate_set.borrow().contains(&session.tenant_id.get()) {
      return Ok(false);
    }
    if self
      .load_tenant(session.tenant_id)
      .await
      .map_err(to_spi_err)?
      .is_none()
    {
      return Ok(false);
    }
    self
      .ensure_gate_slot(session.tenant_id)
      .await
      .map_err(to_spi_err)?;
    let caller_gate = self.check_gate_fresh(session.tenant_id).map_err(to_spi_err)?;
    if caller_gate.blocks_engine(session.engine_id) {
      return Ok(false);
    }
    let Some(tenant_id) = self
      .resource_tenant(resource_id.get())
      .await
      .map_err(to_spi_err)?
    else {
      return Ok(false);
    };
    if self.retired_gate_set.borrow().contains(&tenant_id.get()) {
      return Ok(false);
    }
    let Some(meta) = self.load_tenant(tenant_id).await.map_err(to_spi_err)? else {
      return Ok(false);
    };
    self.ensure_gate_slot(tenant_id).await.map_err(to_spi_err)?;
    let target_gate = self.check_gate_fresh(tenant_id).map_err(to_spi_err)?;
    if target_gate.blocks_engine(session.engine_id) {
      return Ok(false);
    }
    if tenant_id != session.tenant_id && !(session.is_system && meta.managed_by(session.tenant_id))
    {
      return Ok(false);
    }
    if session.is_system {
      return Ok(true);
    }
    if !session.cap_mask.contains(cap) {
      return Ok(false);
    }
    let Some(grant) = self
      .get_grant(tenant_id, resource_id.get(), session.principal_id.get())
      .await
      .map_err(to_spi_err)?
    else {
      return Ok(false);
    };
    Ok(CapMask::from_raw(grant.cap_mask).contains(cap))
  }

  async fn acquire_lease(&self, session: &AuthSession) -> SpiResult<ConnLease> {
    self
      .acquire_lease_inner(session.tenant_id, session.principal_id, session.engine_id)
      .await
  }

  async fn release_lease(&self, lease: ConnLease) -> SpiResult<()> {
    self.release_lease_inner(lease)
  }
}

impl<S: KvStore + Clone> EngineAuthSpi for TenantPlane<S> {
  type Lookup = EngineAuthLookup;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> SpiResult<Self::Lookup> {
    self.check_abort_deadline(deadline, Some(abort))?;
    if self.gate_is_stale() {
      return Err(SpiError::GateBlocked);
    }
    let resolved = req.resolve();
    let tenant_id = match resolved.tenant_name {
      Some(name) => self
        .resolve_tenant_name(name)
        .await
        .map_err(to_spi_err)?
        .ok_or(SpiError::NotFound)?,
      None => TenantId::ROOT,
    };
    if self.retired_gate_set.borrow().contains(&tenant_id.get()) {
      return Err(SpiError::GateBlocked);
    }
    let Some(tenant) = self.load_tenant(tenant_id).await.map_err(to_spi_err)? else {
      if self
        .load_retire_done_token(tenant_id)
        .await
        .map_err(to_spi_err)?
        .is_some()
      {
        return Err(SpiError::GateBlocked);
      }
      return Err(SpiError::NotFound);
    };
    self.ensure_gate_slot(tenant_id).await.map_err(to_spi_err)?;
    let gate = self.check_gate_fresh(tenant_id).map_err(to_spi_err)?;
    if gate.blocks_engine(req.engine_id) {
      return Err(SpiError::GateBlocked);
    }
    if gate.require_tls && !req.is_tls {
      return Err(SpiError::PermissionDenied);
    }
    let principal = self
      .principal_by_name(tenant_id, resolved.principal_name)
      .await
      .map_err(to_spi_err)?
      .ok_or(SpiError::NotFound)?;
    if !principal.enabled {
      return Err(SpiError::PermissionDenied);
    }
    let ptxn = self
      .begin_rel(tenant_id, PrincipalPgRow::TABLE)
      .await
      .map_err(to_spi_err)?;
    let pg = PrincipalPgRow::get(
      &ptxn,
      &PrincipalPgRowKey {
        tenant_id: tenant_id.get(),
        principal_id: principal.principal_id,
      },
    )
    .await
    .map_err(Into::into)
    .map_err(to_spi_err)?;
    ptxn.rollback().await.map_err(Into::into).map_err(to_spi_err)?;
    let cred_li = self
      .credentials_of(tenant_id, principal.principal_id, req.engine_id)
      .await
      .map_err(to_spi_err)?;
    Ok(EngineAuthLookup {
      engine_id: req.engine_id,
      tenant,
      gate,
      principal,
      pg,
      cred_li,
      database_name: Box::from(req.database_name),
    })
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> SpiResult<ConnLease> {
    self.check_abort_deadline(deadline, Some(abort))?;
    let Some(principal_id) = PrincipalId::new(lookup.principal.principal_id) else {
      return Err(SpiError::InvalidRow(Box::from("zero principal id")));
    };
    let Some(tenant_id) = TenantId::new(lookup.tenant.tenant_id) else {
      return Err(SpiError::InvalidRow(Box::from("zero tenant id")));
    };
    self
      .acquire_lease_inner(tenant_id, principal_id, lookup.engine_id)
      .await
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> SpiResult<()> {
    self.release_lease_inner(lease)
  }
}

impl<S: KvStore + Clone> LeaseRenewSpi for TenantPlane<S> {
  fn lease_cnt(&self) -> usize {
    let mut scope_set: HashSet<(TenantId, EngineId)> = HashSet::new();
    for (tid, _, eid, _) in self.active_leases.borrow().values() {
      scope_set.insert((*tid, *eid));
    }
    for (tid, _, eid, _) in self.grace_lease_li.borrow().iter() {
      scope_set.insert((*tid, *eid));
    }
    scope_set.len()
  }

  async fn renew_li(
    &self,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> SpiResult<usize> {
    self.check_abort_deadline(deadline, Some(abort))?;
    let now = self.lease_now_ms();
    let ttl = self.lease_ttl_ms.get();
    let mut active = self.active_leases.borrow_mut();
    let mut expired_li = Vec::new();
    let mut renewed = 0usize;
    for (&lease_id, (_, _, _, expires_ms)) in active.iter_mut() {
      if now >= *expires_ms {
        expired_li.push(lease_id);
      } else {
        *expires_ms = now.saturating_add(ttl);
        renewed += 1;
      }
    }
    for lease_id in expired_li {
      active.remove(&lease_id);
    }
    Ok(renewed)
  }

  async fn flush_grace(
    &self,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> SpiResult<usize> {
    self.check_abort_deadline(deadline, Some(abort))?;
    let now = self.lease_now_ms();
    let mut grace = self.grace_lease_li.borrow_mut();
    let before = grace.len();
    grace.retain(|(_, _, _, release_at_ms)| *release_at_ms > now);
    Ok(before.saturating_sub(grace.len()))
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  fn check_abort_deadline(
    &self,
    deadline: Option<DeadlineMs>,
    abort: Option<&AbortToken>,
  ) -> SpiResult<()> {
    if abort.is_some_and(AbortToken::is_aborted) {
      return Err(SpiError::Cancelled);
    }
    if let Some(dl) = deadline
      && self.lease_now_ms() > dl.get()
    {
      return Err(SpiError::Timeout);
    }
    Ok(())
  }

  async fn acquire_lease_inner(
    &self,
    tenant_id: TenantId,
    principal_id: PrincipalId,
    engine_id: EngineId,
  ) -> SpiResult<ConnLease> {
    if self.gate_is_stale() {
      return Err(SpiError::GateBlocked);
    }
    if self.retired_gate_set.borrow().contains(&tenant_id.get()) {
      return Err(SpiError::GateBlocked);
    }
    if self
      .load_tenant(tenant_id)
      .await
      .map_err(to_spi_err)?
      .is_none()
    {
      if self
        .load_retire_done_token(tenant_id)
        .await
        .map_err(to_spi_err)?
        .is_some()
      {
        return Err(SpiError::GateBlocked);
      }
      return Err(SpiError::NotFound);
    }
    self.ensure_gate_slot(tenant_id).await.map_err(to_spi_err)?;
    let gate = self.check_gate_fresh(tenant_id).map_err(to_spi_err)?;
    if gate.blocks_engine(engine_id) {
      return Err(SpiError::GateBlocked);
    }
    let seq = self.lease_seq.get();
    self.lease_seq.set(seq.saturating_add(1));
    let expires_ms = self.lease_now_ms().saturating_add(self.lease_ttl_ms.get());
    self
      .active_leases
      .borrow_mut()
      .insert(seq, (tenant_id, principal_id, engine_id, expires_ms));
    Ok(ConnLease::new(tenant_id, principal_id, engine_id, seq))
  }

  fn release_lease_inner(&self, lease: ConnLease) -> SpiResult<()> {
    let Some((tenant_id, principal_id, engine_id, _)) =
      self.active_leases.borrow_mut().remove(&lease.lease_id())
    else {
      return Err(SpiError::NotFound);
    };
    let grace = self.grace_ms.get();
    if grace > 0 {
      let release_at = self.lease_now_ms().saturating_add(grace);
      self
        .grace_lease_li
        .borrow_mut()
        .push((tenant_id, principal_id, engine_id, release_at));
    }
    Ok(())
  }

  async fn resource_tenant(&self, resource_id: u64) -> Result<Option<TenantId>> {
    let txn = self.begin_rel(TenantId::ROOT, GlobalRouteRow::TABLE).await?;
    let row = GlobalRouteRow::get(
      &txn,
      &GlobalRouteRowKey {
        route_key: resource_owner_route_key(resource_id),
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(row.and_then(|r| TenantId::new(r.tenant_id)))
  }
}

fn ct_eq(left: &[u8], right: &[u8]) -> bool {
  if left.len() != right.len() {
    return false;
  }
  let mut diff = 0u8;
  for (a, b) in left.iter().zip(right.iter()) {
    diff |= a ^ b;
  }
  diff == 0
}

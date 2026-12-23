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

use crate::{
  error::{Error, Result},
  model::{CredentialRecord, PrincipalRecord, TenantMeta},
  plane::{TenantPlane, resource_owner_route_key, slug_route_key},
};

/// Resolved engine-authentication snapshot produced by [`TenantPlane::resolve_auth`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineAuthLookup {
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
    let Some(tenant_id) = self.resolve_tenant(req).await.map_err(to_spi_err)? else {
      return Ok(None);
    };
    let gate = self.check_gate_fresh(tenant_id).map_err(to_spi_err)?;
    if gate.blocks_engine(req.engine_id) || (gate.require_tls && !req.is_tls) {
      return Ok(None);
    }
    let Some(principal) = self
      .principal_by_name(tenant_id, req.principal_name)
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
    let Some(tenant_id) = self
      .resource_tenant(resource_id.get())
      .await
      .map_err(to_spi_err)?
    else {
      return Ok(false);
    };
    let Some(meta) = self.load_tenant(tenant_id).await.map_err(to_spi_err)? else {
      return Ok(false);
    };
    if tenant_id != session.tenant_id && !(session.is_system && meta.managed_by(session.tenant_id))
    {
      return Ok(false);
    }
    if session.cap_mask.contains(cap) {
      return Ok(true);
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
    let seq = self.lease_seq.get();
    self.lease_seq.set(seq.saturating_add(1));
    self
      .active_leases
      .borrow_mut()
      .insert(seq, (session.tenant_id, session.principal_id, session.engine_id));
    Ok(ConnLease::new(
      session.tenant_id,
      session.principal_id,
      session.engine_id,
      seq,
    ))
  }

  async fn release_lease(&self, lease: ConnLease) -> SpiResult<()> {
    self.active_leases.borrow_mut().remove(&lease.lease_id());
    Ok(())
  }
}

impl<S: KvStore + Clone> EngineAuthSpi for TenantPlane<S> {
  type Lookup = EngineAuthLookup;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    _deadline: Option<DeadlineMs>,
    _abort: &AbortToken,
  ) -> SpiResult<Self::Lookup> {
    let gate_stale = self.gate_is_stale();
    if gate_stale {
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
    let tenant = self
      .load_tenant(tenant_id)
      .await
      .map_err(to_spi_err)?
      .ok_or(SpiError::NotFound)?;
    self.ensure_gate_slot(tenant_id).await.map_err(to_spi_err)?;
    let gate = self.check_gate_fresh(tenant_id).map_err(to_spi_err)?;
    if gate.blocks_engine(req.engine_id) || (gate.require_tls && !req.is_tls) {
      return Err(SpiError::GateBlocked);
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
    _deadline: Option<DeadlineMs>,
    _abort: &AbortToken,
  ) -> SpiResult<ConnLease> {
    if self.gate_is_stale() {
      return Err(SpiError::GateBlocked);
    }
    let Some(principal_id) = PrincipalId::new(lookup.principal.principal_id) else {
      return Err(SpiError::InvalidRow(Box::from("zero principal id")));
    };
    let Some(tenant_id) = TenantId::new(lookup.tenant.tenant_id) else {
      return Err(SpiError::InvalidRow(Box::from("zero tenant id")));
    };
    let seq = self.lease_seq.get();
    self.lease_seq.set(seq.saturating_add(1));
    self
      .active_leases
      .borrow_mut()
      .insert(seq, (tenant_id, principal_id, EngineId::PG));
    Ok(ConnLease::new(tenant_id, principal_id, EngineId::PG, seq))
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> SpiResult<()> {
    self.active_leases.borrow_mut().remove(&lease.lease_id());
    Ok(())
  }
}

impl<S: KvStore + Clone> LeaseRenewSpi for TenantPlane<S> {
  fn lease_cnt(&self) -> usize {
    self.active_leases.borrow().len()
  }

  async fn renew_li(
    &self,
    _deadline: Option<DeadlineMs>,
    _abort: &AbortToken,
  ) -> SpiResult<usize> {
    Ok(self.active_leases.borrow().len())
  }

  async fn flush_grace(
    &self,
    _deadline: Option<DeadlineMs>,
    _abort: &AbortToken,
  ) -> SpiResult<usize> {
    Ok(0)
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  async fn resolve_tenant(&self, req: &AuthReq<'_>) -> Result<Option<TenantId>> {
    if let Some(tenant_id) = req.tenant_hint {
      return Ok(Some(tenant_id));
    }
    let Some(slug) = req.route_slug else {
      return Ok(None);
    };
    let txn = self.begin_rel(TenantId::ROOT, GlobalRouteRow::TABLE).await?;
    let row = GlobalRouteRow::get(
      &txn,
      &GlobalRouteRowKey {
        route_key: slug_route_key(slug),
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(row.and_then(|r| TenantId::new(r.tenant_id)))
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

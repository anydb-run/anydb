//! Per-core tenant authentication, `EngineAuthSpi`, `LeaseRenewSpi`, and authorization.

use core::{future::Future, time::Duration};

use anydb_rel_sys::{GlobalRouteRow, GlobalRouteRowKey, PrincipalPgRow, PrincipalPgRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{
  AuthSession, AuthorizeSyncReq, CapMask, ConnLease, EngineAuthSpi, EngineLoginReq, LeaseRenewSpi,
  TenantErr, TenantGate, TenantResult,
};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, PrincipalId, ResourceId, TenantId};
use hio_sync::AbortToken;

use crate::{
  error::{Error, Result},
  model::{CredentialRecord, PrincipalRecord, TenantMeta, is_grant_active},
  plane::{TenantPlane, now_ms, resource_owner_route_key, retired_gate},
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

impl<S: KvStore + Clone> EngineAuthSpi for TenantPlane<S> {
  type Lookup = EngineAuthLookup;

  fn check_gate(&self, tenant_id: TenantId) -> TenantGate {
    if self.gate_is_stale() {
      return TenantGate {
        suspended: true,
        require_tls: false,
        quota_exceeded: true,
        engine_mask: EngineMask::EMPTY,
        timeout_ceiling: Some(0),
        epoch: Epoch::new(0),
        has_local_rule_mask: EngineMask::EMPTY,
        has_subtree_sys_rule: false,
      };
    }
    self.cached_gate(tenant_id)
  }

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<Self::Lookup> {
    self.check_abort_deadline(deadline, Some(abort))?;
    if self.gate_is_stale() {
      return Err(TenantErr::GateBlocked);
    }
    let resolved = req.resolve();
    let tenant_id = match resolved.tenant_name {
      Some(name) => self
        .resolve_tenant_name(name)
        .await?
        .ok_or(TenantErr::NotFound)?,
      None => TenantId::ROOT,
    };
    let Some((tenant, gate)) = self
      .check_active_tenant_gate(tenant_id, req.engine_id, true)
      .await?
    else {
      return Err(TenantErr::NotFound);
    };
    if gate.require_tls && !req.is_tls {
      return Err(TenantErr::PermissionDenied);
    }
    let principal = self
      .principal_by_name(tenant_id, resolved.principal_name)
      .await?
      .ok_or(TenantErr::NotFound)?;
    if !principal.enabled {
      return Err(TenantErr::PermissionDenied);
    }
    let ptxn = self.begin_rel(tenant_id, PrincipalPgRow::TABLE).await?;
    let pg = PrincipalPgRow::get(
      &ptxn,
      &PrincipalPgRowKey {
        tenant_id: tenant_id.get(),
        principal_id: principal.principal_id,
      },
    )
    .await
    .map_err(Error::from)?;
    ptxn.rollback().await.map_err(Error::from)?;
    let cred_li = self
      .credentials_of(tenant_id, principal.principal_id, req.engine_id)
      .await?;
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

  async fn authorize(
    &self,
    session: &AuthSession,
    resource_id: ResourceId,
    cap: CapMask,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<bool> {
    self
      .authorize_with_sync(
        AuthorizeSyncReq {
          session,
          resource_id,
          cap,
          deadline,
          abort,
        },
        || false,
      )
      .await
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<ConnLease> {
    self.check_abort_deadline(deadline, Some(abort))?;
    let Some(principal_id) = PrincipalId::new(lookup.principal.principal_id) else {
      return Err(TenantErr::InvalidRow(Box::from("zero principal id")));
    };
    let Some(tenant_id) = TenantId::new(lookup.tenant.tenant_id) else {
      return Err(TenantErr::InvalidRow(Box::from("zero tenant id")));
    };
    self
      .acquire_lease_inner(tenant_id, principal_id, lookup.engine_id)
      .await
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> TenantResult<()> {
    self.release_lease_inner(lease)
  }
}

impl<S: KvStore + Clone> LeaseRenewSpi for TenantPlane<S> {
  fn lease_cnt(&self) -> usize {
    self.leases.borrow().scope_cnt()
  }

  fn pending_grace_cnt(&self) -> usize {
    TenantPlane::pending_grace_cnt(self)
  }

  fn next_grace_delay(&self) -> Option<Duration> {
    TenantPlane::next_grace_delay(self)
  }

  fn has_grace_notify(&self) -> bool {
    true
  }

  fn wait_grace_enqueued(&self) -> impl Future<Output = ()> {
    TenantPlane::wait_grace_enqueued(self)
  }

  fn lease_now_ms(&self) -> Option<u64> {
    Some(TenantPlane::lease_now_ms(self))
  }

  async fn renew_li(
    &self,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<usize> {
    self.check_lease_abort_deadline(deadline, Some(abort))?;
    let now = self.lease_now_ms();
    let ttl = self.lease_ttl_ms.get();
    Ok(self.leases.borrow_mut().renew_li(now, ttl))
  }

  async fn flush_grace(
    &self,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<usize> {
    self.check_lease_abort_deadline(deadline, Some(abort))?;
    let now = self.lease_now_ms();
    Ok(self.leases.borrow_mut().flush_grace(now))
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Returns the number of disconnected lease slices awaiting disconnect-grace release.
  #[must_use]
  pub fn pending_grace_cnt(&self) -> usize {
    self.grace_slice_cnt()
  }

  /// Returns the remaining duration until the earliest pending disconnect-grace slice expires.
  #[must_use]
  pub fn next_grace_delay(&self) -> Option<Duration> {
    let next_ms = self.leases.borrow_mut().next_grace_deadline_ms()?;
    let rem_ms = next_ms.saturating_sub(self.lease_now_ms()).max(1);
    Some(Duration::from_millis(rem_ms))
  }

  /// Waits until a disconnected lease slice enters the disconnect-grace queue.
  pub async fn wait_grace_enqueued(&self) {
    let notify = self.leases.borrow().grace_notify();
    notify.notified().await;
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  fn check_lease_abort_deadline(
    &self,
    deadline: Option<DeadlineMs>,
    abort: Option<&AbortToken>,
  ) -> TenantResult<()> {
    if abort.is_some_and(AbortToken::is_aborted) {
      return Err(TenantErr::Cancelled);
    }
    if let Some(dl) = deadline
      && self.lease_now_ms() > dl.get()
    {
      return Err(TenantErr::Timeout);
    }
    Ok(())
  }

  fn check_abort_deadline(
    &self,
    deadline: Option<DeadlineMs>,
    abort: Option<&AbortToken>,
  ) -> TenantResult<()> {
    if abort.is_some_and(AbortToken::is_aborted) {
      return Err(TenantErr::Cancelled);
    }
    if let Some(dl) = deadline
      && self.external_deadline_now_ms() > dl.get()
    {
      return Err(TenantErr::Timeout);
    }
    Ok(())
  }

  /// Validates CDC freshness, retirement tombstone, tenant existence, and effective gate in one path.
  async fn check_active_tenant_gate(
    &self,
    tenant_id: TenantId,
    engine_id: EngineId,
    retired_is_err: bool,
  ) -> TenantResult<Option<(TenantMeta, TenantGate)>> {
    self
      .check_active_tenant_gate_with_sync(tenant_id, engine_id, retired_is_err, &|| false)
      .await
  }

  /// Runs [`Self::check_active_tenant_gate`], treating `can_refresh` as a local freshness
  /// certification for this call without advancing the global CDC watermark.
  async fn check_active_tenant_gate_with_sync<F: Fn() -> bool>(
    &self,
    tenant_id: TenantId,
    engine_id: EngineId,
    retired_is_err: bool,
    can_refresh: &F,
  ) -> TenantResult<Option<(TenantMeta, TenantGate)>> {
    if !can_refresh() && self.gate_is_stale() {
      return if retired_is_err {
        Err(TenantErr::GateBlocked)
      } else {
        Ok(None)
      };
    }
    if self.is_retired_gate(tenant_id) {
      return if retired_is_err {
        Err(TenantErr::GateBlocked)
      } else {
        Ok(None)
      };
    }
    let Some(meta) = self.load_tenant_uncached(tenant_id).await? else {
      if self.load_retire_done_token(tenant_id).await?.is_some() {
        self.mark_retired_gate(tenant_id);
        return if retired_is_err {
          Err(TenantErr::GateBlocked)
        } else {
          Ok(None)
        };
      }
      return Ok(None);
    };
    let slot = self.install_gate_chain(&meta).await?;
    let gate = if !can_refresh() && self.gate_is_stale() {
      return if retired_is_err {
        Err(TenantErr::GateBlocked)
      } else {
        Ok(None)
      };
    } else {
      slot.effective().unwrap_or_else(retired_gate)
    };
    if gate.blocks_engine(engine_id) {
      return if retired_is_err {
        Err(TenantErr::GateBlocked)
      } else {
        Ok(None)
      };
    }
    Ok(Some((meta, gate)))
  }

  /// Authorizes one capability check, allowing a caller-certified gate read when `can_refresh` is true.
  pub async fn authorize_with_sync<F>(
    &self,
    req: AuthorizeSyncReq<'_>,
    can_refresh: F,
  ) -> TenantResult<bool>
  where
    F: Fn() -> bool,
  {
    let AuthorizeSyncReq {
      session,
      resource_id,
      cap,
      deadline,
      abort,
    } = req;
    self.check_abort_deadline(deadline, Some(abort))?;
    let Some(_) = self
      .check_active_tenant_gate_with_sync(session.tenant_id, session.engine_id, false, &can_refresh)
      .await?
    else {
      return Ok(false);
    };
    let Some(tenant_id) = self.resource_tenant(resource_id.get()).await? else {
      return Ok(false);
    };
    let Some((meta, _)) = self
      .check_active_tenant_gate_with_sync(tenant_id, session.engine_id, false, &can_refresh)
      .await?
    else {
      return Ok(false);
    };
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
      .get_grant(
        tenant_id,
        Some(resource_id.get()),
        session.principal_id.get(),
      )
      .await?
    else {
      return Ok(false);
    };
    if !is_grant_active(grant.expires_ms, now_ms()) {
      return Ok(false);
    }
    Ok(CapMask::from_raw(grant.cap_mask).contains(cap))
  }

  async fn acquire_lease_inner(
    &self,
    tenant_id: TenantId,
    principal_id: PrincipalId,
    engine_id: EngineId,
  ) -> TenantResult<ConnLease> {
    let Some(_) = self
      .check_active_tenant_gate(tenant_id, engine_id, true)
      .await?
    else {
      return Err(TenantErr::NotFound);
    };
    let seq = self.lease_seq.get();
    self.lease_seq.set(seq.saturating_add(1));
    let expires_ms = self.lease_now_ms().saturating_add(self.lease_ttl_ms.get());
    self
      .leases
      .borrow_mut()
      .acquire(seq, tenant_id, principal_id, engine_id, expires_ms);
    Ok(ConnLease::new(tenant_id, principal_id, engine_id, seq))
  }

  fn release_lease_inner(&self, lease: ConnLease) -> TenantResult<()> {
    let grace = self.grace_ms.get();
    let release_at = (grace > 0).then(|| self.lease_now_ms().saturating_add(grace));
    if !self
      .leases
      .borrow_mut()
      .release(lease.lease_id(), release_at)
    {
      return Err(TenantErr::NotFound);
    }
    Ok(())
  }

  async fn resource_tenant(&self, resource_id: u64) -> Result<Option<TenantId>> {
    let txn = self
      .begin_rel(TenantId::ROOT, GlobalRouteRow::TABLE)
      .await?;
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

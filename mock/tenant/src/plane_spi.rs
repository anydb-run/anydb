//! SPI trait implementations for [`MockTenantPlane`].

use anydb_spi_tenant::{
  AuthReq, AuthSession, CapMask, ConnLease, EngineAuthSpi, EngineLoginReq, Error, LeasePlaneHost,
  LeaseRenewSpi, Result, SessionIdentity, TenantAuthSpi, TenantDestroySpi, TenantGate, TriggerCtx,
  UsageSinkSpi,
};
use anydb_spi_type::{DeadlineMs, ResourceId, TenantId};
use hio_sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use crate::plane::{DestroyState, MockEngineLookup, MockTenantPlane, ROOT_TENANT_NAME};

impl TenantAuthSpi for MockTenantPlane {
  fn check_gate(&self, tenant_id: TenantId) -> TenantGate {
    self.state.borrow().effective_gate(tenant_id)
  }

  async fn authenticate(&self, req: &AuthReq<'_>) -> Result<Option<AuthSession>> {
    let mut state = self.state.borrow_mut();
    if state.fail_auth_cnt > 0 {
      state.fail_auth_cnt -= 1;
      return Err(Error::Backend("injected auth failure".into()));
    }
    let tenant_id = if let Some(tid) = req.tenant_hint {
      tid
    } else {
      let login = EngineLoginReq {
        engine_id: req.engine_id,
        principal_name: req.principal_name,
        database_name: "",
        tenant_hint: None,
        sni_host: req.sni_host,
        is_tls: req.is_tls,
        default_tenant: Some(ROOT_TENANT_NAME),
      };
      let resolved = login.resolve();
      let Some(name) = resolved.tenant_name else {
        return Ok(None);
      };
      let Some(&tid) = state.tenant_name_map.get(name) else {
        return Ok(None);
      };
      tid
    };

    let Some(tenant) = state.tenant_map.get(&tenant_id) else {
      return Ok(None);
    };
    if matches!(tenant.destroy_state, DestroyState::Destroyed { .. }) {
      return Err(Error::GateBlocked);
    }
    let gate = state.effective_gate(tenant_id);
    if gate.blocks_engine(req.engine_id) {
      return Err(Error::GateBlocked);
    }
    if gate.require_tls && !req.is_tls {
      return Err(Error::PermissionDenied);
    }

    let Some(&principal_id) = state
      .principal_name_map
      .get(&(tenant_id, req.principal_name.into()))
    else {
      return Ok(None);
    };
    let Some(cred) = state.credential_map.get(&(tenant_id, principal_id)) else {
      return Ok(None);
    };
    if cred.kind != req.credential_kind || cred.bytes.as_slice() != req.credential {
      return Ok(None);
    }
    let Some(principal) = state.principal_map.get(&(tenant_id, principal_id)) else {
      return Ok(None);
    };
    Ok(Some(AuthSession {
      tenant_id,
      principal_id,
      engine_id: req.engine_id,
      cap_mask: principal.cap_mask,
      trigger_ctx: TriggerCtx::new(0),
      is_system: principal.is_system,
    }))
  }

  async fn authorize(
    &self,
    session: &AuthSession,
    resource_id: ResourceId,
    cap: CapMask,
  ) -> Result<bool> {
    let state = self.state.borrow();
    let gate = state.effective_gate(session.tenant_id);
    if gate.blocks_engine(session.engine_id) {
      return Ok(false);
    }
    if session.is_system {
      return Ok(true);
    }
    if !session.cap_mask.contains(cap) {
      return Ok(false);
    }
    let Some(&grant) = state
      .grant_map
      .get(&(session.tenant_id, session.principal_id, resource_id))
    else {
      return Ok(false);
    };
    Ok(grant.contains(cap))
  }

  async fn acquire_lease(&self, session: &AuthSession) -> Result<ConnLease> {
    self.state.borrow_mut().acquire_lease_inner(
      session.tenant_id,
      session.principal_id,
      session.engine_id,
    )
  }

  async fn release_lease(&self, lease: ConnLease) -> Result<()> {
    self.state.borrow_mut().release_lease_inner(lease)
  }
}

impl EngineAuthSpi for MockTenantPlane {
  type Lookup = MockEngineLookup;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> Result<Self::Lookup> {
    let mut state = self.state.borrow_mut();
    state.check_abort_deadline(deadline, Some(abort))?;
    if state.fail_auth_cnt > 0 {
      state.fail_auth_cnt -= 1;
      return Err(Error::Backend("injected auth failure".into()));
    }
    let resolved = req.resolve();
    let tenant_name = resolved.tenant_name.ok_or(Error::NotFound)?;
    let tenant_id = *state.tenant_name_map.get(tenant_name).ok_or(Error::NotFound)?;
    let tenant = state.tenant_map.get(&tenant_id).ok_or(Error::NotFound)?;
    if matches!(tenant.destroy_state, DestroyState::Destroyed { .. }) {
      return Err(Error::GateBlocked);
    }
    let resolved_tenant_name = tenant.name.clone();
    let gate = state.effective_gate(tenant_id);
    if gate.blocks_engine(req.engine_id) {
      return Err(Error::GateBlocked);
    }
    if gate.require_tls && !req.is_tls {
      return Err(Error::PermissionDenied);
    }
    let db = state
      .db_map
      .get(&(tenant_id, req.engine_id, req.database_name.into()))
      .ok_or(Error::NotFound)?;
    let db_id = db.db_id;
    let db_name = db.name.clone();
    let principal_id = *state
      .principal_name_map
      .get(&(tenant_id, resolved.principal_name.into()))
      .ok_or(Error::NotFound)?;
    let principal = state
      .principal_map
      .get(&(tenant_id, principal_id))
      .ok_or(Error::NotFound)?;
    let credential = state
      .credential_map
      .get(&(tenant_id, principal_id))
      .cloned();
    let identity = SessionIdentity {
      engine_id: req.engine_id,
      tenant_id,
      tenant_name: resolved_tenant_name,
      db_id,
      db_name,
      principal_id: principal.principal_id,
      principal_name: principal.name.clone(),
      is_superuser: principal.is_superuser,
      is_system: principal.is_system,
      can_replicate: principal.can_replicate,
      require_tls: gate.require_tls,
      timeout_ceiling_ms: gate.timeout_ceiling,
    };
    Ok(MockEngineLookup {
      identity,
      gate,
      credential,
      is_tls: req.is_tls,
    })
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> Result<ConnLease> {
    let mut state = self.state.borrow_mut();
    state.check_abort_deadline(deadline, Some(abort))?;
    state.acquire_lease_inner(
      lookup.identity.tenant_id,
      lookup.identity.principal_id,
      lookup.identity.engine_id,
    )
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> Result<()> {
    self.state.borrow_mut().release_lease_inner(lease)
  }
}

impl LeaseRenewSpi for MockTenantPlane {
  fn lease_cnt(&self) -> usize {
    self.state.borrow().scope_cnt()
  }

  async fn renew_li(&self, deadline: Option<DeadlineMs>, abort: &AbortToken) -> Result<usize> {
    let mut state = self.state.borrow_mut();
    state.check_abort_deadline(deadline, Some(abort))?;
    let now = state.clock_ms;
    let ttl = state.lease_ttl_ms;
    let mut expired_li = Vec::new();
    let mut renewed = 0usize;
    for (id, rec) in &mut state.active_lease_map {
      if now >= rec.expires_ms {
        expired_li.push(*id);
      } else {
        rec.expires_ms = now.saturating_add(ttl);
        renewed += 1;
      }
    }
    for id in expired_li {
      state.active_lease_map.remove(&id);
    }
    Ok(renewed)
  }

  async fn flush_grace(&self, deadline: Option<DeadlineMs>, abort: &AbortToken) -> Result<usize> {
    let mut state = self.state.borrow_mut();
    state.check_abort_deadline(deadline, Some(abort))?;
    let now = state.clock_ms;
    let before = state.grace_slice_li.len();
    state
      .grace_slice_li
      .retain(|slice| slice.release_at_ms > now);
    Ok(before.saturating_sub(state.grace_slice_li.len()))
  }
}

impl LeasePlaneHost for MockTenantPlane {
  type Plane = Self;

  fn lease_plane(&self) -> &Self::Plane {
    self
  }
}

impl TenantDestroySpi for MockTenantPlane {
  async fn prepare_tenant_destroy(
    &self,
    tenant_id: TenantId,
    deadline: Option<DeadlineMs>,
  ) -> Result<u64> {
    let mut state = self.state.borrow_mut();
    state.check_abort_deadline(deadline, None)?;
    if state.fail_destroy_cnt > 0 {
      state.fail_destroy_cnt -= 1;
      return Err(Error::Backend("injected destroy failure".into()));
    }
    let Some(root_rec) = state.tenant_map.get(&tenant_id) else {
      return Err(Error::NotFound);
    };
    if matches!(root_rec.destroy_state, DestroyState::Destroyed { .. }) {
      return Err(Error::Conflict);
    }
    let token = state.next_reclaim_token;
    state.next_reclaim_token = state.next_reclaim_token.saturating_add(1);
    let target_li = state.subtree_id_li(tenant_id);
    for id in target_li {
      if let Some(rec) = state.tenant_map.get_mut(&id)
        && !matches!(rec.destroy_state, DestroyState::Destroyed { .. })
      {
        rec.generation = rec.generation.saturating_add(1);
        rec.local_gate.suspended = true;
        rec.destroy_state = DestroyState::Prepared {
          token,
          generation: rec.generation,
        };
      }
    }
    Ok(token)
  }

  async fn finish_tenant_destroy(
    &self,
    tenant_id: TenantId,
    reclaim_token: u64,
    deadline: Option<DeadlineMs>,
  ) -> Result<()> {
    let mut state = self.state.borrow_mut();
    state.check_abort_deadline(deadline, None)?;
    if state.fail_destroy_cnt > 0 {
      state.fail_destroy_cnt -= 1;
      return Err(Error::Backend("injected destroy failure".into()));
    }
    if reclaim_token == 0 {
      return Err(Error::InvalidArgument("reclaim token must be non-zero"));
    }
    let expected_gen = {
      let Some(root_rec) = state.tenant_map.get(&tenant_id) else {
        return Err(Error::NotFound);
      };
      match root_rec.destroy_state {
        DestroyState::Active => return Err(Error::Conflict),
        DestroyState::Prepared { token, generation } => {
          if token != reclaim_token {
            return Err(Error::Conflict);
          }
          generation
        }
        DestroyState::Destroyed { token, .. } => {
          return if token == reclaim_token {
            Ok(())
          } else {
            Err(Error::Conflict)
          };
        }
      }
    };

    let target_li = state.subtree_id_li(tenant_id);
    let mut target_set = HashSet::new();
    for id in target_li {
      if let Some(rec) = state.tenant_map.get_mut(&id)
        && !matches!(rec.destroy_state, DestroyState::Destroyed { .. })
      {
        rec.local_gate.suspended = true;
        rec.destroy_state = DestroyState::Destroyed {
          token: reclaim_token,
          generation: expected_gen,
        };
        target_set.insert(id);
      }
    }
    state.purge_tenant_data(&target_set);
    Ok(())
  }
}

impl UsageSinkSpi for MockTenantPlane {
  async fn flush(&self) -> Result<()> {
    let mut state = self.state.borrow_mut();
    if state.fail_flush_cnt > 0 {
      state.fail_flush_cnt -= 1;
      return Err(Error::Backend("injected usage flush failure".into()));
    }
    state.flush_cnt = state.flush_cnt.saturating_add(1);
    state.pending_delta_cnt = 0;
    Ok(())
  }
}

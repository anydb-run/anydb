//! Auth, lease-renewal, and destroy SPI implementations for [`MockTenantPlane`].

use anydb_spi_tenant::{
  AuthSession, CapMask, ConnLease, EngineAuthSpi, EngineLoginReq, LeasePlaneHost, LeaseRenewSpi,
  TenantDestroySpi, TenantErr, TenantGate, TenantResult, parse_tenant_route,
};
use anydb_spi_type::{DeadlineMs, TenantId};
use hio_sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use crate::plane::{DestroyState, MockEngineLookup, MockTenantPlane, PlaneState};

pub(crate) fn resolve_name_in_state(state: &PlaneState, raw: &str) -> Option<TenantId> {
  if let Some(id) = parse_tenant_route(raw) {
    return Some(id);
  }
  if raw.eq_ignore_ascii_case("root") {
    return Some(TenantId::ROOT);
  }
  state
    .route_slug_map
    .get(raw)
    .copied()
    .or_else(|| state.tenant_name_map.get(raw).copied())
}

impl EngineAuthSpi for MockTenantPlane {
  type Lookup = MockEngineLookup;

  fn check_gate(&self, tenant_id: TenantId) -> TenantGate {
    self.state.borrow().effective_gate(tenant_id)
  }

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<Self::Lookup> {
    let mut state = self.state.borrow_mut();
    state.check_abort_deadline(deadline, Some(abort))?;
    if state.fail_auth_cnt > 0 {
      state.fail_auth_cnt -= 1;
      return Err(TenantErr::Backend("injected auth failure".into()));
    }
    let resolved = req.resolve();
    let tenant_id = match resolved.tenant_name {
      Some(tenant_name) => resolve_name_in_state(&state, tenant_name).ok_or(TenantErr::NotFound)?,
      None => TenantId::ROOT,
    };
    let tenant = state
      .tenant_map
      .get(&tenant_id)
      .ok_or(TenantErr::NotFound)?;
    if matches!(tenant.destroy_state, DestroyState::Destroyed { .. }) {
      return Err(TenantErr::GateBlocked);
    }
    let resolved_tenant_name = tenant.name.clone();
    let gate = state.effective_gate(tenant_id);
    if gate.blocks_engine(req.engine_id) {
      return Err(TenantErr::GateBlocked);
    }
    if gate.require_tls && !req.is_tls {
      return Err(TenantErr::PermissionDenied);
    }
    let principal_id = *state
      .principal_name_map
      .get(&(tenant_id, resolved.principal_name.into()))
      .ok_or(TenantErr::NotFound)?;
    let principal = state
      .principal_map
      .get(&(tenant_id, principal_id))
      .ok_or(TenantErr::NotFound)?;
    if !principal.enabled {
      return Err(TenantErr::PermissionDenied);
    }
    let (db_id, db_name) =
      match state
        .db_map
        .get(&(tenant_id, req.engine_id, req.database_name.into()))
      {
        Some(db) => (db.db_id, db.name.clone()),
        None => (
          anydb_spi_type::DatabaseId::new(0),
          Box::from(req.database_name),
        ),
      };
    let credential = state
      .credential_map
      .get(&(tenant_id, principal_id))
      .cloned();
    let identity = anydb_spi_tenant::SessionIdentity {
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
      timeout_ceiling_ms: gate.timeout_ceiling.unwrap_or(u64::MAX),
    };
    Ok(MockEngineLookup {
      identity,
      gate,
      credential,
      is_tls: req.is_tls,
    })
  }

  async fn authorize(
    &self,
    session: &AuthSession,
    resource_id: anydb_spi_type::ResourceId,
    cap: CapMask,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<bool> {
    let state = self.state.borrow();
    state.check_abort_deadline(deadline, Some(abort))?;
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

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<ConnLease> {
    let mut state = self.state.borrow_mut();
    state.check_abort_deadline(deadline, Some(abort))?;
    state.acquire_lease_inner(
      lookup.identity.tenant_id,
      lookup.identity.principal_id,
      lookup.identity.engine_id,
    )
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> TenantResult<()> {
    self.state.borrow_mut().release_lease_inner(lease)
  }
}

impl LeaseRenewSpi for MockTenantPlane {
  fn lease_cnt(&self) -> usize {
    self.state.borrow().scope_cnt()
  }

  async fn renew_li(
    &self,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<usize> {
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

  async fn flush_grace(
    &self,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> TenantResult<usize> {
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
  ) -> TenantResult<u64> {
    let mut state = self.state.borrow_mut();
    state.check_abort_deadline(deadline, None)?;
    if state.fail_destroy_cnt > 0 {
      state.fail_destroy_cnt -= 1;
      return Err(TenantErr::Backend("injected destroy failure".into()));
    }
    let Some(root_rec) = state.tenant_map.get(&tenant_id) else {
      return Err(TenantErr::NotFound);
    };
    if matches!(root_rec.destroy_state, DestroyState::Destroyed { .. }) {
      return Err(TenantErr::Conflict);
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
  ) -> TenantResult<()> {
    let mut state = self.state.borrow_mut();
    state.check_abort_deadline(deadline, None)?;
    if state.fail_destroy_cnt > 0 {
      state.fail_destroy_cnt -= 1;
      return Err(TenantErr::Backend("injected destroy failure".into()));
    }
    if reclaim_token == 0 {
      return Err(TenantErr::InvalidArgument("reclaim token must be non-zero"));
    }
    let expected_gen = {
      let Some(root_rec) = state.tenant_map.get(&tenant_id) else {
        return Err(TenantErr::NotFound);
      };
      match root_rec.destroy_state {
        DestroyState::Active => return Err(TenantErr::Conflict),
        DestroyState::Prepared { token, generation } => {
          if token != reclaim_token {
            return Err(TenantErr::Conflict);
          }
          generation
        }
        DestroyState::Destroyed { token, .. } => {
          return if token == reclaim_token {
            Ok(())
          } else {
            Err(TenantErr::Conflict)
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

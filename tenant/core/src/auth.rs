//! Per-core tenant authentication and resource authorization.

use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::{PrincipalId, ResourceId, TenantId};
use anydb_spi_tenant::{
  AuthReq, AuthSession, CapMask, ConnLease, Error as SpiError, Result as SpiResult, TenantAuthSpi,
  TenantGate, TriggerCtx,
};

use crate::{
  error::{Error, Result},
  key::{resource_global_prefix, route_slug_key},
  plane::TenantPlane,
};

fn to_spi_err(err: Error) -> SpiError {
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
    self.cached_gate(tenant_id)
  }

  async fn authenticate(&self, req: &AuthReq<'_>) -> SpiResult<Option<AuthSession>> {
    let Some(tenant_id) = self.resolve_tenant(req).await.map_err(to_spi_err)? else {
      return Ok(None);
    };
    let gate = self.cached_gate(tenant_id);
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
    Ok(ConnLease::new(
      session.tenant_id,
      session.principal_id,
      session.engine_id,
      seq,
    ))
  }

  async fn release_lease(&self, _lease: ConnLease) -> SpiResult<()> {
    Ok(())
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
    let Some(raw) = self.store.get(&route_slug_key(slug), None, None).await? else {
      return Ok(None);
    };
    Ok(parse_u64_be(&raw).and_then(TenantId::new))
  }

  async fn resource_tenant(&self, resource_id: u64) -> Result<Option<TenantId>> {
    let start = resource_global_prefix(resource_id);
    let end = anydb_sys_table::prefix_upper(&start)
      .ok_or(Error::InvalidRow("unbounded resource prefix"))?;
    let pair_li = self
      .store
      .scan(
        &KeyRange {
          start,
          end,
          reverse: false,
          limit: 1,
        },
        None,
        None,
      )
      .await?;
    let Some(pair) = pair_li.into_iter().next() else {
      return Ok(None);
    };
    Ok(parse_u64_be(&pair.val).and_then(TenantId::new))
  }
}

fn parse_u64_be(raw: &[u8]) -> Option<u64> {
  let bytes: [u8; 8] = raw.try_into().ok()?;
  Some(u64::from_be_bytes(bytes))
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

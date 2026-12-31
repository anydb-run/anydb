//! Mock `adb1` API token issuance, listing, revocation, and verification.

use anydb_spi_tenant::{
  ApiTokenInfo, ApiTokenIssueReq, ApiTokenIssued, ApiTokenListReq, ApiTokenPrincipal,
  ApiTokenRevokeReq, ApiTokenVerifyReq, CAP_CLUSTER_ADMIN, CapMask, TenantErr, TenantResult,
};
use anydb_spi_type::{EngineMask, PrincipalId, ResourceId, TenantId};

use crate::plane::{MockApiToken, MockTenantPlane, PlaneState};

pub(crate) async fn issue_api_token(
  plane: &MockTenantPlane,
  req: ApiTokenIssueReq<'_>,
) -> TenantResult<ApiTokenIssued> {
  if req.label.len() > 128 || req.label.chars().any(char::is_control) {
    return Err(TenantErr::InvalidArgument("invalid api token label"));
  }
  if req.engine_mask.is_empty() {
    return Err(TenantErr::InvalidArgument(
      "api token engine scope cannot be empty",
    ));
  }
  let mut state = plane.state.borrow_mut();
  if !state.tenant_map.contains_key(&req.tenant_id) {
    return Err(TenantErr::NotFound);
  }
  if state.effective_gate(req.tenant_id).suspended {
    return Err(TenantErr::GateBlocked);
  }
  let now = state.clock_ms;
  if let Some(expires_ms) = req.expires_ms
    && expires_ms <= now
  {
    return Err(TenantErr::InvalidArgument(
      "api token expiration must be in the future",
    ));
  }
  let caller_cap = mock_caller_cap(
    &state,
    req.tenant_id,
    req.caller_principal_id,
    req.caller_scope,
  )?;
  let caller_is_tenant_admin = caller_cap.contains(CapMask::TENANT_ADMIN);
  let caller_is_cluster_admin =
    req.tenant_id.is_root() && caller_cap.contains(CapMask::CLUSTER_ADMIN);
  if req.cap_mask.contains(CapMask::CLUSTER_ADMIN) && !caller_is_cluster_admin {
    return Err(TenantErr::PermissionDenied);
  }
  if req.caller_scope.is_some() && !caller_cap.contains(req.cap_mask) {
    return Err(TenantErr::PermissionDenied);
  }
  if let Some(caller_engine_mask) = req.caller_engine_mask
    && caller_engine_mask.intersect(req.engine_mask) != req.engine_mask
  {
    return Err(TenantErr::PermissionDenied);
  }
  if let Some(caller_resource_id) = req.caller_resource_id
    && req.resource_id != Some(caller_resource_id)
  {
    return Err(TenantErr::PermissionDenied);
  }
  let target_principal_id = req.principal_id.unwrap_or(req.caller_principal_id);
  if !caller_is_tenant_admin
    && (target_principal_id != req.caller_principal_id || !caller_cap.contains(req.cap_mask))
  {
    return Err(TenantErr::PermissionDenied);
  }
  let Some(target) = state
    .principal_map
    .get(&(req.tenant_id, target_principal_id))
  else {
    return Err(TenantErr::NotFound);
  };
  if !target.enabled {
    return Err(TenantErr::PermissionDenied);
  }
  let entry = state.alloc_map.entry(3).or_insert(1);
  let credential_id = (*entry).max(1);
  *entry = credential_id
    .checked_add(1)
    .ok_or(TenantErr::InvalidArgument("allocator id overflow"))?;
  let key_id = credential_id.to_string();
  let secret = format!("mock{credential_id:016x}");
  let record = MockApiToken {
    credential_id,
    tenant_id: req.tenant_id,
    principal_id: target_principal_id,
    label: req.label.to_owned(),
    engine_mask: req.engine_mask.raw(),
    cap_mask: req.cap_mask.raw(),
    resource_id: req.resource_id.map(ResourceId::get),
    secret: secret.clone(),
    created_ms: now,
    expires_ms: req.expires_ms,
    last_used_ms: None,
    disabled: false,
  };
  state.api_token_map.insert(credential_id, record);
  Ok(ApiTokenIssued {
    credential_id,
    tenant_id: req.tenant_id,
    principal_id: target_principal_id,
    label: req.label.to_owned(),
    engine_mask: req.engine_mask,
    cap_mask: req.cap_mask,
    resource_id: req.resource_id,
    created_ms: now,
    expires_ms: req.expires_ms,
    token: format!("adb1.{}.{key_id}.{secret}", req.tenant_id.get()),
  })
}

pub(crate) async fn list_api_tokens(
  plane: &MockTenantPlane,
  req: ApiTokenListReq,
) -> TenantResult<Vec<ApiTokenInfo>> {
  let state = plane.state.borrow();
  let caller_cap = mock_caller_cap(
    &state,
    req.tenant_id,
    req.caller_principal_id,
    req.caller_scope,
  )?;
  let admin = caller_cap.contains(CapMask::TENANT_ADMIN);
  if !admin
    && req
      .principal_id
      .is_some_and(|pid| pid != req.caller_principal_id)
  {
    return Err(TenantErr::PermissionDenied);
  }
  let filter = if admin {
    req.principal_id
  } else {
    Some(req.caller_principal_id)
  };
  let mut out = Vec::new();
  for record in state.api_token_map.values() {
    if record.tenant_id != req.tenant_id || filter.is_some_and(|pid| record.principal_id != pid) {
      continue;
    }
    if !record_within_caller_scope(
      record,
      caller_cap,
      req.caller_engine_mask,
      req.caller_resource_id,
    ) {
      continue;
    }
    let Some(principal_id) = PrincipalId::new(record.principal_id.get()) else {
      continue;
    };
    out.push(ApiTokenInfo {
      credential_id: record.credential_id,
      tenant_id: record.tenant_id,
      principal_id,
      label: record.label.clone(),
      engine_mask: EngineMask::from_raw(record.engine_mask),
      cap_mask: CapMask::from_raw(record.cap_mask),
      resource_id: record.resource_id.and_then(ResourceId::new),
      created_ms: record.created_ms,
      expires_ms: record.expires_ms,
      last_used_ms: record.last_used_ms,
      enabled: !record.disabled,
    });
  }
  out.sort_unstable_by_key(|info| info.credential_id);
  Ok(out)
}

pub(crate) async fn revoke_api_token(
  plane: &MockTenantPlane,
  req: ApiTokenRevokeReq,
) -> TenantResult<bool> {
  let mut state = plane.state.borrow_mut();
  let caller_cap = mock_caller_cap(
    &state,
    req.tenant_id,
    req.caller_principal_id,
    req.caller_scope,
  )?;
  let admin = caller_cap.contains(CapMask::TENANT_ADMIN);
  let Some(record) = state.api_token_map.get_mut(&req.credential_id) else {
    return Err(TenantErr::NotFound);
  };
  if record.tenant_id != req.tenant_id {
    return Err(TenantErr::NotFound);
  }
  if !admin && record.principal_id != req.caller_principal_id {
    return Err(TenantErr::PermissionDenied);
  }
  if !record_within_caller_scope(
    record,
    caller_cap,
    req.caller_engine_mask,
    req.caller_resource_id,
  ) {
    return Err(TenantErr::PermissionDenied);
  }
  record.disabled = true;
  Ok(true)
}

pub(crate) async fn verify_api_token(
  plane: &MockTenantPlane,
  req: ApiTokenVerifyReq<'_>,
) -> TenantResult<ApiTokenPrincipal> {
  let (tenant_id, credential_id, secret) = parse_mock_adb1(req.token)?;
  let mut state = plane.state.borrow_mut();
  if !state.tenant_map.contains_key(&tenant_id) {
    return Err(TenantErr::InvalidCredential);
  }
  let gate = state.effective_gate(tenant_id);
  if gate.suspended {
    return Err(TenantErr::GateBlocked);
  }
  if gate.blocks_engine(req.engine_id) {
    return Err(TenantErr::GateBlocked);
  }
  let now = state.clock_ms;
  let Some(record) = state.api_token_map.get(&credential_id) else {
    return Err(TenantErr::InvalidCredential);
  };
  if record.tenant_id != tenant_id
    || record.disabled
    || record
      .expires_ms
      .is_some_and(|expires_ms| now >= expires_ms)
    || record.secret.as_bytes() != secret.as_bytes()
  {
    return Err(TenantErr::InvalidCredential);
  }
  let Some(principal) = state.principal_map.get(&(tenant_id, record.principal_id)) else {
    return Err(TenantErr::InvalidCredential);
  };
  if !principal.enabled {
    return Err(TenantErr::PermissionDenied);
  }
  if !EngineMask::from_raw(record.engine_mask).contains(req.engine_id) {
    return Err(TenantErr::PermissionDenied);
  }
  if record.cap_mask & CAP_CLUSTER_ADMIN != 0 && !tenant_id.is_root() {
    return Err(TenantErr::PermissionDenied);
  }
  let req_resource = req.resource_id.map(ResourceId::get);
  if record.resource_id.is_some() && req_resource.is_none() {
    return Err(TenantErr::PermissionDenied);
  }
  if let (Some(req_resource), Some(token_resource)) = (req_resource, record.resource_id)
    && req_resource != token_resource
  {
    return Err(TenantErr::PermissionDenied);
  }
  let grant_resource = req_resource.or(record.resource_id);
  let grant_mask = mock_grant_mask(&state, tenant_id, record.principal_id, grant_resource);
  let effective_cap = grant_mask.intersect(CapMask::from_raw(record.cap_mask));
  if !effective_cap.contains(req.required_cap) {
    return Err(TenantErr::PermissionDenied);
  }
  if req.require_root_cluster_admin
    && (!tenant_id.is_root() || !effective_cap.contains(CapMask::CLUSTER_ADMIN))
  {
    return Err(TenantErr::PermissionDenied);
  }
  let engine_mask = EngineMask::from_raw(record.engine_mask);
  let label = record.label.clone();
  let resource_id = record.resource_id.and_then(ResourceId::new);
  let principal_id = record.principal_id;
  let should_update = record
    .last_used_ms
    .is_none_or(|last| now.saturating_sub(last) >= 60_000);
  if should_update && let Some(token) = state.api_token_map.get_mut(&credential_id) {
    token.last_used_ms = Some(now);
  }
  Ok(ApiTokenPrincipal {
    tenant_id,
    principal_id,
    credential_id,
    effective_cap,
    engine_mask,
    resource_id,
    label,
  })
}

fn parse_mock_adb1(raw: &str) -> TenantResult<(TenantId, u64, &str)> {
  let mut parts = raw.splitn(4, '.');
  let prefix = parts.next().ok_or(TenantErr::InvalidCredential)?;
  let tenant_raw = parts.next().ok_or(TenantErr::InvalidCredential)?;
  let key_raw = parts.next().ok_or(TenantErr::InvalidCredential)?;
  let secret = parts.next().ok_or(TenantErr::InvalidCredential)?;
  if prefix != "adb1" || secret.is_empty() {
    return Err(TenantErr::InvalidCredential);
  }
  let tenant_raw = tenant_raw
    .parse::<u64>()
    .map_err(|_| TenantErr::InvalidCredential)?;
  let tenant_id = TenantId::new(tenant_raw).ok_or(TenantErr::InvalidCredential)?;
  let credential_id = key_raw
    .parse::<u64>()
    .map_err(|_| TenantErr::InvalidCredential)?;
  if credential_id == 0 {
    return Err(TenantErr::InvalidCredential);
  }
  Ok((tenant_id, credential_id, secret))
}

fn record_within_caller_scope(
  record: &MockApiToken,
  caller_cap: CapMask,
  caller_engine_mask: Option<EngineMask>,
  caller_resource_id: Option<ResourceId>,
) -> bool {
  if !caller_cap.contains(CapMask::from_raw(record.cap_mask)) {
    return false;
  }
  let token_engine_mask = EngineMask::from_raw(record.engine_mask);
  if let Some(caller_mask) = caller_engine_mask
    && caller_mask.intersect(token_engine_mask) != token_engine_mask
  {
    return false;
  }
  if let Some(caller_resource) = caller_resource_id
    && record.resource_id != Some(caller_resource.get())
  {
    return false;
  }
  true
}

fn mock_caller_cap(
  state: &PlaneState,
  tenant_id: TenantId,
  principal_id: PrincipalId,
  scope: Option<CapMask>,
) -> TenantResult<CapMask> {
  let Some(principal) = state.principal_map.get(&(tenant_id, principal_id)) else {
    return Err(TenantErr::PermissionDenied);
  };
  if !principal.enabled {
    return Err(TenantErr::PermissionDenied);
  }
  Ok(principal.cap_mask.intersect(scope.unwrap_or(CapMask::ALL)))
}

fn mock_grant_mask(
  state: &PlaneState,
  tenant_id: TenantId,
  principal_id: PrincipalId,
  resource_id: Option<u64>,
) -> CapMask {
  if let Some(resource_id) = resource_id
    && let Some(id) = ResourceId::new(resource_id)
    && let Some(grant) = state.grant_map.get(&(tenant_id, principal_id, id))
  {
    return *grant;
  }
  state
    .principal_map
    .get(&(tenant_id, principal_id))
    .map_or(CapMask::EMPTY, |principal| principal.cap_mask)
}

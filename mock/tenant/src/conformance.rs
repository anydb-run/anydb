//! Trait-only async conformance checks for `anydb_spi_tenant` implementations.
//!
//! Every check returns `Result<(), Box<str>>` without panicking or asserting.

use core::result::Result as CoreResult;
use std::time::{Duration, Instant};

use anydb_spi_tenant::{
  AuthReq, AuthSession, CapMask, EngineAuthSpi, EngineLoginReq, Error, LeaseRenewSpi,
  TenantAuthSpi, TenantDestroySpi,
};
use anydb_spi_type::{EngineId, ResourceId, TenantId};
use hio_sync::AbortSource;

fn check(cond: bool, msg: impl Into<Box<str>>) -> CoreResult<(), Box<str>> {
  if cond { Ok(()) } else { Err(msg.into()) }
}

/// Verifies gate checks, auth acceptance/rejection, authorization, and lease lifecycle.
pub async fn verify_tenant_auth<T: TenantAuthSpi>(
  plane: &T,
  valid_req: &AuthReq<'_>,
  bad_req: &AuthReq<'_>,
  resource_id: ResourceId,
  cap: CapMask,
) -> CoreResult<(), Box<str>> {
  let session = plane
    .authenticate(valid_req)
    .await
    .map_err(|err| format!("valid authenticate failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("valid authenticate returned None"))?;

  check(
    session.engine_id == valid_req.engine_id,
    "authenticated session engine_id mismatch",
  )?;

  let gate = plane.check_gate(session.tenant_id);
  check(
    !gate.blocks_engine(valid_req.engine_id),
    "check_gate blocked an authenticated tenant engine",
  )?;

  let rejected = plane.authenticate(bad_req).await;
  check(
    matches!(rejected, Ok(None) | Err(_)),
    "bad credential unexpectedly produced an authenticated session",
  )?;

  let allowed = plane
    .authorize(&session, resource_id, cap)
    .await
    .map_err(|err| format!("authorize failed: {err}"))?;
  check(allowed, "authorize denied expected resource capability")?;

  let lease = plane
    .acquire_lease(&session)
    .await
    .map_err(|err| format!("acquire_lease failed: {err}"))?;
  check(
    lease.tenant_id() == session.tenant_id
      && lease.principal_id() == session.principal_id
      && lease.engine_id() == session.engine_id,
    "acquired lease identity mismatch",
  )?;

  plane
    .release_lease(lease)
    .await
    .map_err(|err| format!("release_lease failed: {err}"))?;
  Ok(())
}

/// Verifies bad credentials do not yield a session on [`TenantAuthSpi`].
pub async fn verify_bad_credential<T: TenantAuthSpi>(
  plane: &T,
  bad_req: &AuthReq<'_>,
) -> CoreResult<(), Box<str>> {
  let res = plane
    .authenticate(bad_req)
    .await
    .map_err(|err| format!("bad credential authenticate returned error: {err}"))?;
  check(
    res.is_none(),
    "bad credential must return Ok(None) instead of a session",
  )
}

/// Verifies frozen tenants, disabled engines, and tripped quota gates fail closed.
pub async fn verify_gate_blocked_auth<T: TenantAuthSpi>(
  plane: &T,
  tenant_id: TenantId,
  blocked_req: &AuthReq<'_>,
  existing_session: Option<&AuthSession>,
  resource_id: ResourceId,
  cap: CapMask,
) -> CoreResult<(), Box<str>> {
  let gate = plane.check_gate(tenant_id);
  check(
    gate.blocks_engine(blocked_req.engine_id),
    "check_gate must report engine blocked when tenant is frozen, disabled, or over quota",
  )?;

  let auth_res = plane.authenticate(blocked_req).await;
  check(
    matches!(auth_res, Err(Error::GateBlocked)),
    "authenticate under blocked gate must return Err(Error::GateBlocked)",
  )?;

  if let Some(session) = existing_session {
    let lease_res = plane.acquire_lease(session).await;
    check(
      matches!(lease_res, Err(Error::GateBlocked)),
      "acquire_lease under blocked gate must return Err(Error::GateBlocked)",
    )?;
    let authz = plane
      .authorize(session, resource_id, cap)
      .await
      .map_err(|err| format!("authorize under blocked gate failed: {err}"))?;
    check(!authz, "authorize under blocked gate must return Ok(false)")?;
  }
  Ok(())
}

/// Verifies connection-slot quota enforcement and clean release on [`TenantAuthSpi`].
pub async fn verify_conn_quota<T: TenantAuthSpi>(
  plane: &T,
  session: &AuthSession,
  max_conn: usize,
) -> CoreResult<(), Box<str>> {
  let mut lease_li = Vec::with_capacity(max_conn);
  for _ in 0..max_conn {
    let lease = plane
      .acquire_lease(session)
      .await
      .map_err(|err| format!("acquire_lease within quota failed: {err}"))?;
    lease_li.push(lease);
  }

  let over_res = plane.acquire_lease(session).await;
  let exceeded = matches!(over_res, Err(Error::QuotaExceeded));
  for lease in lease_li {
    plane
      .release_lease(lease)
      .await
      .map_err(|err| format!("release_lease cleanup failed: {err}"))?;
  }
  check(
    exceeded,
    "acquire_lease beyond connection quota must return Err(Error::QuotaExceeded)",
  )
}

/// Verifies engine-side login resolution, blocked/missing rejection, and lease handling on [`EngineAuthSpi`].
pub async fn verify_engine_auth<T: EngineAuthSpi>(
  plane: &T,
  valid_login: &EngineLoginReq<'_>,
  blocked_login: &EngineLoginReq<'_>,
  missing_login: &EngineLoginReq<'_>,
) -> CoreResult<(), Box<str>> {
  let active = AbortSource::new();
  let tok = active.token();
  let lookup = plane
    .resolve_auth(valid_login, None, &tok)
    .await
    .map_err(|err| format!("valid resolve_auth failed: {err}"))?;

  let lease = plane
    .acquire_conn_lease(&lookup, None, &tok)
    .await
    .map_err(|err| format!("acquire_conn_lease failed: {err}"))?;
  check(
    lease.engine_id() == valid_login.engine_id,
    "acquire_conn_lease must preserve req.engine_id",
  )?;
  plane
    .release_conn_lease(lease)
    .await
    .map_err(|err| format!("release_conn_lease failed: {err}"))?;

  let blocked_res = plane.resolve_auth(blocked_login, None, &tok).await;
  check(
    matches!(blocked_res, Err(Error::GateBlocked)),
    "blocked resolve_auth must return Err(Error::GateBlocked)",
  )?;

  let missing_res = plane.resolve_auth(missing_login, None, &tok).await;
  check(
    missing_res.is_err(),
    "missing principal or tenant resolve_auth must fail",
  )?;

  let cancelled = AbortSource::new();
  cancelled.abort();
  let cancel_tok = cancelled.token();
  let cancel_res = plane.resolve_auth(valid_login, None, &cancel_tok).await;
  check(
    matches!(cancel_res, Err(Error::Cancelled)),
    "resolve_auth with aborted token must return Err(Error::Cancelled)",
  )?;

  let cancel_lease_res = plane.acquire_conn_lease(&lookup, None, &cancel_tok).await;
  check(
    matches!(cancel_lease_res, Err(Error::Cancelled)),
    "acquire_conn_lease with aborted token must return Err(Error::Cancelled)",
  )
}

/// Verifies disabled-principal rejection, root-tenant fallback, and unregistered database passthrough on [`EngineAuthSpi`].
pub async fn verify_engine_auth_semantics<T: EngineAuthSpi>(
  plane: &T,
  disabled_login: &EngineLoginReq<'_>,
  root_fallback_login: &EngineLoginReq<'_>,
  unregistered_db_login: &EngineLoginReq<'_>,
) -> CoreResult<(), Box<str>> {
  let active = AbortSource::new();
  let tok = active.token();

  let disabled_res = plane.resolve_auth(disabled_login, None, &tok).await;
  check(
    matches!(disabled_res, Err(Error::PermissionDenied)),
    "disabled principal resolve_auth must return Err(Error::PermissionDenied)",
  )?;

  let root_lookup = plane
    .resolve_auth(root_fallback_login, None, &tok)
    .await
    .map_err(|err| format!("root fallback resolve_auth failed: {err}"))?;
  let root_lease = plane
    .acquire_conn_lease(&root_lookup, None, &tok)
    .await
    .map_err(|err| format!("root fallback acquire_conn_lease failed: {err}"))?;
  let root_ok = root_lease.tenant_id() == TenantId::ROOT;
  plane
    .release_conn_lease(root_lease)
    .await
    .map_err(|err| format!("root fallback release_conn_lease failed: {err}"))?;
  check(
    root_ok,
    "resolve_auth without tenant name must fall back to TenantId::ROOT",
  )?;

  let unreg_lookup = plane
    .resolve_auth(unregistered_db_login, None, &tok)
    .await
    .map_err(|err| format!("unregistered database_name resolve_auth failed: {err}"))?;
  let unreg_lease = plane
    .acquire_conn_lease(&unreg_lookup, None, &tok)
    .await
    .map_err(|err| format!("unregistered database_name acquire_conn_lease failed: {err}"))?;
  let unreg_ok = unreg_lease.engine_id() == unregistered_db_login.engine_id;
  plane
    .release_conn_lease(unreg_lease)
    .await
    .map_err(|err| format!("unregistered database_name release_conn_lease failed: {err}"))?;
  check(
    unreg_ok,
    "unregistered database_name must be accepted by resolve_auth",
  )
}

/// Verifies AND-intersection authorization rejects single-sided capability or grant.
pub async fn verify_authorize_intersection<T: TenantAuthSpi>(
  plane: &T,
  both_session: &AuthSession,
  grant_only_session: &AuthSession,
  granted_resource: ResourceId,
  ungranted_resource: ResourceId,
  cap: CapMask,
) -> CoreResult<(), Box<str>> {
  check(
    plane
      .authorize(both_session, granted_resource, cap)
      .await
      .map_err(|err| format!("both-side authorize failed: {err}"))?,
    "authorize must succeed when both session cap_mask and resource grant hold cap",
  )?;
  check(
    !plane
      .authorize(both_session, ungranted_resource, cap)
      .await
      .map_err(|err| format!("session-only authorize failed: {err}"))?,
    "authorize must deny when only session.cap_mask holds cap without resource grant",
  )?;
  check(
    !plane
      .authorize(grant_only_session, granted_resource, cap)
      .await
      .map_err(|err| format!("grant-only authorize failed: {err}"))?,
    "authorize must deny when only resource grant holds cap and session.cap_mask lacks it",
  )
}

/// Verifies cross-tenant token rejection, zero-token rejection, stale-token rejection, and unprepared rejection.
pub async fn verify_tenant_destroy_ownership<T: TenantDestroySpi + TenantAuthSpi>(
  plane: &T,
  tenant_a: TenantId,
  tenant_b: TenantId,
  active_c: TenantId,
) -> CoreResult<(), Box<str>> {
  check(
    plane
      .finish_tenant_destroy(active_c, 999_999, None)
      .await
      .is_err(),
    "unprepared finish_tenant_destroy must return Err",
  )?;
  check(
    plane
      .finish_tenant_destroy(active_c, 0, None)
      .await
      .is_err(),
    "token=0 finish_tenant_destroy must return Err",
  )?;

  let tok_a1 = plane
    .prepare_tenant_destroy(tenant_a, None)
    .await
    .map_err(|err| format!("prepare tenant_a failed: {err}"))?;
  let tok_b = plane
    .prepare_tenant_destroy(tenant_b, None)
    .await
    .map_err(|err| format!("prepare tenant_b failed: {err}"))?;
  check(tok_a1 > 0 && tok_b > 0, "reclaim tokens must be non-zero")?;

  check(
    plane
      .finish_tenant_destroy(tenant_a, tok_b, None)
      .await
      .is_err(),
    "cross-tenant (A, tokB) finish_tenant_destroy must return Err",
  )?;
  check(
    plane
      .finish_tenant_destroy(tenant_b, tok_a1, None)
      .await
      .is_err(),
    "cross-tenant (B, tokA) finish_tenant_destroy must return Err",
  )?;

  let tok_a2 = plane
    .prepare_tenant_destroy(tenant_a, None)
    .await
    .map_err(|err| format!("re-prepare tenant_a failed: {err}"))?;
  check(
    tok_a2 > tok_a1,
    "re-prepare must advance token monotonically",
  )?;
  check(
    plane
      .finish_tenant_destroy(tenant_a, tok_a1, None)
      .await
      .is_err(),
    "old prepare token must fail after re-prepare",
  )?;

  plane
    .finish_tenant_destroy(tenant_a, tok_a2, None)
    .await
    .map_err(|err| format!("finish tenant_a with tok_a2 failed: {err}"))?;
  plane
    .finish_tenant_destroy(tenant_a, tok_a2, None)
    .await
    .map_err(|err| format!("idempotent finish tenant_a failed: {err}"))?;

  check(
    !plane.check_gate(active_c).blocks_engine(EngineId::PG),
    "active tenant C must remain unaffected",
  )?;
  plane
    .finish_tenant_destroy(tenant_b, tok_b, None)
    .await
    .map_err(|err| format!("finish tenant_b after tenant_a failed: {err}"))?;
  Ok(())
}

/// Verifies active renewal, grace flush, and abort cancellation on [`LeaseRenewSpi`].
pub async fn verify_lease_renew<T: LeaseRenewSpi>(plane: &T) -> CoreResult<(), Box<str>> {
  let _cnt = plane.lease_cnt();
  let active = AbortSource::new();
  let active_tok = active.token();
  let _renewed = plane
    .renew_li(None, &active_tok)
    .await
    .map_err(|err| format!("renew_li failed: {err}"))?;
  let _flushed = plane
    .flush_grace(None, &active_tok)
    .await
    .map_err(|err| format!("flush_grace failed: {err}"))?;

  let cancelled = AbortSource::new();
  cancelled.abort();
  let cancel_tok = cancelled.token();
  let renew_res = plane.renew_li(None, &cancel_tok).await;
  check(
    matches!(renew_res, Err(Error::Cancelled)),
    "renew_li did not return Error::Cancelled for aborted token",
  )?;
  let flush_res = plane.flush_grace(None, &cancel_tok).await;
  check(
    matches!(flush_res, Err(Error::Cancelled)),
    "flush_grace did not return Error::Cancelled for aborted token",
  )?;
  Ok(())
}

/// Verifies monotonic reclaim tokens, stale-token rejection, and idempotent finish.
pub async fn verify_tenant_destroy<T: TenantDestroySpi>(
  plane: &T,
  tenant_id: TenantId,
) -> CoreResult<(), Box<str>> {
  let tok1 = plane
    .prepare_tenant_destroy(tenant_id, None)
    .await
    .map_err(|err| format!("first prepare_tenant_destroy failed: {err}"))?;
  check(tok1 > 0, "reclaim token must be non-zero")?;

  let tok2 = plane
    .prepare_tenant_destroy(tenant_id, None)
    .await
    .map_err(|err| format!("second prepare_tenant_destroy failed: {err}"))?;
  check(tok2 > tok1, "reclaim token did not advance monotonically")?;

  let stale = plane.finish_tenant_destroy(tenant_id, tok1, None).await;
  check(
    stale.is_err(),
    "finish_tenant_destroy accepted a stale reclaim token",
  )?;

  plane
    .finish_tenant_destroy(tenant_id, tok2, None)
    .await
    .map_err(|err| format!("finish_tenant_destroy failed: {err}"))?;
  plane
    .finish_tenant_destroy(tenant_id, tok2, None)
    .await
    .map_err(|err| format!("idempotent finish_tenant_destroy failed: {err}"))?;
  Ok(())
}

/// Verifies parent retirement freezes and reclaims descendant tenants across [`TenantDestroySpi`] and [`TenantAuthSpi`].
pub async fn verify_cascade_tenant_destroy<T: TenantDestroySpi + TenantAuthSpi>(
  plane: &T,
  parent_id: TenantId,
  child_id: TenantId,
  engine_id: EngineId,
  child_req: &AuthReq<'_>,
) -> CoreResult<(), Box<str>> {
  let token = plane
    .prepare_tenant_destroy(parent_id, None)
    .await
    .map_err(|err| format!("cascade prepare_tenant_destroy failed: {err}"))?;
  check(token > 0, "reclaim token must be non-zero")?;

  let child_gate = plane.check_gate(child_id);
  check(
    child_gate.suspended && child_gate.blocks_engine(engine_id),
    "prepare_tenant_destroy must freeze descendant tenants immediately",
  )?;
  check(
    matches!(plane.authenticate(child_req).await, Err(Error::GateBlocked)),
    "descendant authentication must be rejected while destroy is prepared",
  )?;

  plane
    .finish_tenant_destroy(parent_id, token, None)
    .await
    .map_err(|err| format!("cascade finish_tenant_destroy failed: {err}"))?;
  plane
    .finish_tenant_destroy(parent_id, token, None)
    .await
    .map_err(|err| format!("cascade idempotent finish failed: {err}"))?;

  check(
    plane.check_gate(child_id).blocks_engine(engine_id),
    "retired descendant must remain blocked after finish_tenant_destroy",
  )?;
  check(
    matches!(plane.authenticate(child_req).await, Err(Error::GateBlocked)),
    "retired descendant authentication must return Err(Error::GateBlocked)",
  )?;
  Ok(())
}

/// Verifies gated CDC propagation applies a block within `target_budget_ms` and rejects new logins.
pub async fn verify_gated_cdc_propagation<T: TenantAuthSpi>(
  plane: &T,
  tenant_id: TenantId,
  req: &AuthReq<'_>,
  stage_block: impl FnOnce() -> CoreResult<(), Box<str>>,
  propagate_cdc: impl FnOnce() -> CoreResult<(), Box<str>>,
  target_budget_ms: u64,
) -> CoreResult<Duration, Box<str>> {
  let before = plane
    .authenticate(req)
    .await
    .map_err(|err| format!("pre-CDC authenticate failed: {err}"))?;
  check(
    before.is_some(),
    "tenant must authenticate before gated CDC block is staged",
  )?;

  stage_block()?;
  let started = Instant::now();
  propagate_cdc()?;
  let elapsed = started.elapsed();

  check(
    elapsed <= Duration::from_millis(target_budget_ms),
    format!(
      "gated CDC propagation took {:?}, exceeding budget {}ms",
      elapsed, target_budget_ms
    ),
  )?;
  check(
    plane.check_gate(tenant_id).blocks_engine(req.engine_id),
    "propagated gate must block target engine",
  )?;
  check(
    matches!(plane.authenticate(req).await, Err(Error::GateBlocked)),
    "authenticate after propagated gate block must return Err(Error::GateBlocked)",
  )?;
  Ok(elapsed)
}

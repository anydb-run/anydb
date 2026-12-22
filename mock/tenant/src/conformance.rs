//! Trait-only async conformance checks for `anydb_spi_tenant` implementations.
//!
//! Every check returns `Result<(), Box<str>>` without panicking or asserting.

use core::result::Result as CoreResult;

use anydb_spi_tenant::{
  AuthReq, CapMask, Error, LeaseRenewSpi, TenantAuthSpi, TenantDestroySpi, UsageSinkSpi,
};
use anydb_spi_type::{ResourceId, TenantId};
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

/// Verifies repeated flushes on [`UsageSinkSpi`] succeed idempotently.
pub async fn verify_usage_sink<T: UsageSinkSpi>(sink: &T) -> CoreResult<(), Box<str>> {
  sink
    .flush()
    .await
    .map_err(|err| format!("first usage flush failed: {err}"))?;
  sink
    .flush()
    .await
    .map_err(|err| format!("second usage flush failed: {err}"))?;
  Ok(())
}

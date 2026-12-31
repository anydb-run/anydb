//! Admin HTTP handlers for encrypted worker secret CRUD (`SO1_05`).

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
mod store;
mod types;

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use core::time::Duration;

use anydb_spi_type::TenantId;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use anydb_spi_type::validate_fn_module_path;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use anydb_worker_deploy::is_valid_secret_key;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use hio_chan::{MAsyncTx, mpmc};
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use hio_exec::timeout;
use hio_http_base::vocab::StatusCode;
use hio_srv::{Ctx, Response};
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
pub use store::serve_worker_secrets;
pub use types::{
  SecretText, WorkerSecretCmd, WorkerSecretDeleteReq, WorkerSecretDeleteResp,
  WorkerSecretEntryResp, WorkerSecretErr, WorkerSecretListResp, WorkerSecretRx, WorkerSecretTx,
  WorkerSecretUpsertReq, WorkerSecretUpsertResp, worker_secret_channel,
};

use super::http::{
  AdminState,
  auth::{ctx_is_root_cluster_admin, ctx_tenant_id},
  json_error, unauthorized_bearer,
};
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use super::http::{admin_unix_ms, json_serialize, percent_decode};

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
const MAX_SECRET_BODY_BYTES: usize = 64 * 1024;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
const SECRET_FORWARD_TIMEOUT: Duration = Duration::from_secs(15);

enum CallerScope {
  PlatformAdmin,
  Tenant(TenantId),
}

fn resolve_secret_caller(ctx: &Ctx<AdminState>) -> Result<CallerScope, Box<Response>> {
  let Some(tenant_id) = ctx_tenant_id(ctx).and_then(TenantId::new) else {
    return Err(Box::new(unauthorized_bearer()));
  };
  if ctx_is_root_cluster_admin(ctx) {
    Ok(CallerScope::PlatformAdmin)
  } else {
    Ok(CallerScope::Tenant(tenant_id))
  }
}

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
fn check_tenant_access(scope: &CallerScope, target_tenant: u64) -> Result<(), Box<Response>> {
  if target_tenant == 0 {
    return Err(Box::new(json_error(
      StatusCode::BAD_REQUEST,
      "tenant_id must be non-zero",
    )));
  }
  if let CallerScope::Tenant(token_tid) = scope
    && token_tid.get() != target_tenant
  {
    return Err(Box::new(json_error(
      StatusCode::FORBIDDEN,
      "tenant_id mismatch for secret token",
    )));
  }
  Ok(())
}

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
fn validate_worker_name_str(raw: &str) -> Result<(), Box<Response>> {
  if raw.is_empty()
    || raw.len() > 128
    || raw.trim() != raw
    || raw.starts_with('/')
    || raw.ends_with('/')
    || validate_fn_module_path(raw).is_err()
  {
    return Err(Box::new(json_error(
      StatusCode::BAD_REQUEST,
      "invalid worker_name",
    )));
  }
  Ok(())
}

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
fn parse_query_params(query: &str) -> Result<(u64, String, Option<String>), Box<Response>> {
  let mut tenant_id = None;
  let mut worker_name = None;
  let mut secret_key = None;
  for pair in query.split('&').filter(|part| !part.is_empty()) {
    let Some((k, v)) = pair.split_once('=') else {
      return Err(Box::new(json_error(
        StatusCode::BAD_REQUEST,
        "invalid query pair",
      )));
    };
    let Some(val) = percent_decode(v) else {
      return Err(Box::new(json_error(
        StatusCode::BAD_REQUEST,
        "invalid query escape",
      )));
    };
    match k {
      "tenant_id" => {
        let tid = val
          .parse::<u64>()
          .map_err(|_| Box::new(json_error(StatusCode::BAD_REQUEST, "invalid tenant_id")))?;
        tenant_id = Some(tid);
      }
      "worker_name" => worker_name = Some(val),
      "secret_key" => secret_key = Some(val),
      _ => {}
    }
  }
  let tid =
    tenant_id.ok_or_else(|| Box::new(json_error(StatusCode::BAD_REQUEST, "missing tenant_id")))?;
  let wname = worker_name
    .ok_or_else(|| Box::new(json_error(StatusCode::BAD_REQUEST, "missing worker_name")))?;
  Ok((tid, wname, secret_key))
}

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
async fn send_secret_cmd<T: Send>(
  tx: &WorkerSecretTx,
  make_cmd: impl FnOnce(MAsyncTx<mpmc::Ring<Result<T, WorkerSecretErr>>>) -> WorkerSecretCmd,
) -> Result<T, Box<Response>> {
  let (reply_tx, reply_rx) = mpmc::bounded_async(1);
  if tx.send(make_cmd(reply_tx)).await.is_err() {
    return Err(Box::new(json_error(
      StatusCode::SERVICE_UNAVAILABLE,
      "worker secret service unavailable",
    )));
  }
  match timeout(SECRET_FORWARD_TIMEOUT, reply_rx.recv()).await {
    Ok(Ok(Ok(val))) => Ok(val),
    Ok(Ok(Err(err))) => Err(Box::new(json_error(
      StatusCode::from_u16(err.status),
      &err.message,
    ))),
    _ => Err(Box::new(json_error(
      StatusCode::GATEWAY_TIMEOUT,
      "worker secret timeout",
    ))),
  }
}

/// HTTP handler for `POST /api/v1/worker/secret`.
pub(super) async fn worker_secret_post(ctx: Ctx<AdminState>) -> Response {
  let scope = match resolve_secret_caller(&ctx) {
    Ok(scope) => scope,
    Err(resp) => return *resp,
  };
  #[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
  {
    let Some(tx) = ctx.state().worker_secret_tx.as_ref() else {
      return json_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "worker secret service unavailable",
      );
    };
    let Ok(body) = ctx.read_body(MAX_SECRET_BODY_BYTES).await else {
      return json_error(StatusCode::BAD_REQUEST, "invalid request body size");
    };
    let req: WorkerSecretUpsertReq = match sonic_rs::from_slice(body.as_ref()) {
      Ok(v) => v,
      Err(_) => return json_error(StatusCode::BAD_REQUEST, "invalid json payload"),
    };
    if let Err(resp) = check_tenant_access(&scope, req.tenant_id) {
      return *resp;
    }
    if let Err(resp) = validate_worker_name_str(&req.worker_name) {
      return *resp;
    }
    if !is_valid_secret_key(&req.secret_key) {
      return json_error(StatusCode::BAD_REQUEST, "invalid secret_key");
    }
    if req.secret_value.is_empty() || req.secret_value.as_bytes().contains(&0) {
      return json_error(StatusCode::BAD_REQUEST, "invalid secret_value");
    }
    let now_ms = match admin_unix_ms() {
      Ok(ms) => ms,
      Err(err) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.message()),
    };
    let secret_value = SecretText::from_string(req.secret_value);
    match send_secret_cmd(tx, |reply| WorkerSecretCmd::Upsert {
      tenant_id: req.tenant_id,
      worker_name: req.worker_name,
      secret_key: req.secret_key,
      secret_value,
      now_ms,
      reply,
    })
    .await
    {
      Ok(resp) => json_serialize(StatusCode::OK, &resp),
      Err(resp) => *resp,
    }
  }
  #[cfg(not(all(feature = "worker_workerd", feature = "role-sql")))]
  {
    let _ = &ctx.state().worker_secret_tx;
    match &scope {
      CallerScope::PlatformAdmin => {}
      CallerScope::Tenant(tid) => {
        let _ = tid.get();
      }
    }
    json_error(
      StatusCode::SERVICE_UNAVAILABLE,
      "worker secret feature disabled",
    )
  }
}

/// HTTP handler for `DELETE /api/v1/worker/secret`.
pub(super) async fn worker_secret_delete(ctx: Ctx<AdminState>) -> Response {
  let scope = match resolve_secret_caller(&ctx) {
    Ok(scope) => scope,
    Err(resp) => return *resp,
  };
  #[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
  {
    let Some(tx) = ctx.state().worker_secret_tx.as_ref() else {
      return json_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "worker secret service unavailable",
      );
    };
    let Ok(body) = ctx.read_body(MAX_SECRET_BODY_BYTES).await else {
      return json_error(StatusCode::BAD_REQUEST, "invalid request body size");
    };
    let req = if body.is_empty() {
      match parse_query_params(ctx.query()) {
        Ok((tenant_id, worker_name, Some(secret_key))) => WorkerSecretDeleteReq {
          tenant_id,
          worker_name,
          secret_key,
        },
        Ok((_, _, None)) => return json_error(StatusCode::BAD_REQUEST, "missing secret_key"),
        Err(resp) => return *resp,
      }
    } else {
      match sonic_rs::from_slice(body.as_ref()) {
        Ok(v) => v,
        Err(_) => return json_error(StatusCode::BAD_REQUEST, "invalid json payload"),
      }
    };
    if let Err(resp) = check_tenant_access(&scope, req.tenant_id) {
      return *resp;
    }
    if let Err(resp) = validate_worker_name_str(&req.worker_name) {
      return *resp;
    }
    if !is_valid_secret_key(&req.secret_key) {
      return json_error(StatusCode::BAD_REQUEST, "invalid secret_key");
    }
    match send_secret_cmd(tx, |reply| WorkerSecretCmd::Delete {
      tenant_id: req.tenant_id,
      worker_name: req.worker_name,
      secret_key: req.secret_key,
      reply,
    })
    .await
    {
      Ok(resp) => json_serialize(StatusCode::OK, &resp),
      Err(resp) => *resp,
    }
  }
  #[cfg(not(all(feature = "worker_workerd", feature = "role-sql")))]
  {
    let _ = &ctx.state().worker_secret_tx;
    match &scope {
      CallerScope::PlatformAdmin => {}
      CallerScope::Tenant(tid) => {
        let _ = tid.get();
      }
    }
    json_error(
      StatusCode::SERVICE_UNAVAILABLE,
      "worker secret feature disabled",
    )
  }
}

/// HTTP handler for `GET /api/v1/worker/secret` (metadata only; never returns values or ciphertexts).
pub(super) async fn worker_secret_get(ctx: Ctx<AdminState>) -> Response {
  let scope = match resolve_secret_caller(&ctx) {
    Ok(scope) => scope,
    Err(resp) => return *resp,
  };
  #[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
  {
    let Some(tx) = ctx.state().worker_secret_tx.as_ref() else {
      return json_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "worker secret service unavailable",
      );
    };
    let (tenant_id, worker_name, _) = match parse_query_params(ctx.query()) {
      Ok(v) => v,
      Err(resp) => return *resp,
    };
    if let Err(resp) = check_tenant_access(&scope, tenant_id) {
      return *resp;
    }
    if let Err(resp) = validate_worker_name_str(&worker_name) {
      return *resp;
    }
    match send_secret_cmd(tx, |reply| WorkerSecretCmd::List {
      tenant_id,
      worker_name,
      reply,
    })
    .await
    {
      Ok(resp) => json_serialize(StatusCode::OK, &resp),
      Err(resp) => *resp,
    }
  }
  #[cfg(not(all(feature = "worker_workerd", feature = "role-sql")))]
  {
    let _ = &ctx.state().worker_secret_tx;
    match &scope {
      CallerScope::PlatformAdmin => {}
      CallerScope::Tenant(tid) => {
        let _ = tid.get();
      }
    }
    json_error(
      StatusCode::SERVICE_UNAVAILABLE,
      "worker secret feature disabled",
    )
  }
}

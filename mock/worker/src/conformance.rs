//! Trait-only async conformance checks for `anydb_spi_worker` host capabilities.
//!
//! Each check accepts either full happy-path semantics or consistent deny-all
//! policy rejection (`EgressDenied`, `Obj`, `Db`, `EmailDenied`) so both
//! stubbed hosts and production bindings can be validated with one suite.

use std::time::Duration;

use anydb_spi_obj::{PutCond, RangeSpec};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  EmailBinding, EmailBlobRef, FetchHost, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt, ObjOnlyIf,
  ObjPutOpt, OutboundEmailReq, SqlHost, SqlStmt, SqlTx, WorkerErr, WorkerMethod, WorkerReq,
};

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond {
    Ok(())
  } else {
    Err(Box::from(msg))
  }
}

/// Verifies [`FetchHost::fetch`] respects response status and `max_res_byte` bounds
/// or rejects egress with `EgressDenied` / `Timeout`.
pub async fn verify_fetch_host<H: FetchHost>(host: &H) -> Result<(), Box<str>> {
  const MAX_RES_BYTE: usize = 4096;
  let req = WorkerReq {
    method: WorkerMethod::Get,
    url: Box::from("https://example.invalid/ping"),
    header_li: Vec::new(),
    body: Vec::new(),
  };
  match host
    .fetch(req, Duration::from_secs(1), MAX_RES_BYTE)
    .await
  {
    Ok(res) => {
      check(
        (100..=599).contains(&res.status),
        "fetch response status outside 100..=599",
      )?;
      check(
        res.body.len() <= MAX_RES_BYTE,
        "fetch response body exceeded max_res_byte",
      )?;
      Ok(())
    }
    Err(WorkerErr::EgressDenied(_) | WorkerErr::Timeout) => Ok(()),
    Err(err) => Err(format!("unexpected fetch error: {err}").into_boxed_str()),
  }
}

/// Verifies [`ObjHost`] put/`IfAbsent`, head, conditional/ranged get, list, and delete_batch,
/// or consistent `WorkerErr::Obj` rejection on deny-all stubs.
pub async fn verify_obj_host<H: ObjHost>(host: &H) -> Result<(), Box<str>> {
  let key = "conf/worker/item1";
  let payload = b"worker-obj-payload";
  let put_opt = ObjPutOpt {
    cond: PutCond::if_absent(),
    content_type: Some(Box::from("application/octet-stream")),
    custom_meta: Vec::new(),
  };

  let first_put = host.put(key, payload, put_opt.clone()).await;
  if matches!(first_put, Err(WorkerErr::Obj(_))) {
    // Deny-all contract: every remaining ObjHost call must also return WorkerErr::Obj.
    check(
      matches!(host.head(key).await, Err(WorkerErr::Obj(_))),
      "deny-all ObjHost::head must return WorkerErr::Obj",
    )?;
    check(
      matches!(
        host.get(key, ObjGetOpt::default()).await,
        Err(WorkerErr::Obj(_))
      ),
      "deny-all ObjHost::get must return WorkerErr::Obj",
    )?;
    check(
      matches!(host.delete_batch(&[key]).await, Err(WorkerErr::Obj(_))),
      "deny-all ObjHost::delete_batch must return WorkerErr::Obj",
    )?;
    check(
      matches!(host.list(ObjListOpt::default()).await, Err(WorkerErr::Obj(_))),
      "deny-all ObjHost::list must return WorkerErr::Obj",
    )?;
    return Ok(());
  }

  let meta = first_put
    .map_err(|e| format!("obj put failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::from("first IfAbsent put must return Some(ObjMeta)"))?;
  check(
    meta.size_byte == payload.len() as u64,
    "obj put size_byte mismatch",
  )?;

  let dup = host
    .put(key, b"dup", put_opt)
    .await
    .map_err(|e| format!("duplicate IfAbsent put failed: {e}").into_boxed_str())?;
  check(dup.is_none(), "duplicate IfAbsent put must return Ok(None)")?;

  let head = host
    .head(key)
    .await
    .map_err(|e| format!("obj head failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::from("obj head returned None for existing key"))?;
  check(head.etag == meta.etag, "obj head etag mismatch")?;

  let body_res = host
    .get(
      key,
      ObjGetOpt {
        range: Some(RangeSpec { off: 7, len: 3 }),
        only_if: Some(ObjOnlyIf {
          etag_matches: Some(meta.etag),
          etag_does_not_match: None,
        }),
      },
    )
    .await
    .map_err(|e| format!("obj ranged get failed: {e}").into_boxed_str())?;
  match body_res {
    ObjGetRes::Body(body) => {
      check(body.data == b"obj", "obj ranged get payload mismatch")?;
    }
    _ => return Err(Box::from("expected ObjGetRes::Body on matching etag")),
  }

  let precond_res = host
    .get(
      key,
      ObjGetOpt {
        range: None,
        only_if: Some(ObjOnlyIf {
          etag_matches: None,
          etag_does_not_match: Some(meta.etag),
        }),
      },
    )
    .await
    .map_err(|e| format!("obj precondition get failed: {e}").into_boxed_str())?;
  check(
    matches!(precond_res, ObjGetRes::PreconditionFailed(_)),
    "mismatched etag_does_not_match must return PreconditionFailed",
  )?;

  let listed = host
    .list(ObjListOpt {
      prefix: Some(Box::from("conf/worker/")),
      limit: 10,
      cursor: None,
      delimiter: None,
    })
    .await
    .map_err(|e| format!("obj list failed: {e}").into_boxed_str())?;
  check(
    listed.object_li.iter().any(|m| m.key.as_str() == key),
    "obj list missing uploaded key",
  )?;

  let deleted = host
    .delete_batch(&[key])
    .await
    .map_err(|e| format!("obj delete_batch failed: {e}").into_boxed_str())?;
  check(deleted == 1, "obj delete_batch must report 1 deleted object")?;
  check(
    matches!(host.head(key).await, Ok(None)),
    "obj head after delete must return Ok(None)",
  )?;
  Ok(())
}

/// Verifies [`SqlHost`] query/exec/batch/transaction paths, or consistent
/// `WorkerErr::Db` rejection on deny-all stubs.
pub async fn verify_sql_host<H: SqlHost>(host: &H) -> Result<(), Box<str>> {
  let stmt = SqlStmt::new("SELECT 1");
  let raw_res = host.query_raw(&stmt).await;
  if matches!(raw_res, Err(WorkerErr::Db(_))) {
    check(
      matches!(host.query_all(&stmt).await, Err(WorkerErr::Db(_))),
      "deny-all SqlHost::query_all must return WorkerErr::Db",
    )?;
    check(
      matches!(host.exec(&stmt).await, Err(WorkerErr::Db(_))),
      "deny-all SqlHost::exec must return WorkerErr::Db",
    )?;
    check(
      matches!(host.batch(&[stmt]).await, Err(WorkerErr::Db(_))),
      "deny-all SqlHost::batch must return WorkerErr::Db",
    )?;
    check(
      matches!(host.begin_tx().await, Err(WorkerErr::Db(_))),
      "deny-all SqlHost::begin_tx must return WorkerErr::Db",
    )?;
    return Ok(());
  }

  let _ = raw_res.map_err(|e| format!("query_raw failed: {e}").into_boxed_str())?;
  let _ = host
    .query_all(&stmt)
    .await
    .map_err(|e| format!("query_all failed: {e}").into_boxed_str())?;
  let _ = host
    .exec(&stmt)
    .await
    .map_err(|e| format!("exec failed: {e}").into_boxed_str())?;
  let batch_res = host
    .batch(&[stmt.clone(), stmt.clone()])
    .await
    .map_err(|e| format!("batch failed: {e}").into_boxed_str())?;
  check(batch_res.len() == 2, "sql batch result count mismatch")?;

  let mut tx = host
    .begin_tx()
    .await
    .map_err(|e| format!("begin_tx failed: {e}").into_boxed_str())?;
  let _ = tx
    .query_all(&stmt)
    .await
    .map_err(|e| format!("tx query_all failed: {e}").into_boxed_str())?;
  tx.rollback()
    .await
    .map_err(|e| format!("tx rollback failed: {e}").into_boxed_str())?;
  Ok(())
}

/// Verifies [`EmailBinding`] send, raw read, and account provisioning contracts,
/// or consistent `WorkerErr::EmailDenied` rejection on deny-all stubs.
pub async fn verify_email_binding<H: EmailBinding>(host: &H) -> Result<(), Box<str>> {
  let tenant_id = TenantId::new(1).ok_or_else(|| Box::from("invalid tenant id"))?;
  let req = OutboundEmailReq {
    from: Box::from("sender@example.invalid"),
    to: Box::from("rcpt@example.invalid"),
    subject: Box::from("conformance"),
    body: b"hello".to_vec(),
    header_li: Vec::new(),
  };
  let blob = EmailBlobRef {
    tenant_id,
    account_id: 1,
    message_id: 1,
    object_key: Box::from("mail/conf/1.eml"),
    len: 5,
  };

  match host.send_email("EMAIL", req, TriggerCtx::new(1)).await {
    Ok(res) => {
      check(res.accepted >= 1, "send_email accepted count must be >= 1")?;
    }
    Err(WorkerErr::EmailDenied(_)) => {}
    Err(err) => return Err(format!("unexpected send_email error: {err}").into_boxed_str()),
  }

  match host.read_email_raw(&blob, 0, 5).await {
    Ok(raw) => {
      check(raw.len() <= 5, "read_email_raw exceeded requested length")?;
    }
    Err(WorkerErr::EmailDenied(_)) => {}
    Err(err) => return Err(format!("unexpected read_email_raw error: {err}").into_boxed_str()),
  }

  match host.create_account(tenant_id, "user@example.invalid").await {
    Ok(account_id) => {
      check(account_id > 0, "create_account returned zero account_id")?;
    }
    Err(WorkerErr::EmailDenied(_)) => {}
    Err(err) => return Err(format!("unexpected create_account error: {err}").into_boxed_str()),
  }
  Ok(())
}

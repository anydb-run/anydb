//! Trait-only async conformance checks for `anydb_spi_worker` host capabilities.
//!
//! Allow-mode and reject-mode checks are strictly separated with fixed
//! pre-declared expectations so an always-deny stub fails every allow suite
//! and a permissive stub fails every reject suite.

use std::time::Duration;

use anydb_spi_obj::{PutCond, RangeSpec};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{OwnedDatum, TenantId};
use anydb_spi_worker::{
  EmailBinding, EmailBlobRef, FetchHost, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt, ObjOnlyIf,
  ObjPutOpt, OutboundEmailReq, SqlHost, SqlStmt, SqlTx, WorkerErr, WorkerMethod, WorkerReq,
};

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond { Ok(()) } else { Err(Box::from(msg)) }
}

/// Verifies allow-mode [`FetchHost::fetch`] succeeds with valid HTTP status and bounded payload.
pub async fn verify_fetch_host_allow<H: FetchHost>(host: &H) -> Result<(), Box<str>> {
  const MAX_RES_BYTE: usize = 4096;
  let req = WorkerReq {
    method: WorkerMethod::Get,
    url: Box::from("https://example.invalid/ping"),
    header_li: Vec::new(),
    body: Vec::new(),
  };
  let res = host
    .fetch(req, Duration::from_secs(1), MAX_RES_BYTE)
    .await
    .map_err(|err| format!("allow-mode fetch failed: {err}").into_boxed_str())?;
  check(
    (100..=599).contains(&res.status),
    "fetch response status outside 100..=599",
  )?;
  check(
    !res.body.is_empty() && res.body.len() <= MAX_RES_BYTE,
    "fetch response body must be non-empty and within max_res_byte",
  )?;
  Ok(())
}

/// Verifies reject-mode [`FetchHost::fetch`] denies egress with `EgressDenied` or `Timeout`.
pub async fn verify_fetch_host_reject<H: FetchHost>(host: &H) -> Result<(), Box<str>> {
  const MAX_RES_BYTE: usize = 4096;
  let req = WorkerReq {
    method: WorkerMethod::Get,
    url: Box::from("https://example.invalid/ping"),
    header_li: Vec::new(),
    body: Vec::new(),
  };
  match host.fetch(req, Duration::from_secs(1), MAX_RES_BYTE).await {
    Err(WorkerErr::EgressDenied(_) | WorkerErr::Timeout) => Ok(()),
    Ok(_) => Err(Box::from("reject-mode fetch unexpectedly succeeded")),
    Err(err) => Err(format!("unexpected reject-mode fetch error: {err}").into_boxed_str()),
  }
}

/// Verifies allow-mode [`ObjHost`] put/`IfAbsent`, head, conditional/ranged get, list, and delete_batch.
pub async fn verify_obj_host_allow<H: ObjHost>(host: &H) -> Result<(), Box<str>> {
  let key = "conf/worker/item1";
  let payload = b"worker-obj-payload";
  let put_opt = ObjPutOpt {
    cond: PutCond::if_absent(),
    content_type: Some(Box::from("application/octet-stream")),
    custom_meta: Vec::new(),
  };

  let meta = host
    .put(key, payload, put_opt.clone())
    .await
    .map_err(|e| format!("allow-mode obj put failed: {e}").into_boxed_str())?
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
  check(
    deleted == 1,
    "obj delete_batch must report 1 deleted object",
  )?;
  check(
    matches!(host.head(key).await, Ok(None)),
    "obj head after delete must return Ok(None)",
  )?;
  Ok(())
}

/// Verifies reject-mode [`ObjHost`] refuses every object operation with `WorkerErr::Obj`.
pub async fn verify_obj_host_reject<H: ObjHost>(host: &H) -> Result<(), Box<str>> {
  let key = "conf/worker/item1";
  let put_opt = ObjPutOpt {
    cond: PutCond::if_absent(),
    content_type: Some(Box::from("application/octet-stream")),
    custom_meta: Vec::new(),
  };
  check(
    matches!(
      host.put(key, b"payload", put_opt).await,
      Err(WorkerErr::Obj(_))
    ),
    "reject-mode ObjHost::put must return WorkerErr::Obj",
  )?;
  check(
    matches!(host.head(key).await, Err(WorkerErr::Obj(_))),
    "reject-mode ObjHost::head must return WorkerErr::Obj",
  )?;
  check(
    matches!(
      host.get(key, ObjGetOpt::default()).await,
      Err(WorkerErr::Obj(_))
    ),
    "reject-mode ObjHost::get must return WorkerErr::Obj",
  )?;
  check(
    matches!(host.delete_batch(&[key]).await, Err(WorkerErr::Obj(_))),
    "reject-mode ObjHost::delete_batch must return WorkerErr::Obj",
  )?;
  check(
    matches!(
      host.list(ObjListOpt::default()).await,
      Err(WorkerErr::Obj(_))
    ),
    "reject-mode ObjHost::list must return WorkerErr::Obj",
  )?;
  Ok(())
}

fn check_select_one_rows(row_li: &[Vec<OwnedDatum>], context: &str) -> Result<(), Box<str>> {
  let row = row_li
    .first()
    .ok_or_else(|| Box::from(format!("{context}: SELECT 1 returned zero rows")))?;
  check(
    row_li.len() == 1 && row.first() == Some(&OwnedDatum::Int8(1)),
    &format!("{context}: SELECT 1 must return single row with OwnedDatum::Int8(1)"),
  )
}

/// Verifies allow-mode [`SqlHost`] executes `SELECT 1` and returns non-empty expected values.
pub async fn verify_sql_host_allow<H: SqlHost>(host: &H) -> Result<(), Box<str>> {
  let stmt = SqlStmt::new("SELECT 1");
  let raw_li = host
    .query_raw(&stmt)
    .await
    .map_err(|e| format!("allow-mode query_raw failed: {e}").into_boxed_str())?;
  check_select_one_rows(&raw_li, "query_raw")?;

  let res = host
    .query_all(&stmt)
    .await
    .map_err(|e| format!("allow-mode query_all failed: {e}").into_boxed_str())?;
  check_select_one_rows(&res.row_li, "query_all")?;

  let _ = host
    .exec(&stmt)
    .await
    .map_err(|e| format!("allow-mode exec failed: {e}").into_boxed_str())?;

  let batch_res = host
    .batch(&[stmt.clone(), stmt.clone()])
    .await
    .map_err(|e| format!("allow-mode batch failed: {e}").into_boxed_str())?;
  check(batch_res.len() == 2, "sql batch result count mismatch")?;
  check_select_one_rows(&batch_res[0].row_li, "batch[0]")?;
  check_select_one_rows(&batch_res[1].row_li, "batch[1]")?;

  let mut tx = host
    .begin_tx()
    .await
    .map_err(|e| format!("allow-mode begin_tx failed: {e}").into_boxed_str())?;
  let tx_res = tx
    .query_all(&stmt)
    .await
    .map_err(|e| format!("allow-mode tx query_all failed: {e}").into_boxed_str())?;
  check_select_one_rows(&tx_res.row_li, "tx.query_all")?;
  tx.rollback()
    .await
    .map_err(|e| format!("allow-mode tx rollback failed: {e}").into_boxed_str())?;
  Ok(())
}

/// Verifies reject-mode [`SqlHost`] denies every SQL operation with `WorkerErr::Db`.
pub async fn verify_sql_host_reject<H: SqlHost>(host: &H) -> Result<(), Box<str>> {
  let stmt = SqlStmt::new("SELECT 1");
  check(
    matches!(host.query_raw(&stmt).await, Err(WorkerErr::Db(_))),
    "reject-mode SqlHost::query_raw must return WorkerErr::Db",
  )?;
  check(
    matches!(host.query_all(&stmt).await, Err(WorkerErr::Db(_))),
    "reject-mode SqlHost::query_all must return WorkerErr::Db",
  )?;
  check(
    matches!(host.exec(&stmt).await, Err(WorkerErr::Db(_))),
    "reject-mode SqlHost::exec must return WorkerErr::Db",
  )?;
  check(
    matches!(host.batch(&[stmt]).await, Err(WorkerErr::Db(_))),
    "reject-mode SqlHost::batch must return WorkerErr::Db",
  )?;
  check(
    matches!(host.begin_tx().await, Err(WorkerErr::Db(_))),
    "reject-mode SqlHost::begin_tx must return WorkerErr::Db",
  )?;
  Ok(())
}

/// Verifies allow-mode [`EmailBinding`] send, raw read, and account creation return valid outputs.
pub async fn verify_email_binding_allow<H: EmailBinding>(host: &H) -> Result<(), Box<str>> {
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

  let send_res = host
    .send_email("EMAIL", req, TriggerCtx::new(1))
    .await
    .map_err(|e| format!("allow-mode send_email failed: {e}").into_boxed_str())?;
  check(
    send_res.accepted >= 1 && send_res.message_id > 0,
    "allow-mode send_email must return accepted >= 1 and non-zero message_id",
  )?;

  let raw = host
    .read_email_raw(&blob, 0, 5)
    .await
    .map_err(|e| format!("allow-mode read_email_raw failed: {e}").into_boxed_str())?;
  check(
    !raw.is_empty() && raw.len() <= 5,
    "allow-mode read_email_raw must return 1..=5 bytes",
  )?;

  let account_id = host
    .create_account(tenant_id, "user@example.invalid")
    .await
    .map_err(|e| format!("allow-mode create_account failed: {e}").into_boxed_str())?;
  check(account_id > 0, "create_account returned zero account_id")?;
  Ok(())
}

/// Verifies reject-mode [`EmailBinding`] denies every operation with `WorkerErr::EmailDenied`.
pub async fn verify_email_binding_reject<H: EmailBinding>(host: &H) -> Result<(), Box<str>> {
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

  check(
    matches!(
      host.send_email("EMAIL", req, TriggerCtx::new(1)).await,
      Err(WorkerErr::EmailDenied(_))
    ),
    "reject-mode send_email must return WorkerErr::EmailDenied",
  )?;
  check(
    matches!(
      host.read_email_raw(&blob, 0, 5).await,
      Err(WorkerErr::EmailDenied(_))
    ),
    "reject-mode read_email_raw must return WorkerErr::EmailDenied",
  )?;
  check(
    matches!(
      host.create_account(tenant_id, "user@example.invalid").await,
      Err(WorkerErr::EmailDenied(_))
    ),
    "reject-mode create_account must return WorkerErr::EmailDenied",
  )?;
  Ok(())
}

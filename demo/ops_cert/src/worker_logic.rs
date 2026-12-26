//! Rust translation of the demo worker bundles executed through `WorkerEngine` / `WorkerHost`.

use std::time::Duration;

use anydb_spi_type::OwnedDatum;
use anydb_spi_worker::{
  HeaderItem, ObjHost, ObjPutOpt, ScheduledEvent, SqlHost, SqlRes, SqlStmt, WorkerErr, WorkerHost,
  WorkerMethod, WorkerReq, WorkerResult,
};
use serde::{Deserialize, de::IgnoredAny};

pub(crate) const JOB_TIMEOUT_SEC: i64 = 900;
const RENEW_BEFORE_SEC: i64 = 30 * 86400;
pub(crate) const MAX_RETRY: i64 = 3;

#[derive(Deserialize)]
struct AcmeOrderRes {
  order_url: String,
  finalize_url: String,
}

#[derive(Deserialize)]
struct AcmeFinalizeRes {
  cert_url: String,
}

#[derive(Deserialize)]
struct AcmeCertRes {
  crt_pem: String,
  key_pem: String,
  expire_ts: i64,
}

pub(crate) async fn sql_run<H: WorkerHost>(
  host: &H,
  sql: &str,
  param_li: Vec<OwnedDatum>,
) -> WorkerResult<SqlRes> {
  let stmt = SqlStmt::new(sql).with_param_li(param_li);
  let mut res_li = host.sql_binding("OPS")?.batch(&[stmt]).await?;
  res_li
    .pop()
    .ok_or_else(|| WorkerErr::Db(Box::from("empty sql result")))
}

pub(crate) async fn sql_all<H: WorkerHost>(
  host: &H,
  sql: &str,
  param_li: Vec<OwnedDatum>,
) -> WorkerResult<SqlRes> {
  let stmt = SqlStmt::new(sql).with_param_li(param_li);
  let mut res_li = host.sql_binding("OPS")?.batch(&[stmt]).await?;
  res_li
    .pop()
    .ok_or_else(|| WorkerErr::Db(Box::from("empty sql result")))
}

pub(crate) fn row_i64(row: &[OwnedDatum], idx: usize) -> Option<i64> {
  match row.get(idx) {
    Some(OwnedDatum::Int8(v)) => Some(*v),
    Some(OwnedDatum::Float8(v)) => Some(*v as i64),
    _ => None,
  }
}

pub(crate) fn row_text(row: &[OwnedDatum], idx: usize) -> Option<String> {
  match row.get(idx) {
    Some(OwnedDatum::Text(v)) => Some(v.as_ref().to_owned()),
    Some(OwnedDatum::Int8(v)) => Some(v.to_string()),
    _ => None,
  }
}

pub(crate) fn opt_text(opt: Option<&str>) -> OwnedDatum {
  match opt {
    Some(v) => OwnedDatum::Text(v.into()),
    None => OwnedDatum::Null,
  }
}

async fn acme_post<H: WorkerHost, T: for<'de> Deserialize<'de>>(
  host: &H,
  path: &str,
  body: Vec<u8>,
) -> WorkerResult<T> {
  let res = host
    .fetch(
      WorkerReq {
        method: WorkerMethod::Post,
        url: format!("https://acme.mock{path}").into_boxed_str(),
        header_li: vec![HeaderItem::new("content-type", "application/json")],
        body,
      },
      Duration::from_secs(10),
      1024 * 1024,
    )
    .await?;
  if res.status != 200 {
    return Err(WorkerErr::Engine(
      format!("acme {path} status={}", res.status).into(),
    ));
  }
  sonic_rs::from_slice(&res.body)
    .map_err(|e| WorkerErr::Engine(format!("acme decode {path}: {e}").into()))
}

pub(crate) struct JobWrite<'a> {
  domain_id: i64,
  state: i64,
  now_sec: i64,
  expire_sec: i64,
  retry: i64,
  order_url: Option<&'a str>,
  finalize_url: Option<&'a str>,
  cert_url: Option<&'a str>,
  err: Option<&'a str>,
}

async fn job_upsert<H: WorkerHost>(host: &H, job: JobWrite<'_>) -> WorkerResult<()> {
  sql_run(
    host,
    "INSERT INTO cert.job (domain_id, state, state_ts, expire_ts, retry, order_url, finalize_url, cert_url, err) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
    vec![
      OwnedDatum::Int8(job.domain_id),
      OwnedDatum::Int8(job.state),
      OwnedDatum::Int8(job.now_sec),
      OwnedDatum::Int8(job.expire_sec),
      OwnedDatum::Int8(job.retry),
      opt_text(job.order_url),
      opt_text(job.finalize_url),
      opt_text(job.cert_url),
      opt_text(job.err),
    ],
  )
  .await?;
  Ok(())
}

pub(crate) struct ErrLogWrite<'a> {
  pub(crate) module: &'a str,
  pub(crate) biz_key: &'a str,
  pub(crate) err_code: &'a str,
  pub(crate) err_msg: &'a str,
  pub(crate) retry: i64,
  pub(crate) now_sec: i64,
}

pub(crate) async fn err_log_insert<H: WorkerHost>(
  host: &H,
  log: ErrLogWrite<'_>,
) -> WorkerResult<()> {
  sql_run(
    host,
    "INSERT INTO ops.err_log (module, biz_key, err_code, err_msg, retry, occurred_ts) VALUES ($1, $2, $3, $4, $5, $6)",
    vec![
      OwnedDatum::Text(log.module.into()),
      OwnedDatum::Text(log.biz_key.into()),
      OwnedDatum::Text(log.err_code.into()),
      OwnedDatum::Text(log.err_msg.into()),
      OwnedDatum::Int8(log.retry),
      OwnedDatum::Int8(log.now_sec),
    ],
  )
  .await?;
  Ok(())
}

/// Runs the `ops/cert/scan` scheduled handler.
pub async fn cert_scan<H: WorkerHost>(host: &H, event: &ScheduledEvent) -> WorkerResult<()> {
  let now_sec = i64::try_from(event.scheduled_time_ms / 1000).unwrap_or(i64::MAX);
  sql_run(
    host,
    "UPDATE cert.job SET state = 1, state_ts = $1, expire_ts = $2 WHERE state = 9 AND expire_ts <= $1",
    vec![OwnedDatum::Int8(now_sec), OwnedDatum::Int8(now_sec + JOB_TIMEOUT_SEC)],
  )
  .await?;
  sql_run(
    host,
    "UPDATE cert.push_job SET state = 1, state_ts = $1, expire_ts = $2 WHERE state = 9 AND expire_ts <= $1",
    vec![OwnedDatum::Int8(now_sec), OwnedDatum::Int8(now_sec + JOB_TIMEOUT_SEC)],
  )
  .await?;

  let dom_li = sql_all(
    host,
    "SELECT id, domain, dns_provider, dns_cred_ref, active FROM cert.domain WHERE active = 1",
    Vec::new(),
  )
  .await?
  .row_li;
  let cert_li = sql_all(
    host,
    "SELECT domain_id, crt_pem, key_pem, expire_ts, update_ts FROM cert.cert",
    Vec::new(),
  )
  .await?
  .row_li;
  let job_li = sql_all(
    host,
    "SELECT domain_id, state, state_ts, expire_ts, retry, order_url, finalize_url, cert_url, err FROM cert.job",
    Vec::new(),
  )
  .await?
  .row_li;

  for dom in dom_li {
    let Some(dom_id) = row_i64(&dom, 0) else {
      continue;
    };
    let domain = row_text(&dom, 1).unwrap_or_default();
    let existing = job_li.iter().find(|row| row_i64(row, 0) == Some(dom_id));
    let exp = cert_li
      .iter()
      .find(|row| row_i64(row, 0) == Some(dom_id))
      .and_then(|row| row_i64(row, 3));
    if existing.is_none() && exp.is_some_and(|v| v > now_sec + RENEW_BEFORE_SEC) {
      continue;
    }

    let mut state = existing.and_then(|row| row_i64(row, 1)).unwrap_or(0);
    let mut retry = existing.and_then(|row| row_i64(row, 4)).unwrap_or(0);
    let mut order_url = existing.and_then(|row| row_text(row, 5));
    let mut finalize_url = existing.and_then(|row| row_text(row, 6));
    let mut cert_url = existing.and_then(|row| row_text(row, 7));
    if state == 9 {
      continue;
    }

    let flow: WorkerResult<()> = async {
      if state == 0 {
        let body = format!("{{\"domain\":\"{domain}\"}}").into_bytes();
        let order: AcmeOrderRes = acme_post(host, "/acme/order", body).await?;
        order_url = Some(order.order_url);
        finalize_url = Some(order.finalize_url);
        state = 1;
        job_upsert(
          host,
          JobWrite {
            domain_id: dom_id,
            state,
            now_sec,
            expire_sec: now_sec + JOB_TIMEOUT_SEC,
            retry,
            order_url: order_url.as_deref(),
            finalize_url: finalize_url.as_deref(),
            cert_url: None,
            err: None,
          },
        )
        .await?;
      }
      if state == 1 {
        let body = format!(
          "{{\"order_url\":\"{}\",\"domain\":\"{domain}\"}}",
          order_url.as_deref().unwrap_or("")
        )
        .into_bytes();
        let _challenge: IgnoredAny = acme_post(host, "/acme/challenge", body).await?;
        state = 2;
        job_upsert(
          host,
          JobWrite {
            domain_id: dom_id,
            state,
            now_sec,
            expire_sec: now_sec + JOB_TIMEOUT_SEC,
            retry,
            order_url: order_url.as_deref(),
            finalize_url: finalize_url.as_deref(),
            cert_url: None,
            err: None,
          },
        )
        .await?;
      }
      if state == 2 {
        let body = format!(
          "{{\"finalize_url\":\"{}\",\"domain\":\"{domain}\"}}",
          finalize_url.as_deref().unwrap_or("")
        )
        .into_bytes();
        let fin: AcmeFinalizeRes = acme_post(host, "/acme/finalize", body).await?;
        cert_url = Some(fin.cert_url);
        state = 3;
        job_upsert(
          host,
          JobWrite {
            domain_id: dom_id,
            state,
            now_sec,
            expire_sec: now_sec + JOB_TIMEOUT_SEC,
            retry,
            order_url: order_url.as_deref(),
            finalize_url: finalize_url.as_deref(),
            cert_url: cert_url.as_deref(),
            err: None,
          },
        )
        .await?;
      }
      if state == 3 {
        let body = format!(
          "{{\"cert_url\":\"{}\",\"domain\":\"{domain}\"}}",
          cert_url.as_deref().unwrap_or("")
        )
        .into_bytes();
        let dl: AcmeCertRes = acme_post(host, "/acme/cert", body).await?;
        host
          .obj_binding("CERTS")?
          .put(
            &format!("cert/{domain}.pem"),
            dl.crt_pem.as_bytes(),
            ObjPutOpt::default(),
          )
          .await?;
        sql_run(
          host,
          "INSERT INTO cert.cert (domain_id, crt_pem, key_pem, expire_ts, update_ts) VALUES ($1, $2, $3, $4, $5)",
          vec![
            OwnedDatum::Int8(dom_id),
            OwnedDatum::Text(dl.crt_pem.into_boxed_str()),
            OwnedDatum::Text(dl.key_pem.into_boxed_str()),
            OwnedDatum::Int8(dl.expire_ts),
            OwnedDatum::Int8(now_sec),
          ],
        )
        .await?;
        sql_run(
          host,
          "DELETE FROM cert.job WHERE domain_id = $1",
          vec![OwnedDatum::Int8(dom_id)],
        )
        .await?;
      }
      Ok(())
    }
    .await;

    if let Err(err) = flow {
      retry += 1;
      let msg = err.to_string();
      job_upsert(
        host,
        JobWrite {
          domain_id: dom_id,
          state: 9,
          now_sec,
          expire_sec: now_sec + 60,
          retry,
          order_url: order_url.as_deref(),
          finalize_url: finalize_url.as_deref(),
          cert_url: cert_url.as_deref(),
          err: Some(&msg),
        },
      )
      .await?;
      if retry >= MAX_RETRY {
        err_log_insert(
          host,
          ErrLogWrite {
            module: "cert.scan",
            biz_key: &domain,
            err_code: "ACME_ISSUE_FAILED",
            err_msg: &msg,
            retry,
            now_sec,
          },
        )
        .await?;
      }
    }
  }
  Ok(())
}

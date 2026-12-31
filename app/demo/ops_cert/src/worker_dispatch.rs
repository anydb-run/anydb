use std::time::Duration;

use anydb_spi_type::OwnedDatum;
use anydb_spi_worker::{
  HeaderItem, ObjGetOpt, ObjGetRes, ObjHost, SocketStream, TriggerEvent, TriggerOutcome, WorkerErr,
  WorkerHost, WorkerMethod, WorkerReq, WorkerResult,
};
use serde::{Deserialize, Serialize};

use crate::worker_logic::{
  ErrLogWrite, JOB_TIMEOUT_SEC, MAX_RETRY, err_log_insert, opt_text, row_i64, row_text, sql_all,
  sql_run,
};

#[derive(Deserialize)]
struct EventPayload {
  domain_id: Option<i64>,
  err_id: Option<i64>,
  now_sec: Option<i64>,
}

#[derive(Serialize)]
struct TcpPushPayload<'a> {
  domain: &'a str,
  pem_len: usize,
  crt_pem: &'a str,
}

#[derive(Serialize)]
struct AlertWebhookPayload<'a> {
  err_id: i64,
  module: &'a str,
  biz_key: &'a str,
  err_code: &'a str,
  err_msg: &'a str,
  retry: i64,
  occurred_ts: i64,
}

struct PushWrite<'a> {
  target_id: i64,
  domain_id: i64,
  cert_ts: i64,
  state: i64,
  now_sec: i64,
  expire_sec: i64,
  retry: i64,
  err: Option<&'a str>,
}

async fn push_upsert<H: WorkerHost>(host: &H, push: PushWrite<'_>) -> WorkerResult<()> {
  sql_run(
    host,
    "INSERT INTO cert.push_job (target_id, domain_id, cert_ts, state, state_ts, expire_ts, retry, err) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    vec![
      OwnedDatum::Int8(push.target_id),
      OwnedDatum::Int8(push.domain_id),
      OwnedDatum::Int8(push.cert_ts),
      OwnedDatum::Int8(push.state),
      OwnedDatum::Int8(push.now_sec),
      OwnedDatum::Int8(push.expire_sec),
      OwnedDatum::Int8(push.retry),
      opt_text(push.err),
    ],
  )
  .await?;
  Ok(())
}

async fn push_server_tcp<H: WorkerHost>(
  host: &H,
  endpoint: &str,
  domain: &str,
  crt_pem: &str,
) -> WorkerResult<()> {
  let (peer_host, port) = match endpoint.rsplit_once(':') {
    Some((host, raw_port)) => {
      let port = raw_port
        .parse::<u16>()
        .map_err(|_| WorkerErr::Engine(format!("invalid tcp endpoint port: {endpoint}").into()))?;
      (host, port)
    }
    None => (endpoint, 443),
  };
  if peer_host.is_empty() {
    return Err(WorkerErr::Engine(
      format!("empty tcp endpoint host: {endpoint}").into(),
    ));
  }
  let payload = sonic_rs::to_vec(&TcpPushPayload {
    domain,
    pem_len: crt_pem.len(),
    crt_pem,
  })
  .map_err(|e| WorkerErr::Engine(e.to_string().into()))?;
  let mut stream = host
    .connect_tls(peer_host, port, Duration::from_secs(10))
    .await?;
  stream.write_all(&payload, Duration::from_secs(10)).await?;
  let reply = stream.read(4096, Duration::from_secs(10)).await?;
  if !reply.starts_with(b"ACK:") {
    return Err(WorkerErr::Engine(
      format!("tcp bad ack: {}", String::from_utf8_lossy(&reply)).into(),
    ));
  }
  Ok(())
}

async fn aliyun_call<H: WorkerHost>(host: &H, path: &str, body: Vec<u8>) -> WorkerResult<()> {
  let res = host
    .fetch(
      WorkerReq {
        method: WorkerMethod::Post,
        url: format!("https://aliyun.mock{path}").into_boxed_str(),
        header_li: vec![
          HeaderItem::new("content-type", "application/json"),
          HeaderItem::new("x-acs-key-id", "mock-ak-id"),
          HeaderItem::new("x-acs-signature", "0".repeat(64)),
        ],
        body,
      },
      Duration::from_secs(10),
      1024 * 1024,
    )
    .await?;
  if res.status != 200 {
    return Err(WorkerErr::Engine(
      format!("aliyun {path} status={}", res.status).into(),
    ));
  }
  Ok(())
}

/// Runs one `ops/cert/dispatch` trigger event.
pub async fn cert_dispatch<H: WorkerHost>(
  host: &H,
  event: &TriggerEvent,
) -> WorkerResult<TriggerOutcome> {
  let payload: EventPayload = match sonic_rs::from_slice(&event.payload) {
    Ok(v) => v,
    Err(_) => {
      return Ok(TriggerOutcome::Reject {
        code: Box::from("BAD_EVENT"),
        msg: Box::from("invalid trigger payload"),
      });
    }
  };
  let Some(dom_id) = payload.domain_id else {
    return Ok(TriggerOutcome::Reject {
      code: Box::from("BAD_EVENT"),
      msg: Box::from("missing domain_id"),
    });
  };
  let now_sec = payload
    .now_sec
    .unwrap_or_else(|| i64::try_from(event.ts.physical_ms / 1000).unwrap_or(i64::MAX));
  let cert_li = sql_all(
    host,
    "SELECT domain_id, crt_pem, key_pem, expire_ts, update_ts FROM cert.cert WHERE domain_id = $1",
    vec![OwnedDatum::Int8(dom_id)],
  )
  .await?
  .row_li;
  let Some(cert_row) = cert_li.first() else {
    return Ok(TriggerOutcome::Reject {
      code: Box::from("NO_CERT"),
      msg: format!("cert missing for domain_id={dom_id}").into(),
    });
  };
  let crt_pem = row_text(cert_row, 1).unwrap_or_default();
  let key_pem = row_text(cert_row, 2).unwrap_or_default();
  let cert_ts = row_i64(cert_row, 4).unwrap_or(0);
  let dom_li = sql_all(
    host,
    "SELECT id, domain, dns_provider, dns_cred_ref, active FROM cert.domain WHERE active = 1",
    Vec::new(),
  )
  .await?
  .row_li;
  let domain = dom_li
    .iter()
    .find(|row| row_i64(row, 0) == Some(dom_id))
    .and_then(|row| row_text(row, 1))
    .unwrap_or_else(|| format!("dom-{dom_id}"));
  let final_pem = match host
    .obj_binding("CERTS")?
    .get(&format!("cert/{domain}.pem"), ObjGetOpt::default())
    .await?
  {
    ObjGetRes::Body(body) => String::from_utf8_lossy(&body.data).into_owned(),
    _ => crt_pem,
  };
  let target_li = sql_all(
    host,
    "SELECT id, domain_id, kind, endpoint, cred_ref, active FROM cert.target WHERE domain_id = $1 AND active = 1",
    vec![OwnedDatum::Int8(dom_id)],
  )
  .await?
  .row_li;

  let mut need_retry = false;
  let mut terminal = false;
  let mut last_err = String::new();
  for target in target_li {
    let Some(target_id) = row_i64(&target, 0) else {
      continue;
    };
    let kind = row_text(&target, 2).unwrap_or_default();
    let endpoint = row_text(&target, 3).unwrap_or_default();
    let p_row_li = sql_all(
      host,
      "SELECT target_id, domain_id, cert_ts, state, state_ts, expire_ts, retry, err FROM cert.push_job WHERE target_id = $1",
      vec![OwnedDatum::Int8(target_id)],
    )
    .await?
    .row_li;
    let p_row = p_row_li.first();
    let mut state = 1_i64;
    let mut retry = 0_i64;
    if let Some(row) = p_row {
      if row_i64(row, 2) == Some(cert_ts) {
        state = row_i64(row, 3).unwrap_or(1);
        retry = row_i64(row, 6).unwrap_or(0);
        if state == 3 {
          continue;
        }
        if state == 9 {
          state = 1;
        }
      } else {
        push_upsert(
          host,
          PushWrite {
            target_id,
            domain_id: dom_id,
            cert_ts,
            state: 1,
            now_sec,
            expire_sec: now_sec + JOB_TIMEOUT_SEC,
            retry: 0,
            err: None,
          },
        )
        .await?;
      }
    } else {
      push_upsert(
        host,
        PushWrite {
          target_id,
          domain_id: dom_id,
          cert_ts,
          state: 1,
          now_sec,
          expire_sec: now_sec + JOB_TIMEOUT_SEC,
          retry: 0,
          err: None,
        },
      )
      .await?;
    }

    let attempt: WorkerResult<()> = async {
      if kind == "server_tcp" {
        push_server_tcp(host, &endpoint, &domain, &final_pem).await?;
        push_upsert(
          host,
          PushWrite {
            target_id,
            domain_id: dom_id,
            cert_ts,
            state: 3,
            now_sec,
            expire_sec: now_sec + JOB_TIMEOUT_SEC,
            retry,
            err: None,
          },
        )
        .await?;
      } else if kind == "aliyun_oss_cdn" {
        if state == 1 {
          let body = format!(
            "{{\"endpoint\":\"{endpoint}\",\"domain\":\"{domain}\",\"crt_len\":{},\"key_len\":{}}}",
            final_pem.len(),
            key_pem.len()
          );
          aliyun_call(host, "/aliyun/cdn/bind", body.into_bytes()).await?;
          state = 2;
          push_upsert(
            host,
            PushWrite {
              target_id,
              domain_id: dom_id,
              cert_ts,
              state: 2,
              now_sec,
              expire_sec: now_sec + JOB_TIMEOUT_SEC,
              retry,
              err: None,
            },
          )
          .await?;
        }
        if state == 2 {
          let body = format!(
            "{{\"endpoint\":\"{endpoint}\",\"domain\":\"{domain}\",\"cert_ts\":{cert_ts}}}"
          );
          aliyun_call(host, "/aliyun/cdn/clean", body.into_bytes()).await?;
          push_upsert(
            host,
            PushWrite {
              target_id,
              domain_id: dom_id,
              cert_ts,
              state: 3,
              now_sec,
              expire_sec: now_sec + JOB_TIMEOUT_SEC,
              retry,
              err: None,
            },
          )
          .await?;
        }
      }
      Ok(())
    }
    .await;
    if let Err(err) = attempt {
      retry += 1;
      let msg = err.to_string();
      last_err = msg.clone();
      push_upsert(
        host,
        PushWrite {
          target_id,
          domain_id: dom_id,
          cert_ts,
          state: 9,
          now_sec,
          expire_sec: now_sec + 60,
          retry,
          err: Some(&msg),
        },
      )
      .await?;
      if retry >= MAX_RETRY {
        terminal = true;
        let err_code = if kind == "server_tcp" {
          "TCP_PUSH_FAILED"
        } else {
          "ALIYUN_API_FAILED"
        };
        let biz_key = format!("{domain}:{endpoint}");
        err_log_insert(
          host,
          ErrLogWrite {
            module: "cert.dispatch",
            biz_key: &biz_key,
            err_code,
            err_msg: &msg,
            retry,
            now_sec,
          },
        )
        .await?;
      } else {
        need_retry = true;
      }
    }
  }
  if need_retry {
    return Ok(TriggerOutcome::Retry {
      code: Box::from("PUSH_FAILED"),
      msg: last_err.into_boxed_str(),
    });
  }
  if terminal {
    return Ok(TriggerOutcome::Reject {
      code: Box::from("PUSH_EXHAUSTED"),
      msg: last_err.into_boxed_str(),
    });
  }
  Ok(TriggerOutcome::Ack)
}

/// Runs one `ops/alert/notify` trigger event.
pub async fn alert_notify<H: WorkerHost>(
  host: &H,
  event: &TriggerEvent,
) -> WorkerResult<TriggerOutcome> {
  let payload: EventPayload = match sonic_rs::from_slice(&event.payload) {
    Ok(v) => v,
    Err(_) => {
      return Ok(TriggerOutcome::Reject {
        code: Box::from("BAD_EVENT"),
        msg: Box::from("invalid trigger payload"),
      });
    }
  };
  let Some(err_id) = payload.err_id else {
    return Ok(TriggerOutcome::Reject {
      code: Box::from("BAD_EVENT"),
      msg: Box::from("missing err_id"),
    });
  };
  let row_li = sql_all(
    host,
    "SELECT id, module, biz_key, err_code, err_msg, retry, occurred_ts, alert_sent FROM ops.err_log WHERE id = $1",
    vec![OwnedDatum::Int8(err_id)],
  )
  .await?
  .row_li;
  let Some(row) = row_li.first() else {
    return Ok(TriggerOutcome::Ack);
  };
  if row_i64(row, 7) == Some(1) {
    return Ok(TriggerOutcome::Ack);
  }
  let module = row_text(row, 1).unwrap_or_default();
  let biz_key = row_text(row, 2).unwrap_or_default();
  let err_code = row_text(row, 3).unwrap_or_default();
  let err_msg = row_text(row, 4).unwrap_or_default();
  let retry = row_i64(row, 5).unwrap_or(0);
  let occurred_ts = row_i64(row, 6).unwrap_or(0);
  let body = sonic_rs::to_vec(&AlertWebhookPayload {
    err_id,
    module: &module,
    biz_key: &biz_key,
    err_code: &err_code,
    err_msg: &err_msg,
    retry,
    occurred_ts,
  })
  .map_err(|e| WorkerErr::Engine(e.to_string().into()))?;
  let res = host
    .fetch(
      WorkerReq {
        method: WorkerMethod::Post,
        url: Box::from("https://alert.mock/webhook/alert"),
        header_li: vec![HeaderItem::new("content-type", "application/json")],
        body,
      },
      Duration::from_secs(10),
      1024 * 1024,
    )
    .await?;
  if res.status != 200 {
    return Ok(TriggerOutcome::Retry {
      code: format!("WEBHOOK_HTTP_{}", res.status).into_boxed_str(),
      msg: Box::from("webhook failed"),
    });
  }
  sql_run(
    host,
    "UPDATE ops.err_log SET alert_sent = 1 WHERE id = $1",
    vec![OwnedDatum::Int8(err_id)],
  )
  .await?;
  Ok(TriggerOutcome::Ack)
}

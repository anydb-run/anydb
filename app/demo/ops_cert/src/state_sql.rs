//! In-process D1-style SQL execution helpers for [`crate::state::OpsDbState`].

use anydb_spi_type::OwnedDatum;
use anydb_spi_worker::{SqlMeta, SqlRes, SqlStmt, WorkerErr, WorkerResult};

use crate::state::{
  CertJobRow, CertJobState, CertRow, ErrLogRow, OpsDbState, PushJobRow, PushJobState, StageReq,
};

impl OpsDbState {
  /// Executes one parameterized D1-style SQL statement without PG TCP.
  pub fn exec_sql(&self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    let sql = norm_sql(&stmt.sql);
    let p = &stmt.param_li;

    if sql.starts_with("SELECT ID, DOMAIN, DNS_PROVIDER, DNS_CRED_REF, ACTIVE FROM CERT.DOMAIN") {
      let t = self.tables.borrow();
      let row_li = t
        .domain_map
        .values()
        .filter(|d| d.active == 1)
        .map(|d| {
          vec![
            OwnedDatum::Int8(d.id),
            OwnedDatum::Text(d.domain.as_str().into()),
            OwnedDatum::Text(d.dns_provider.as_str().into()),
            OwnedDatum::Text(d.dns_cred_ref.as_str().into()),
            OwnedDatum::Int8(d.active),
          ]
        })
        .collect();
      return Ok(res_rows(
        &["id", "domain", "dns_provider", "dns_cred_ref", "active"],
        row_li,
      ));
    }

    if sql.starts_with("SELECT DOMAIN_ID, CRT_PEM, KEY_PEM, EXPIRE_TS, UPDATE_TS FROM CERT.CERT") {
      let t = self.tables.borrow();
      let filter_id = p.first().and_then(val_i64);
      let row_li = t
        .cert_map
        .values()
        .filter(|c| filter_id.is_none_or(|id| c.domain_id == id))
        .map(|c| {
          vec![
            OwnedDatum::Int8(c.domain_id),
            OwnedDatum::Text(c.crt_pem.as_str().into()),
            OwnedDatum::Text(c.key_pem.as_str().into()),
            OwnedDatum::Int8(c.expire_ts),
            OwnedDatum::Int8(c.update_ts),
          ]
        })
        .collect();
      return Ok(res_rows(
        &["domain_id", "crt_pem", "key_pem", "expire_ts", "update_ts"],
        row_li,
      ));
    }

    if sql.starts_with("INSERT INTO CERT.CERT") {
      let domain_id = req_i64(p, 0)?;
      let crt_pem = req_str(p, 1)?;
      let key_pem = req_str(p, 2)?;
      let expire_ts = req_i64(p, 3)?;
      let update_ts = req_i64(p, 4)?;
      self.tables.borrow_mut().cert_map.insert(
        domain_id,
        CertRow {
          domain_id,
          crt_pem,
          key_pem,
          expire_ts,
          update_ts,
        },
      );
      self.stage_trigger(StageReq {
        target_path: "/ops/cert/dispatch",
        source_path: "cert.cert",
        event_kind: "INSERT",
        payload_json: &format!("{{\"domain_id\":{domain_id},\"update_ts\":{update_ts}}}"),
        is_alert_rule: false,
        max_retry: 3,
      })?;
      return Ok(res_changes(1, Some(domain_id)));
    }

    if sql.starts_with("SELECT DOMAIN_ID, STATE, STATE_TS, EXPIRE_TS, RETRY, ORDER_URL") {
      let t = self.tables.borrow();
      let row_li = t
        .job_map
        .values()
        .map(|j| {
          vec![
            OwnedDatum::Int8(j.domain_id),
            OwnedDatum::Int8(j.state),
            OwnedDatum::Int8(j.state_ts),
            OwnedDatum::Int8(j.expire_ts),
            OwnedDatum::Int8(j.retry),
            opt_text(&j.order_url),
            opt_text(&j.finalize_url),
            opt_text(&j.cert_url),
            opt_text(&j.err),
          ]
        })
        .collect();
      return Ok(res_rows(
        &[
          "domain_id",
          "state",
          "state_ts",
          "expire_ts",
          "retry",
          "order_url",
          "finalize_url",
          "cert_url",
          "err",
        ],
        row_li,
      ));
    }

    if sql.starts_with("INSERT INTO CERT.JOB") {
      let domain_id = req_i64(p, 0)?;
      let row = CertJobRow {
        domain_id,
        state: req_i64(p, 1)?,
        state_ts: req_i64(p, 2)?,
        expire_ts: req_i64(p, 3)?,
        retry: req_i64(p, 4)?,
        order_url: opt_str(p, 5),
        finalize_url: opt_str(p, 6),
        cert_url: opt_str(p, 7),
        err: opt_str(p, 8),
      };
      self.tables.borrow_mut().job_map.insert(domain_id, row);
      return Ok(res_changes(1, Some(domain_id)));
    }

    if sql.starts_with("DELETE FROM CERT.JOB WHERE DOMAIN_ID") {
      let domain_id = req_i64(p, 0)?;
      let removed = u64::from(
        self
          .tables
          .borrow_mut()
          .job_map
          .remove(&domain_id)
          .is_some(),
      );
      return Ok(res_changes(removed, None));
    }

    if sql.starts_with("UPDATE CERT.JOB SET STATE = 1") {
      let now_sec = req_i64(p, 0)?;
      let next_exp = req_i64(p, 1)?;
      let mut t = self.tables.borrow_mut();
      let mut cnt = 0_u64;
      for job in t.job_map.values_mut() {
        if job.state == CertJobState::Backoff as i64 && job.expire_ts <= now_sec {
          job.state = CertJobState::DnsReady as i64;
          job.state_ts = now_sec;
          job.expire_ts = next_exp;
          cnt += 1;
        }
      }
      return Ok(res_changes(cnt, None));
    }

    if sql.starts_with("SELECT ID, DOMAIN_ID, KIND, ENDPOINT, CRED_REF, ACTIVE FROM CERT.TARGET") {
      let t = self.tables.borrow();
      let filter_dom = if sql.contains("WHERE DOMAIN_ID") {
        p.first().and_then(val_i64)
      } else {
        None
      };
      let filter_id = if sql.contains("WHERE ID") {
        p.first().and_then(val_i64)
      } else {
        None
      };
      let row_li = t
        .target_map
        .values()
        .filter(|r| r.active == 1)
        .filter(|r| filter_dom.is_none_or(|d| r.domain_id == d))
        .filter(|r| filter_id.is_none_or(|id| r.id == id))
        .map(|r| {
          vec![
            OwnedDatum::Int8(r.id),
            OwnedDatum::Int8(r.domain_id),
            OwnedDatum::Text(r.kind.as_str().into()),
            OwnedDatum::Text(r.endpoint.as_str().into()),
            OwnedDatum::Text(r.cred_ref.as_str().into()),
            OwnedDatum::Int8(r.active),
          ]
        })
        .collect();
      return Ok(res_rows(
        &["id", "domain_id", "kind", "endpoint", "cred_ref", "active"],
        row_li,
      ));
    }

    if sql.starts_with("SELECT TARGET_ID, DOMAIN_ID, CERT_TS, STATE") {
      let t = self.tables.borrow();
      let filter_tid = if sql.contains("WHERE TARGET_ID") {
        p.first().and_then(val_i64)
      } else {
        None
      };
      let row_li = t
        .push_job_map
        .values()
        .filter(|j| filter_tid.is_none_or(|id| j.target_id == id))
        .map(|j| {
          vec![
            OwnedDatum::Int8(j.target_id),
            OwnedDatum::Int8(j.domain_id),
            OwnedDatum::Int8(j.cert_ts),
            OwnedDatum::Int8(j.state),
            OwnedDatum::Int8(j.state_ts),
            OwnedDatum::Int8(j.expire_ts),
            OwnedDatum::Int8(j.retry),
            opt_text(&j.err),
          ]
        })
        .collect();
      return Ok(res_rows(
        &[
          "target_id",
          "domain_id",
          "cert_ts",
          "state",
          "state_ts",
          "expire_ts",
          "retry",
          "err",
        ],
        row_li,
      ));
    }

    if sql.starts_with("INSERT INTO CERT.PUSH_JOB") {
      let target_id = req_i64(p, 0)?;
      let row = PushJobRow {
        target_id,
        domain_id: req_i64(p, 1)?,
        cert_ts: req_i64(p, 2)?,
        state: req_i64(p, 3)?,
        state_ts: req_i64(p, 4)?,
        expire_ts: req_i64(p, 5)?,
        retry: req_i64(p, 6)?,
        err: opt_str(p, 7),
      };
      self.tables.borrow_mut().push_job_map.insert(target_id, row);
      return Ok(res_changes(1, Some(target_id)));
    }

    if sql.starts_with("UPDATE CERT.PUSH_JOB SET STATE = 1") {
      let now_sec = req_i64(p, 0)?;
      let next_exp = req_i64(p, 1)?;
      let mut t = self.tables.borrow_mut();
      let mut cnt = 0_u64;
      for job in t.push_job_map.values_mut() {
        if job.state == PushJobState::Backoff as i64 && job.expire_ts <= now_sec {
          job.state = PushJobState::Bind as i64;
          job.state_ts = now_sec;
          job.expire_ts = next_exp;
          cnt += 1;
        }
      }
      return Ok(res_changes(cnt, None));
    }

    if sql.starts_with("INSERT INTO OPS.ERR_LOG") {
      let id = {
        let mut t = self.tables.borrow_mut();
        t.next_err_id += 1;
        let id = t.next_err_id;
        t.err_log_map.insert(
          id,
          ErrLogRow {
            id,
            module: req_str(p, 0)?,
            biz_key: req_str(p, 1)?,
            err_code: req_str(p, 2)?,
            err_msg: req_str(p, 3)?,
            retry: req_i64(p, 4)?,
            occurred_ts: req_i64(p, 5)?,
            alert_sent: 0,
          },
        );
        id
      };
      // Mirrors `trg_err_alert` AFTER INSERT trigger on `ops.err_log`.
      self.stage_trigger(StageReq {
        target_path: "/ops/alert/notify",
        source_path: "ops.err_log",
        event_kind: "INSERT",
        payload_json: &format!("{{\"err_id\":{id}}}"),
        is_alert_rule: true,
        max_retry: 2,
      })?;
      return Ok(res_changes(1, Some(id)));
    }

    if sql.starts_with("SELECT ID, MODULE, BIZ_KEY, ERR_CODE, ERR_MSG, RETRY, OCCURRED_TS, ALERT_SENT FROM OPS.ERR_LOG") {
      let t = self.tables.borrow();
      let filter_id = if sql.contains("WHERE ID") {
        p.first().and_then(val_i64)
      } else {
        None
      };
      let only_unsent = sql.contains("ALERT_SENT = 0");
      let row_li = t
        .err_log_map
        .values()
        .filter(|e| !only_unsent || e.alert_sent == 0)
        .filter(|e| filter_id.is_none_or(|id| e.id == id))
        .map(|e| {
          vec![
            OwnedDatum::Int8(e.id),
            OwnedDatum::Text(e.module.as_str().into()),
            OwnedDatum::Text(e.biz_key.as_str().into()),
            OwnedDatum::Text(e.err_code.as_str().into()),
            OwnedDatum::Text(e.err_msg.as_str().into()),
            OwnedDatum::Int8(e.retry),
            OwnedDatum::Int8(e.occurred_ts),
            OwnedDatum::Int8(e.alert_sent),
          ]
        })
        .collect();
      return Ok(res_rows(
        &[
          "id",
          "module",
          "biz_key",
          "err_code",
          "err_msg",
          "retry",
          "occurred_ts",
          "alert_sent",
        ],
        row_li,
      ));
    }

    if sql.starts_with("UPDATE OPS.ERR_LOG SET ALERT_SENT = 1") {
      let id = req_i64(p, 0)?;
      let mut t = self.tables.borrow_mut();
      if let Some(row) = t.err_log_map.get_mut(&id) {
        row.alert_sent = 1;
        return Ok(res_changes(1, Some(id)));
      }
      return Ok(res_changes(0, None));
    }

    Err(WorkerErr::Db(
      format!("unsupported demo SQL: {}", stmt.sql).into(),
    ))
  }
}

fn norm_sql(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len());
  let mut prev_ws = true;
  for ch in raw.chars() {
    if ch.is_whitespace() {
      if !prev_ws {
        out.push(' ');
        prev_ws = true;
      }
    } else {
      for up in ch.to_uppercase() {
        out.push(up);
      }
      prev_ws = false;
    }
  }
  out.trim().to_owned()
}

fn val_i64(v: &OwnedDatum) -> Option<i64> {
  match v {
    OwnedDatum::Int8(n) => Some(*n),
    OwnedDatum::Float8(n) => Some(*n as i64),
    _ => None,
  }
}

fn req_i64(p: &[OwnedDatum], idx: usize) -> WorkerResult<i64> {
  p.get(idx)
    .and_then(val_i64)
    .ok_or_else(|| WorkerErr::Db(format!("missing i64 param at {idx}").into()))
}

fn req_str(p: &[OwnedDatum], idx: usize) -> WorkerResult<String> {
  match p.get(idx) {
    Some(OwnedDatum::Text(s)) => Ok(s.as_ref().to_owned()),
    Some(OwnedDatum::Int8(n)) => Ok(n.to_string()),
    _ => Err(WorkerErr::Db(format!("missing text param at {idx}").into())),
  }
}

fn opt_str(p: &[OwnedDatum], idx: usize) -> Option<String> {
  match p.get(idx) {
    Some(OwnedDatum::Text(s)) => Some(s.as_ref().to_owned()),
    _ => None,
  }
}

fn opt_text(s: &Option<String>) -> OwnedDatum {
  match s {
    Some(val) => OwnedDatum::Text(val.as_str().into()),
    None => OwnedDatum::Null,
  }
}

fn res_rows(col_li: &[&str], row_li: Vec<Vec<OwnedDatum>>) -> SqlRes {
  SqlRes {
    col_li: col_li.iter().map(|c| Box::from(*c)).collect(),
    row_li,
    meta: SqlMeta::default(),
  }
}

fn res_changes(changes: u64, last_row_id: Option<i64>) -> SqlRes {
  SqlRes {
    col_li: Vec::new(),
    row_li: Vec::new(),
    meta: SqlMeta {
      changes,
      last_row_id,
      duration_us: 1,
    },
  }
}

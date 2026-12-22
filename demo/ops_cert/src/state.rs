//! Typed certificate state tables, D1-style in-process SQL executor, and trigger outbox staging.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  rc::Rc,
};

use anydb_spi_tenant::{EngineId, TenantId};
use anydb_spi_worker::{
  FnPath, SqlMeta, SqlRes, SqlRow, SqlStmt, SqlVal, TriggerEvent, WorkerErr,
  WorkerResult,
};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hlc_clock::HlcTs;

use crate::mem_kv::MemKvStore;

/// Certificate issuance job state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i64)]
pub enum CertJobState {
  /// DNS TXT record ready and awaiting propagation check.
  DnsReady = 1,
  /// ACME challenge triggered and polling order status.
  Challenging = 2,
  /// CSR submitted and awaiting certificate finalization.
  Finalizing = 3,
  /// Certificate issued and stored in `cert.cert` + object storage.
  Issued = 4,
  /// Failed attempt waiting for backoff expiry before retry.
  Backoff = 9,
}

impl CertJobState {
  /// Parses a numeric state code stored in `cert.job.state`.
  pub const fn from_i64(val: i64) -> Option<Self> {
    match val {
      1 => Some(Self::DnsReady),
      2 => Some(Self::Challenging),
      3 => Some(Self::Finalizing),
      4 => Some(Self::Issued),
      9 => Some(Self::Backoff),
      _ => None,
    }
  }
}

/// Push delivery job state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i64)]
pub enum PushJobState {
  /// Waiting to push certificate to server or bind on Aliyun OSS/CDN.
  Bind = 1,
  /// Waiting to refresh CDN caches / clean stale versions.
  Clean = 2,
  /// Delivery completed cleanly.
  Done = 3,
  /// Failed attempt waiting for backoff expiry.
  Backoff = 9,
}

impl PushJobState {
  /// Parses a numeric state code stored in `cert.push_job.state`.
  pub const fn from_i64(val: i64) -> Option<Self> {
    match val {
      1 => Some(Self::Bind),
      2 => Some(Self::Clean),
      3 => Some(Self::Done),
      9 => Some(Self::Backoff),
      _ => None,
    }
  }
}

/// Deployment target backend kind in `cert.target`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetKind {
  /// Direct TCP/TLS push via `cloudflare:sockets::connect`.
  ServerTcp,
  /// Aliyun OSS/CDN signed HTTPS API via `fetch`.
  AliyunOssCdn,
}

impl TargetKind {
  /// Returns the SQL string representation.
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::ServerTcp => "server_tcp",
      Self::AliyunOssCdn => "aliyun_oss_cdn",
    }
  }
}

/// Row in `cert.domain`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainRow {
  /// Primary key.
  pub id: i64,
  /// Domain name.
  pub domain: String,
  /// DNS provider identifier.
  pub dns_provider: String,
  /// Secret reference key (never raw credentials).
  pub dns_cred_ref: String,
  /// `1` when enabled, `0` when paused.
  pub active: i64,
}

/// Row in `cert.cert`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertRow {
  /// Owning domain id.
  pub domain_id: i64,
  /// Certificate PEM chain.
  pub crt_pem: String,
  /// Private key PEM.
  pub key_pem: String,
  /// Expiry Unix timestamp in seconds.
  pub expire_ts: i64,
  /// Last update Unix timestamp in seconds.
  pub update_ts: i64,
}

/// Row in `cert.job`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertJobRow {
  /// Owning domain id.
  pub domain_id: i64,
  /// Current issuance state.
  pub state: i64,
  /// State transition timestamp in seconds.
  pub state_ts: i64,
  /// Timeout or backoff expiry timestamp in seconds.
  pub expire_ts: i64,
  /// Retry counter.
  pub retry: i64,
  /// Mock/real ACME order URL.
  pub order_url: Option<String>,
  /// Mock/real ACME finalize URL.
  pub finalize_url: Option<String>,
  /// Mock/real ACME certificate download URL.
  pub cert_url: Option<String>,
  /// Last error summary.
  pub err: Option<String>,
}

/// Row in `cert.target`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetRow {
  /// Primary key.
  pub id: i64,
  /// Owning domain id.
  pub domain_id: i64,
  /// Target kind (`server_tcp` or `aliyun_oss_cdn`).
  pub kind: String,
  /// Target host:port or CDN domain identifier.
  pub endpoint: String,
  /// Secret reference key.
  pub cred_ref: String,
  /// `1` when enabled.
  pub active: i64,
}

/// Row in `cert.push_job`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushJobRow {
  /// Owning target id.
  pub target_id: i64,
  /// Owning domain id.
  pub domain_id: i64,
  /// `cert.cert.update_ts` version being pushed.
  pub cert_ts: i64,
  /// Current push state.
  pub state: i64,
  /// State transition timestamp in seconds.
  pub state_ts: i64,
  /// Timeout or backoff expiry timestamp in seconds.
  pub expire_ts: i64,
  /// Retry counter.
  pub retry: i64,
  /// Last error summary.
  pub err: Option<String>,
}

/// Row in `ops.err_log`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrLogRow {
  /// Primary key.
  pub id: i64,
  /// Originating module name.
  pub module: String,
  /// Business correlation key.
  pub biz_key: String,
  /// Machine-readable error code.
  pub err_code: String,
  /// Human-readable error summary.
  pub err_msg: String,
  /// Final retry count.
  pub retry: i64,
  /// Timestamp in seconds when recorded.
  pub occurred_ts: i64,
  /// `1` after `/ops/alert/notify` delivers the alert webhook.
  pub alert_sent: i64,
}

struct StageReq<'a> {
  target_path: &'a str,
  source_path: &'a str,
  event_kind: &'a str,
  payload_json: &'a str,
  is_alert_rule: bool,
  max_retry: u32,
}

#[derive(Default)]
struct Tables {
  next_domain_id: i64,
  next_target_id: i64,
  next_err_id: i64,
  domain_map: BTreeMap<i64, DomainRow>,
  cert_map: BTreeMap<i64, CertRow>,
  job_map: BTreeMap<i64, CertJobRow>,
  target_map: BTreeMap<i64, TargetRow>,
  push_job_map: BTreeMap<i64, PushJobRow>,
  err_log_map: BTreeMap<i64, ErrLogRow>,
}

/// Single-threaded `!Send` relational state store exposing D1-style SQL execution.
#[derive(Clone)]
pub struct OpsDbState {
  tenant_id: u64,
  kv: MemKvStore,
  outbox: KvTriggerOutbox<MemKvStore>,
  tables: Rc<RefCell<Tables>>,
  next_event_id: Rc<Cell<u64>>,
  now_ms: Rc<Cell<u64>>,
}

impl OpsDbState {
  /// Constructs an empty state store wired to `outbox` on `kv`.
  pub fn new(tenant_id: u64, kv: MemKvStore, outbox: KvTriggerOutbox<MemKvStore>) -> Self {
    Self {
      tenant_id,
      kv,
      outbox,
      tables: Rc::new(RefCell::new(Tables::default())),
      next_event_id: Rc::new(Cell::new(1)),
      now_ms: Rc::new(Cell::new(1_700_000_000_000)),
    }
  }

  /// Updates the simulated wall-clock millisecond timestamp used for trigger scheduling.
  pub fn set_now_ms(&self, now_ms: u64) {
    self.now_ms.set(now_ms);
  }

  /// Inserts a domain row and returns its assigned id.
  pub fn add_domain(&self, domain: &str, dns_provider: &str, dns_cred_ref: &str) -> i64 {
    let mut t = self.tables.borrow_mut();
    t.next_domain_id += 1;
    let id = t.next_domain_id;
    t.domain_map.insert(
      id,
      DomainRow {
        id,
        domain: domain.to_owned(),
        dns_provider: dns_provider.to_owned(),
        dns_cred_ref: dns_cred_ref.to_owned(),
        active: 1,
      },
    );
    id
  }

  /// Inserts an active push target row and stages `/ops/cert/dispatch` if a cert exists.
  pub fn add_target(
    &self,
    domain_id: i64,
    kind: TargetKind,
    endpoint: &str,
    cred_ref: &str,
  ) -> WorkerResult<i64> {
    let has_cert = {
      let mut t = self.tables.borrow_mut();
      t.next_target_id += 1;
      let id = t.next_target_id;
      t.target_map.insert(
        id,
        TargetRow {
          id,
          domain_id,
          kind: kind.as_str().to_owned(),
          endpoint: endpoint.to_owned(),
          cred_ref: cred_ref.to_owned(),
          active: 1,
        },
      );
      t.cert_map.get(&domain_id).map(|c| c.update_ts)
    };
    if let Some(update_ts) = has_cert {
      self.stage_trigger(StageReq {
        target_path: "/ops/cert/dispatch",
        source_path: "cert.target",
        event_kind: "INSERT",
        payload_json: &format!("{{\"domain_id\":{domain_id},\"update_ts\":{update_ts}}}"),
        is_alert_rule: false,
        max_retry: 3,
      })?;
    }
    Ok(self.tables.borrow().next_target_id)
  }

  /// Returns a snapshot of `cert.cert`.
  pub fn cert_li(&self) -> Vec<CertRow> {
    self.tables.borrow().cert_map.values().cloned().collect()
  }

  /// Returns a snapshot of `cert.job`.
  pub fn job_li(&self) -> Vec<CertJobRow> {
    self.tables.borrow().job_map.values().cloned().collect()
  }

  /// Returns a snapshot of `cert.push_job`.
  pub fn push_job_li(&self) -> Vec<PushJobRow> {
    self
      .tables
      .borrow()
      .push_job_map
      .values()
      .cloned()
      .collect()
  }

  /// Returns a snapshot of `ops.err_log`.
  pub fn err_log_li(&self) -> Vec<ErrLogRow> {
    self.tables.borrow().err_log_map.values().cloned().collect()
  }

  fn stage_trigger(&self, req: StageReq<'_>) -> WorkerResult<()> {
    let event_id = self.next_event_id.get();
    self.next_event_id.set(event_id + 1);
    let now_ms = self.now_ms.get();
    let target = FnPath::parse_single(
      TenantId::new(self.tenant_id).unwrap_or(TenantId::ROOT),
      req.target_path,
      None,
    )?;
    let item = OutboxItem {
      event: TriggerEvent {
        event_id,
        source: EngineId::PG,
        origin_tenant_id: TenantId::ROOT,
        runner_tenant_id: TenantId::ROOT,
        trace_id: 1,
        hop_depth: 0,
        truncated: false,
        locator: None,
        source_path: Box::from(req.source_path),
        event_kind: Box::from(req.event_kind),
        ts: HlcTs::new(now_ms, 0),
        attempt: 1,
        payload: req.payload_json.as_bytes().to_vec(),
      },
      tenant_id: self.tenant_id,
      target_path: target,
      is_alert_rule: req.is_alert_rule,
      next_attempt_ms: now_ms,
      max_retry: req.max_retry,
      base_backoff_ms: 1_000,
    };
    let mut txn = self.kv.begin_sync();
    self
      .outbox
      .enqueue_in_txn(&mut txn, &item)
      .map_err(|e| WorkerErr::Db(e.to_string().into()))?;
    txn
      .commit_sync()
      .map(|_| ())
      .map_err(|e| WorkerErr::Db(e.to_string().into()))
  }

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
            SqlVal::I64(d.id),
            SqlVal::Text(d.domain.as_str().into()),
            SqlVal::Text(d.dns_provider.as_str().into()),
            SqlVal::Text(d.dns_cred_ref.as_str().into()),
            SqlVal::I64(d.active),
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
            SqlVal::I64(c.domain_id),
            SqlVal::Text(c.crt_pem.as_str().into()),
            SqlVal::Text(c.key_pem.as_str().into()),
            SqlVal::I64(c.expire_ts),
            SqlVal::I64(c.update_ts),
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
            SqlVal::I64(j.domain_id),
            SqlVal::I64(j.state),
            SqlVal::I64(j.state_ts),
            SqlVal::I64(j.expire_ts),
            SqlVal::I64(j.retry),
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
            SqlVal::I64(r.id),
            SqlVal::I64(r.domain_id),
            SqlVal::Text(r.kind.as_str().into()),
            SqlVal::Text(r.endpoint.as_str().into()),
            SqlVal::Text(r.cred_ref.as_str().into()),
            SqlVal::I64(r.active),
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
            SqlVal::I64(j.target_id),
            SqlVal::I64(j.domain_id),
            SqlVal::I64(j.cert_ts),
            SqlVal::I64(j.state),
            SqlVal::I64(j.state_ts),
            SqlVal::I64(j.expire_ts),
            SqlVal::I64(j.retry),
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
            SqlVal::I64(e.id),
            SqlVal::Text(e.module.as_str().into()),
            SqlVal::Text(e.biz_key.as_str().into()),
            SqlVal::Text(e.err_code.as_str().into()),
            SqlVal::Text(e.err_msg.as_str().into()),
            SqlVal::I64(e.retry),
            SqlVal::I64(e.occurred_ts),
            SqlVal::I64(e.alert_sent),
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

fn val_i64(v: &SqlVal) -> Option<i64> {
  match v {
    SqlVal::I64(n) => Some(*n),
    SqlVal::F64(n) => Some(*n as i64),
    _ => None,
  }
}

fn req_i64(p: &[SqlVal], idx: usize) -> WorkerResult<i64> {
  p.get(idx)
    .and_then(val_i64)
    .ok_or_else(|| WorkerErr::Db(format!("missing i64 param at {idx}").into()))
}

fn req_str(p: &[SqlVal], idx: usize) -> WorkerResult<String> {
  match p.get(idx) {
    Some(SqlVal::Text(s)) => Ok(s.as_ref().to_owned()),
    Some(SqlVal::I64(n)) => Ok(n.to_string()),
    _ => Err(WorkerErr::Db(format!("missing text param at {idx}").into())),
  }
}

fn opt_str(p: &[SqlVal], idx: usize) -> Option<String> {
  match p.get(idx) {
    Some(SqlVal::Text(s)) => Some(s.as_ref().to_owned()),
    _ => None,
  }
}

fn opt_text(s: &Option<String>) -> SqlVal {
  match s {
    Some(val) => SqlVal::Text(val.as_str().into()),
    None => SqlVal::Null,
  }
}

fn res_rows(col_li: &[&str], row_li: Vec<SqlRow>) -> SqlRes {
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

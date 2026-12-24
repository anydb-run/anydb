//! Typed certificate state tables, D1-style in-process SQL executor, and trigger outbox staging.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  rc::Rc,
};

use anydb_spi_kv::KvStore;
use anydb_spi_type::{EngineId, TenantId};
use anydb_spi_worker::{FnPath, TriggerEvent, WorkerErr, WorkerResult};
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

pub(crate) struct StageReq<'a> {
  pub target_path: &'a str,
  pub source_path: &'a str,
  pub event_kind: &'a str,
  pub payload_json: &'a str,
  pub is_alert_rule: bool,
  pub max_retry: u32,
}

#[derive(Default)]
pub(crate) struct Tables {
  pub next_domain_id: i64,
  pub next_target_id: i64,
  pub next_err_id: i64,
  pub domain_map: BTreeMap<i64, DomainRow>,
  pub cert_map: BTreeMap<i64, CertRow>,
  pub job_map: BTreeMap<i64, CertJobRow>,
  pub target_map: BTreeMap<i64, TargetRow>,
  pub push_job_map: BTreeMap<i64, PushJobRow>,
  pub err_log_map: BTreeMap<i64, ErrLogRow>,
}

/// Single-threaded `!Send` relational state store exposing D1-style SQL execution.
#[derive(Clone)]
pub struct OpsDbState {
  tenant_id: u64,
  kv: MemKvStore,
  outbox: KvTriggerOutbox<MemKvStore>,
  pub(crate) tables: Rc<RefCell<Tables>>,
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

  pub(crate) fn stage_trigger(&self, req: StageReq<'_>) -> WorkerResult<()> {
    let event_id = self.next_event_id.get();
    self.next_event_id.set(event_id + 1);
    let now_ms = self.now_ms.get();
    let tenant_id = TenantId::new(self.tenant_id).unwrap_or(TenantId::ROOT);
    let target = FnPath::parse_single(tenant_id, req.target_path, None)?;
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
      tenant_id,
      target_path: target,
      is_alert_rule: req.is_alert_rule,
      next_attempt_ms: now_ms,
      max_attempts: req.max_retry,
      base_backoff_ms: 1_000,
    };
    let fence = self
      .kv
      .shard_fence(b"")
      .map_err(|e| WorkerErr::Db(e.to_string().into()))?;
    let mut txn = self.kv.begin_sync();
    self
      .outbox
      .enqueue_in_txn(&mut txn, &item)
      .map_err(|e| WorkerErr::Db(e.to_string().into()))?;
    txn
      .commit_sync(&[fence])
      .map(|_| ())
      .map_err(|e| WorkerErr::Db(e.to_string().into()))
  }
}

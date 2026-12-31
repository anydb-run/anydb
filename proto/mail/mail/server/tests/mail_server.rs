//! Integration tests for the SMTP mail service.

use core::{
  future::{Future, poll_fn},
  hint::spin_loop,
  net::{Ipv4Addr, Ipv6Addr},
  pin::pin,
  result::Result as StdResult,
  task::{Context, Poll, Waker},
};
use std::{
  cell::RefCell,
  net::{IpAddr, SocketAddr},
  rc::Rc,
};

use anydb_mail_core::{DkimKeyring, MAIL_SCHEMA_LI, MailPlane, OUTBOX_PENDING, VERIFY_VERIFIED};
use anydb_mail_server::{
  AUTH_MASK_DKIM_PASS, AUTH_MASK_DMARC_PASS, AUTH_MASK_SPF_PASS, AuthDnsErr, AuthDnsSpi, AuthState,
  DnsAuthVerifier, Error, InboundAuthSpi, InboundTxReq, MailServer, MailServerConfig,
  MailServerModule, SubmitTxReq, build_srs_codec, parse_server_config,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::KvStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_rel::{RelScan, RelTxn, RowBatch, RowRange, ShardKey};
use anydb_spi_tenant::{TriggerCtx, sys_table_id};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TableId, TenantId};

mod support;
use mail_auth_core::{DkimCanon, DkimKey, DkimSigner, RsaKeyPair};
use support::TestNoopEmitter;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn tenant() -> TenantId {
  TenantId::new(2).expect("tenant")
}

fn plane() -> MailPlane<MemKvStore, MemObjStore> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x33_u8; 32]))
}

fn raw_message(subject: &str) -> Vec<u8> {
  let mut out = format!(
    "From: Sender <sender@example.com>\r\nTo: User <user@example.com>\r\nSubject: {subject}\r\nMessage-ID: <{subject}@example.com>\r\nDKIM-Signature: v=1; a=rsa-sha256; c=relaxed/relaxed; d=example.com; s=s1; h=from:to:subject; bh=AAAA; b=AAAA\r\nMIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\n"
  )
  .into_bytes();
  out.extend_from_slice(b"hello body");
  out
}

fn raw_submit_message(from_addr: &str, subject: &str) -> Vec<u8> {
  format!(
    "From: User <{from_addr}>\r\nTo: Dest <dest@other.example>\r\nSubject: {subject}\r\nMessage-ID: <{subject}@example.com>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\nhello body"
  )
  .into_bytes()
}

struct TestDns {
  txt_li: Vec<(String, String)>,
}

impl AuthDnsSpi for TestDns {
  async fn lookup_txt(&self, name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
    let q = name.trim_end_matches('.').to_ascii_lowercase();
    let matches: Vec<String> = self
      .txt_li
      .iter()
      .filter(|(k, _)| k.to_ascii_lowercase() == q)
      .map(|(_, v)| v.clone())
      .collect();
    if matches.is_empty() {
      Err(AuthDnsErr::NotFound)
    } else {
      Ok(matches)
    }
  }

  async fn lookup_a(&self, _name: &str) -> StdResult<Vec<Ipv4Addr>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }

  async fn lookup_aaaa(&self, _name: &str) -> StdResult<Vec<Ipv6Addr>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }

  async fn lookup_mx(&self, _name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StagedEvent {
  path: String,
  kind: String,
  occurrence_id: u64,
  trace_id: u64,
  hop_depth: u8,
  occurred_ms: u64,
  key: Vec<u8>,
}

/// Verifies the persisted event value matches the test emitter contract:
/// payload followed by the big-endian trace id and the trailing hop depth byte.
fn assert_staged_event_value(stored: &[u8], staged: &StagedEvent) {
  assert!(
    stored.len() >= 9,
    "event value must hold trace id and hop depth"
  );
  let (body, hop) = stored.split_at(stored.len() - 1);
  assert_eq!(hop[0], staged.hop_depth);
  let (_, trace) = body.split_at(body.len() - 8);
  assert_eq!(trace, &staged.trace_id.to_be_bytes()[..]);
}

#[derive(Clone, Default)]
struct RecordingEmitter {
  staged: Rc<RefCell<Vec<StagedEvent>>>,
  enabled: Rc<RefCell<bool>>,
  fail: Rc<RefCell<bool>>,
  rules: Rc<RefCell<Vec<String>>>,
  stage_calls: Rc<RefCell<usize>>,
}

impl RecordingEmitter {
  fn new() -> Self {
    let value = Self::default();
    *value.enabled.borrow_mut() = true;
    value
  }

  fn with_rules(pattern_li: &[&str]) -> Self {
    let value = Self::new();
    *value.rules.borrow_mut() = pattern_li.iter().map(|s| (*s).to_owned()).collect();
    value
  }

  fn staged(&self) -> Vec<StagedEvent> {
    self.staged.borrow().clone()
  }

  fn stage_calls(&self) -> usize {
    *self.stage_calls.borrow()
  }

  fn set_fail(&self, fail: bool) {
    *self.fail.borrow_mut() = fail;
  }
}

fn rule_matches(pattern: &str, source_path: &str, event_kind: &str) -> bool {
  let (path_pat, kind_pat) = match pattern.split_once('#') {
    Some((path, kind)) => (path, Some(kind)),
    None => (pattern, None),
  };
  if let Some(kind) = kind_pat
    && kind != "*"
    && !kind.eq_ignore_ascii_case(event_kind)
  {
    return false;
  }
  if path_pat == "*" || path_pat == source_path {
    return true;
  }
  match path_pat.strip_suffix('*') {
    Some(prefix) => source_path.starts_with(prefix),
    None => false,
  }
}

impl EventEmitSpi for RecordingEmitter {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    *self.enabled.borrow()
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    sink: &mut S,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    *self.stage_calls.borrow_mut() += 1;
    if *self.fail.borrow() {
      return Err(ProtoErr::EmitFailed(Box::from("boom")));
    }
    let rules = self.rules.borrow();
    let mut matched = 0usize;
    let patterns: Vec<&str> = if rules.is_empty() {
      vec!["*"]
    } else {
      rules.iter().map(String::as_str).collect()
    };
    for (idx, pat) in patterns.iter().enumerate() {
      if !rule_matches(pat, req.input.source_path, req.input.event_kind) {
        continue;
      }
      let mut hbuf = Vec::new();
      hbuf.extend_from_slice(&(idx as u64).to_be_bytes());
      hbuf.extend_from_slice(&req.occurred_ms.to_be_bytes());
      hbuf.extend_from_slice(&req.occurrence_id.to_be_bytes());
      hbuf.extend_from_slice(&ctx.trace_id.to_be_bytes());
      hbuf.extend_from_slice(req.input.source_path.as_bytes());
      hbuf.push(0);
      hbuf.extend_from_slice(req.input.event_kind.as_bytes());
      let event_id = ihash::hash64(&hbuf).max(1);
      let key = format!("test/event/{}/{}/{}", idx, req.occurred_ms, event_id).into_bytes();
      let mut value = req.input.payload.to_vec();
      value.extend_from_slice(&ctx.trace_id.to_be_bytes());
      value.push(ctx.hop_depth);
      sink.put(key.clone(), value)?;
      self.staged.borrow_mut().push(StagedEvent {
        path: req.input.source_path.to_owned(),
        kind: req.input.event_kind.to_owned(),
        occurrence_id: req.occurrence_id,
        trace_id: ctx.trace_id,
        hop_depth: ctx.hop_depth,
        occurred_ms: req.occurred_ms,
        key,
      });
      matched += 1;
    }
    Ok(matched)
  }
}

struct Setup {
  plane: MailPlane<MemKvStore, MemObjStore>,
  tenant_id: TenantId,
  domain_id: u64,
  account_id: u64,
}

async fn setup(plane: MailPlane<MemKvStore, MemObjStore>) -> Setup {
  let tenant_id = tenant();
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await
    .expect("pool");
  let (domain, _) = plane
    .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
    .await
    .expect("domain");
  plane
    .verify_domain(tenant_id, domain.domain_id, 2)
    .await
    .expect("verify");
  let account = plane
    .create_account(&anydb_mail_core::CreateAccountReq {
      tenant_id,
      domain_id: domain.domain_id,
      local_part: "user",
      password: b"secret-pass",
      principal_id: Some(7),
      storage_quota_byte: 1024 * 1024,
      now_ms: 3,
    })
    .await
    .expect("account");
  Setup {
    plane,
    tenant_id,
    domain_id: domain.domain_id,
    account_id: account.account_id,
  }
}

fn test_addr() -> SocketAddr {
  SocketAddr::from(([127, 0, 0, 1], 2525))
}

async fn count_table<S: anydb_spi_kv::KvStore + Clone, O: anydb_spi_obj::ObjStore>(
  plane: &MailPlane<S, O>,
  tenant_id: TenantId,
  table: TableId,
) -> usize {
  let txn = plane
    .rel()
    .begin(tenant_id, DatabaseId::new(1), SchemaId::new(1), table)
    .await
    .expect("begin");
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut scan = txn
    .scan(table, &RowRange::all_in_shard(shard, usize::MAX))
    .await
    .expect("scan");
  let mut batch = RowBatch::new();
  let mut count = 0;
  loop {
    let n = scan.next_batch(&mut batch, 256).await.expect("next_batch");
    if n == 0 {
      break;
    }
    count += n;
  }
  count
}

fn raw_message_with_attachment(subject: &str) -> Vec<u8> {
  format!(
    "From: Sender <sender@example.com>\r\n\
To: User <user@example.com>\r\n\
Subject: {subject}\r\n\
Message-ID: <{subject}@example.com>\r\n\
DKIM-Signature: v=1; a=rsa-sha256; c=relaxed/relaxed; d=example.com; s=s1; h=from:to:subject; bh=AAAA; b=AAAA\r\n\
MIME-Version: 1.0\r\n\
Content-Type: multipart/mixed; boundary=\"bnd\"\r\n\
\r\n\
--bnd\r\n\
Content-Type: text/plain; charset=utf-8\r\n\
\r\n\
hello body\r\n\
--bnd\r\n\
Content-Type: application/octet-stream; name=\"a.bin\"\r\n\
Content-Disposition: attachment; filename=\"a.bin\"\r\n\
\r\n\
ATT-BYTES-012345\r\n\
--bnd--\r\n"
  )
  .into_bytes()
}

#[path = "mail_server/part1.rs"]
mod part1;
#[path = "mail_server/part2.rs"]
mod part2;
#[path = "mail_server/part3.rs"]
mod part3;

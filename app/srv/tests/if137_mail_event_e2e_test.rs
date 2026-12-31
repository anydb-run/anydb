#![cfg(all(
  feature = "mail_send",
  any(feature = "role-cron", feature = "worker_workerd")
))]

use core::cell::Cell;
use std::{
  io::{BufRead, BufReader, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream},
  rc::Rc,
  thread::sleep as std_sleep,
  time::Duration,
};

use anydb_mail_core::{CreateAccountReq, DkimKeyring, MailPlane};
use anydb_mail_server::MailServerConfig;
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_tenant::{AuthSession, CapMask, EventScope, TriggerCtx};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, PrincipalId, TenantId};
use anydb_srv::service::spawn_mail_listeners;
use anydb_tenant::{RuleArgs, TenantPlane};
use anydb_worker_trigger::{KvTriggerOutbox, TriggerOutbox};
use hio::Runtime;
use hlc_clock::HlcTs;

fn free_tcp_port() -> u16 {
  TcpListener::bind("127.0.0.1:0")
    .expect("tcp")
    .local_addr()
    .unwrap()
    .port()
}

#[derive(Clone)]
struct ToggleFailReadKv {
  inner: MemKvStore,
  fail_reads: Rc<Cell<bool>>,
}

struct ToggleFailTxn(<MemKvStore as KvStore>::Txn);

impl KvTxn for ToggleFailTxn {
  fn start_ts(&self) -> HlcTs {
    self.0.start_ts()
  }
  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.0.get(key, deadline).await
  }
  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.0.batch_get(key_li, deadline).await
  }
  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.0.scan(range, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.0.scan_into(range, out, deadline).await
  }
  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.0.put(key, val)
  }
  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.0.put_cond(key, val, cond)
  }
  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.0.delete(key)
  }
  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.0.delete_cond(key, cond)
  }
  fn set_txn_source(&mut self, txn_source: u64) {
    self.0.set_txn_source(txn_source);
  }
  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.0.lock_keys(key_li, mode, wait, deadline).await
  }
  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.0.unlock_keys(key_li).await
  }
  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.0.commit(fence_li, deadline).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.0.rollback().await
  }
}

impl KvStore for ToggleFailReadKv {
  type Txn = ToggleFailTxn;
  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }
  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }
  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    if self.fail_reads.get() {
      return Err(KvErr::Unavailable(Box::from("injected read failure")));
    }
    self.inner.get(key, read_ts, deadline).await
  }
  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if self.fail_reads.get() {
      return Err(KvErr::Unavailable(Box::from("injected read failure")));
    }
    self.inner.get_versioned(key, read_ts, deadline).await
  }
  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if self.fail_reads.get() {
      return Err(KvErr::Unavailable(Box::from("injected read failure")));
    }
    self.inner.batch_get(key_li, read_ts, deadline).await
  }
  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if self.fail_reads.get() {
      return Err(KvErr::Unavailable(Box::from("injected read failure")));
    }
    self.inner.scan(range, read_ts, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if self.fail_reads.get() {
      return Err(KvErr::Unavailable(Box::from("injected read failure")));
    }
    self.inner.scan_into(range, read_ts, out, deadline).await
  }
  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }
  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }
  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    if self.fail_reads.get() {
      return Err(KvErr::Unavailable(Box::from("injected begin failure")));
    }
    Ok(ToggleFailTxn(self.inner.begin(deadline).await?))
  }
}

impl CdcSource for ToggleFailReadKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    if self.fail_reads.get() {
      return Err(KvErr::Unavailable(Box::from("injected cdc failure")));
    }
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

fn send_smtp_sync(port: u16, rcpt: &str, subject: &str) -> Result<String, String> {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let mut stream = None;
  for _ in 0..80 {
    if let Ok(s) = TcpStream::connect(addr) {
      stream = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  let s = stream.ok_or_else(|| format!("connect {addr} timed out"))?;
  s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
  let mut w = s.try_clone().unwrap();
  let mut r = BufReader::new(s);
  let read_reply = |r: &mut BufReader<TcpStream>| -> Result<String, String> {
    let mut last = String::new();
    loop {
      last.clear();
      r.read_line(&mut last).map_err(|e| e.to_string())?;
      if last.len() < 4 || last.as_bytes()[3] != b'-' {
        return Ok(last);
      }
    }
  };
  let greeting = read_reply(&mut r)?;
  if !greeting.starts_with("220 ") {
    return Err(greeting);
  }
  for cmd in [
    "EHLO e2e.test\r\n".to_owned(),
    "MAIL FROM:<sender@outside.test>\r\n".to_owned(),
    format!("RCPT TO:<{rcpt}>\r\n"),
    "DATA\r\n".to_owned(),
  ] {
    w.write_all(cmd.as_bytes()).map_err(|e| e.to_string())?;
    let resp = read_reply(&mut r)?;
    if !(resp.starts_with("250 ") || resp.starts_with("354 ")) {
      let _ = w.write_all(b"QUIT\r\n");
      return Err(resp);
    }
  }
  let msg = format!(
    "From: <sender@outside.test>\r\nTo: <{rcpt}>\r\nSubject: {subject}\r\n\r\nhello {subject}\r\n.\r\n"
  );
  w.write_all(msg.as_bytes()).map_err(|e| e.to_string())?;
  let end_resp = read_reply(&mut r)?;
  let _ = w.write_all(b"QUIT\r\n");
  if end_resp.starts_with("250 ") {
    Ok(end_resp)
  } else {
    Err(end_resp)
  }
}

async fn run_smtp_delivery_on_bg_thread(
  port: u16,
  rcpt: &str,
  subject: &str,
) -> Result<String, String> {
  let rcpt_owned = rcpt.to_owned();
  let subj_owned = subject.to_owned();
  hio::spawn_blocking(move || send_smtp_sync(port, &rcpt_owned, &subj_owned))
    .await
    .map_err(|e| format!("smtp client thread failed: {e}"))?
}

async fn count_outbox_rows(kv: &ToggleFailReadKv, tenant: TenantId) -> usize {
  KvTriggerOutbox::with_tenants(kv.clone(), vec![tenant])
    .poll_ready(u64::MAX, 64)
    .await
    .expect("poll table 99 outbox")
    .len()
}

#[test]
fn if137_real_smtp_delivery_respects_wildcard_rule_disable_refresh_and_tenant_isolation() {
  let smtp_port = free_tcp_port();
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let fail_reads = Rc::new(Cell::new(false));
    let kv = ToggleFailReadKv {
      inner: MemKvStore::new(),
      fail_reads: Rc::clone(&fail_reads),
    };
    let obj = MemObjStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");

    let c1 = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "tenant-one", None)
      .await
      .expect("t1");
    let c2 = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "tenant-two", None)
      .await
      .expect("t2");
    let t1 = TenantId::new(c1.tenant_id).expect("t1 id");
    let t2 = TenantId::new(c2.tenant_id).expect("t2 id");

    let s1 = AuthSession {
      tenant_id: t1,
      principal_id: PrincipalId::new(1).unwrap(),
      engine_id: EngineId::MAIL,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let rule = plane
      .register_rule(&RuleArgs {
        caller: &s1,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::MAIL,
        source_pattern: "mail/*",
        target_fn_path: "ops",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("wildcard rule on tenant 1");

    let mp = MailPlane::new(kv.clone(), obj.clone()).expect("mail plane");
    let pool = mp
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    for (tid, dom_name, user_name) in [(t1, "t1.example", "alice"), (t2, "t2.example", "bob")] {
      let (dom, _) = mp
        .create_domain(tid, dom_name, 1, pool.pool_id, 1)
        .await
        .expect("domain");
      mp.verify_domain(tid, dom.domain_id, 2)
        .await
        .expect("verify");
      mp.create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: user_name,
        password: b"pass",
        principal_id: Some(1),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("account");
    }

    let stop = Shutdown::new();
    let mail_cfg = MailServerConfig {
      hostname: String::from("mx.example.test"),
      port_li: vec![smtp_port],
      bucket_resource_id: Some(1),
      ..MailServerConfig::default()
    };
    let handles = spawn_mail_listeners(
      kv.clone(),
      obj,
      &stop,
      mail_cfg,
      DkimKeyring::with_key(1, [0x66_u8; 32]),
    )
    .expect("spawn smtp");

    // Step 1: Init read failure MUST fail delivery explicitly (NOT silently treated as 0 rules!).
    fail_reads.set(true);
    let read_err = run_smtp_delivery_on_bg_thread(smtp_port, "alice@t1.example", "read-fail")
      .await
      .expect_err("init read failure must fail SMTP delivery instead of caching 0 rules");
    assert!(
      read_err.starts_with("4") || read_err.starts_with("5"),
      "unexpected SMTP error: {read_err}"
    );
    fail_reads.set(false);
    assert_eq!(count_outbox_rows(&kv, t1).await, 0);

    // Step 2: Real SMTP delivery to Tenant 1 with wildcard rule `mail/*` -> Table 99 +1 row.
    run_smtp_delivery_on_bg_thread(smtp_port, "alice@t1.example", "first")
      .await
      .expect("delivery 1");
    assert_eq!(
      count_outbox_rows(&kv, t1).await,
      1,
      "Table 99 must gain +1 row on wildcard match"
    );
    assert_eq!(count_outbox_rows(&kv, t2).await, 0);

    // Step 3: Disable rule & refresh -> next delivery to Tenant 1 adds +0 rows.
    assert!(
      plane
        .set_rule_enabled(t1, rule.rule_id, false)
        .await
        .expect("disable rule")
    );
    plane.sync_gate_cdc().await.expect("refresh gate");
    run_smtp_delivery_on_bg_thread(smtp_port, "alice@t1.example", "second-disabled")
      .await
      .expect("delivery 2");
    assert_eq!(
      count_outbox_rows(&kv, t1).await,
      1,
      "disabling rule must emit +0 rows on next delivery"
    );

    // Step 4: Second tenant delivery -> 0 events.
    run_smtp_delivery_on_bg_thread(smtp_port, "bob@t2.example", "tenant2")
      .await
      .expect("delivery 3");
    assert_eq!(
      count_outbox_rows(&kv, t2).await,
      0,
      "second tenant without rules must emit 0 events"
    );

    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
  }));
}

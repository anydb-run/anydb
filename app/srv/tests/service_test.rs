//! Compile-time DNS and mail service wiring tests.
#![cfg(any(feature = "dns", feature = "mail_send"))]

#[cfg(feature = "mail_send")]
use core::cell::Cell;
use std::{env, error::Error as StdError, fs, path::PathBuf, process};
#[cfg(feature = "mail_send")]
use std::{
  io::{BufRead, BufReader, Write},
  net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener, TcpStream as StdTcpStream},
  rc::Rc,
  time::Duration,
};

use anydb_mock_kv::MemKvStore;
#[cfg(feature = "mail_send")]
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_tenant::TenantErr;
use anydb_spi_type::EngineId;
#[cfg(feature = "mail_send")]
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs, TenantId};
use anydb_srv::service::{PreloadedServices, service_engine_hub, validate_startup_for};
#[cfg(feature = "mail_send")]
use hio::MockRuntime;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn temp_dir(tag: &str) -> TestResult<PathBuf> {
  let dir = env::temp_dir().join(format!("anydb_srv_{tag}_{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(dir.join("mail"))?;
  Ok(dir)
}

#[cfg(feature = "mail_send")]
#[derive(Clone)]
struct ScanCountKvStore {
  inner: MemKvStore,
  scan_cnt: Rc<Cell<usize>>,
}
#[cfg(feature = "mail_send")]
struct ScanCountKvTxn {
  inner: <MemKvStore as KvStore>::Txn,
  scan_cnt: Rc<Cell<usize>>,
}
#[cfg(feature = "mail_send")]
type OptBytes = Vec<Option<Vec<u8>>>;
#[cfg(feature = "mail_send")]
impl KvTxn for ScanCountKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }
  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }
  async fn batch_get(&self, keys: &[&[u8]], deadline: Option<DeadlineMs>) -> KvResult<OptBytes> {
    self.inner.batch_get(keys, deadline).await
  }
  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.inner.scan(range, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.inner.scan_into(range, out, deadline).await
  }
  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }
  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }
  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }
  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }
  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }
  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }
  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }
  async fn commit(self, fences: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    self.inner.commit(fences, dl).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}
#[cfg(feature = "mail_send")]
impl KvStore for ScanCountKvStore {
  type Txn = ScanCountKvTxn;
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
    self.inner.get(key, read_ts, deadline).await
  }
  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }
  async fn batch_get(
    &self,
    keys: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<OptBytes> {
    self.inner.batch_get(keys, read_ts, deadline).await
  }
  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.inner.scan(range, read_ts, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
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
    dl: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(fence_li, start, end, dl).await
  }
  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    let scan_cnt = Rc::clone(&self.scan_cnt);
    Ok(ScanCountKvTxn { inner, scan_cnt })
  }
}
#[cfg(feature = "mail_send")]
impl CdcSource for ScanCountKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

/// Blocking SMTP probe connection split into writer and buffered reader.
#[cfg(feature = "mail_send")]
struct SmtpProbeIo {
  writer: StdTcpStream,
  reader: BufReader<StdTcpStream>,
}

/// Reads one SMTP reply including its `-` continuation lines.
#[cfg(feature = "mail_send")]
fn smtp_read_reply(io: &mut SmtpProbeIo) -> Result<String, String> {
  let mut line = String::new();
  let reader = &mut io.reader;
  loop {
    line.clear();
    let n = reader.read_line(&mut line).map_err(|e| e.to_string())?;
    if n == 0 {
      return Err(String::from("unexpected EOF"));
    }
    if line.len() < 4 || line.as_bytes()[3] != b'-' {
      return Ok(line);
    }
  }
}

/// Writes one SMTP command and checks the reply prefix.
#[cfg(feature = "mail_send")]
fn smtp_cmd(io: &mut SmtpProbeIo, cmd: &str, prefix: &str) -> Result<(), String> {
  let bytes = cmd.as_bytes();
  io.writer.write_all(bytes).map_err(|e| e.to_string())?;
  let reply = smtp_read_reply(io)?;
  reply.starts_with(prefix).then_some(()).ok_or(reply)
}

/// Reserves one localhost port that binds both TCP and UDP.
#[cfg(feature = "dns")]
fn reserve_tcp_udp_port() -> TestResult<u16> {
  use std::net::{Ipv4Addr, TcpListener as StdTcpListener, UdpSocket as StdUdpSocket};

  for _ in 0..32 {
    let tcp = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let port = tcp.local_addr()?.port();
    if StdUdpSocket::bind((Ipv4Addr::LOCALHOST, port)).is_ok() {
      return Ok(port);
    }
  }
  Err(String::from("no port is free on both TCP and UDP").into())
}

/// Probes the shared reuseport DNS port over TCP and UDP.
#[cfg(feature = "dns")]
fn probe_dns_port(port: u16) -> Result<(), String> {
  use std::{
    net::{Ipv4Addr, SocketAddr, TcpStream as StdTcpStream, UdpSocket as StdUdpSocket},
    time::Duration,
  };
  // Standard query for `A reuseport.example.` with recursion desired.
  const QUERY: [u8; 35] = *b"\x5a\x17\x01\0\0\x01\0\0\0\0\0\0\treuseport\x07example\0\x01\0\0\x01";
  let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
  let _tcp = StdTcpStream::connect_timeout(&addr, Duration::from_secs(3))
    .map_err(|err| format!("dns tcp connect failed: {err}"))?;
  let sock = StdUdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).map_err(|err| err.to_string())?;
  let wait = Some(Duration::from_secs(3));
  sock.set_read_timeout(wait).map_err(|e| e.to_string())?;
  let send_res = sock.send_to(&QUERY, addr);
  send_res.map_err(|err| format!("dns udp send failed: {err}"))?;
  let mut buf = [0_u8; 512];
  let recv_res = sock.recv_from(&mut buf);
  let (n, _) = recv_res.map_err(|err| format!("dns udp recv failed: {err}"))?;
  if n < 12 {
    return Err(format!("dns response is too short: {n} bytes"));
  }
  if buf[0] != QUERY[0] || buf[1] != QUERY[1] {
    return Err(String::from("dns response echoed another query id"));
  }
  if buf[2] & 0x80 == 0 {
    return Err(String::from("dns response is missing the QR bit"));
  }
  Ok(())
}

#[test]
fn service_config_loads_dns_mail_and_local_send_gate() -> TestResult {
  let dir = temp_dir("cfg")?;
  let res: TestResult = (|| {
    #[cfg(feature = "dns")]
    {
      fs::write(
        dir.join("dns.nt"),
        "listen_addr: [::]:5300\nlisten_port: 5300\nroot_base: base.example\n",
      )?;
      fs::write(
        dir.join("dns-verify.nt"),
        "max_fail_cnt: 4\ngrace_ms: 120000\n",
      )?;
    }
    #[cfg(feature = "mail_send")]
    fs::write(
      dir.join("mail.nt"),
      "hostname: mx1.example.test\nports: 2525\nbucket_resource_id: 7\n",
    )?;
    #[cfg(any(feature = "dns", feature = "mail_send"))]
    fs::write(
      dir.join("dkim.nt"),
      "v1: 1111111111111111111111111111111111111111111111111111111111111111\n",
    )?;
    let cfg = PreloadedServices::load(&dir, cfg!(feature = "dns"), cfg!(feature = "mail_send"))?;
    assert!(!cfg.is_empty());
    validate_startup_for(&dir, cfg!(feature = "dns"), cfg!(feature = "mail_send"))?;
    #[cfg(feature = "dns")]
    {
      let dns = cfg.dns.as_ref().ok_or("dns preloaded")?;
      let verify = cfg.verify.as_ref().ok_or("verify preloaded")?;
      assert_eq!(dns.listen_port, 5300);
      assert_eq!(dns.listen_addr, "[::]:5300");
      assert_eq!(verify.max_fail_cnt, 4);
    }
    #[cfg(feature = "mail_send")]
    {
      let mail = cfg.mail.as_ref().ok_or("mail preloaded")?;
      assert_eq!(mail.hostname, "mx1.example.test");
      assert_eq!(mail.port_li, vec![2525]);
    }
    assert!(!cfg.local_send_enabled);
    fs::write(dir.join("mail").join("ip.nt"), "prefer_v6: true\n")?;
    let reloaded =
      PreloadedServices::load(&dir, cfg!(feature = "dns"), cfg!(feature = "mail_send"))?;
    #[cfg(feature = "mail_send")]
    assert!(reloaded.local_send_enabled);
    #[cfg(not(feature = "mail_send"))]
    assert!(!reloaded.local_send_enabled);
    Ok(())
  })();
  let _ = fs::remove_dir_all(&dir);
  res
}

#[test]
fn service_engine_hub_registers_enabled_services() {
  let hub = service_engine_hub();
  let mask = hub.engine_mask();
  #[cfg(feature = "dns")]
  {
    assert!(mask.contains(EngineId::DNS));
    assert!(hub.is_registered(EngineId::DNS));
    assert_eq!(
      hub.validate_resource_name(EngineId::DNS, "example.test"),
      Ok(())
    );
  }
  #[cfg(feature = "mail_send")]
  {
    assert!(mask.contains(EngineId::MAIL));
    assert!(hub.is_registered(EngineId::MAIL));
    assert_eq!(
      hub.validate_resource_name(EngineId::MAIL, "example.test"),
      Ok(())
    );
  }
  assert!(!hub.is_registered(EngineId::PG));
  assert_eq!(
    hub.credential_mode(EngineId::PG),
    Err(TenantErr::EngineNotRegistered)
  );
}

#[cfg(feature = "mail_send")]
#[test]
fn init_root_mail_base_is_idempotent() -> TestResult {
  use anydb_mail_core::MailPlane;
  use anydb_mock_obj::MemObjStore;
  use anydb_srv::service::init_root_mail_base;

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    init_root_mail_base(store.clone(), obj.clone(), "base.example", 1).await?;
    init_root_mail_base(store.clone(), obj.clone(), "base.example", 2).await?;
    let mail_plane = MailPlane::new(store, obj)?;
    let base = mail_plane.get_cname_base(TenantId::ROOT, 1).await?;
    let base = base.ok_or("root base")?;
    assert_eq!(base.base_domain_norm, "base.example");
    assert!(base.ns_verified);
    Ok(())
  }))
}

#[cfg(feature = "dns")]
#[test]
fn multi_core_dns_and_reuseport_listeners_bind_same_port_without_eaddrinuse() -> TestResult {
  use core::sync::atomic::{AtomicUsize, Ordering};
  use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
  };

  use anydb_dns_server::DnsServerConfig;
  use anydb_net::Shutdown;
  use anydb_srv::service::spawn_dns_listeners;
  use hio::rt::run_each_unpinned_with;
  use hio_exec::sleep;

  const WORKER_CNT: usize = 2;

  async fn wait_cnt(cnt: &AtomicUsize, target: usize) {
    for _ in 0..400 {
      if cnt.load(Ordering::SeqCst) >= target {
        return;
      }
      sleep(Duration::from_millis(5)).await;
    }
  }

  let port = reserve_tcp_udp_port()?;
  let bound_cnt = Arc::new(AtomicUsize::new(0));
  let probed_cnt = Arc::new(AtomicUsize::new(0));

  let outcome_li = run_each_unpinned_with(
    WORKER_CNT,
    |_idx, _cpu, builder| builder,
    move |ctx| {
      let bound_cnt = Arc::clone(&bound_cnt);
      let probed_cnt = Arc::clone(&probed_cnt);
      let core_idx = ctx.core_idx;
      async move {
        let stop = Shutdown::new();
        let dns_cfg = DnsServerConfig {
          listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, port)).to_string(),
          listen_port: port,
          ..DnsServerConfig::default()
        };
        let handle_li =
          spawn_dns_listeners(MemKvStore::new(), &stop, dns_cfg).map_err(|err| err.to_string())?;
        assert!(
          !handle_li.is_empty(),
          "core {core_idx} returned no dns listener handle"
        );
        bound_cnt.fetch_add(1, Ordering::SeqCst);
        if core_idx == 0 {
          // Both reuseport listeners must be bound before the shared port is probed.
          wait_cnt(&bound_cnt, WORKER_CNT).await;
          assert_eq!(bound_cnt.load(Ordering::SeqCst), WORKER_CNT);
          hio::spawn_blocking(move || probe_dns_port(port))
            .await
            .map_err(|err| err.to_string())??;
          probed_cnt.fetch_add(1, Ordering::SeqCst);
        } else {
          // Keep this core's listener alive until the probe has finished.
          wait_cnt(&probed_cnt, 1).await;
          assert!(probed_cnt.load(Ordering::SeqCst) > 0);
        }
        stop.trigger();
        for handle in handle_li {
          handle
            .await
            .map_err(|err| err.to_string())?
            .map_err(|err| err.to_string())?;
        }
        Ok::<(), String>(())
      }
    },
  )?;
  for outcome in outcome_li {
    outcome?;
  }
  Ok(())
}

#[cfg(feature = "mail_send")]
#[test]
fn multi_core_smtp_reuseport_listeners_bind_same_port_without_eaddrinuse() -> TestResult {
  use std::net::{Ipv4Addr, TcpListener as StdTcpListener};

  use anydb_mail_server::MailServerConfig;
  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_srv::service::{MAX_ACTIVE_MAIL_SESSIONS, spawn_mail_listeners_with_gate};
  use hio::rt::run_each_unpinned_with;

  const {
    assert!(MAX_ACTIVE_MAIL_SESSIONS >= 4096);
  }
  let probe = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  let port = probe.local_addr()?.port();
  drop(probe);

  let outcome_li = run_each_unpinned_with(
    2,
    |_idx, _cpu, builder| builder,
    move |_ctx| async move {
      let stop = Shutdown::new();
      let mail_cfg = MailServerConfig {
        hostname: String::from("mx.reuseport.example"),
        port_li: vec![port],
        bucket_resource_id: Some(1),
        ..MailServerConfig::default()
      };
      let handle_li = spawn_mail_listeners_with_gate(
        MemKvStore::new(),
        MemObjStore::new(),
        &stop,
        mail_cfg,
        None,
        anydb_mail_core::DkimKeyring::with_key(1, [0x11_u8; 32]),
      )
      .map_err(|err| err.to_string())?;
      assert_eq!(handle_li.len(), 1);
      stop.trigger();
      for handle in handle_li {
        handle
          .await
          .map_err(|err| err.to_string())?
          .map_err(|err| err.to_string())?;
      }
      Ok::<(), String>(())
    },
  )?;
  for outcome in outcome_li {
    outcome?;
  }
  Ok(())
}

#[cfg(feature = "dns")]
#[test]
fn dns_listener_rejects_unqualified_address_without_implicit_port_fallback() -> TestResult {
  use anydb_dns_server::DnsServerConfig;
  use anydb_net::Shutdown;
  use anydb_srv::{error::Error as SrvError, service::spawn_dns_listeners};
  use hio::Runtime;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let bad_cfg = DnsServerConfig {
      listen_addr: String::from("127.0.0.1"),
      listen_port: 5300,
      ..DnsServerConfig::default()
    };
    let Some(err) = spawn_dns_listeners(MemKvStore::new(), &stop, bad_cfg).err() else {
      return Err("bare host without port must fail instead of falling back".into());
    };
    assert!(matches!(
      err,
      SrvError::Invalid(ref msg) if msg.contains("invalid dns listen address")
    ));
    Ok(())
  }))
}

#[cfg(feature = "mail_send")]
#[test]
fn inbound_five_recipients_same_tenant_prepares_tenant_once() -> TestResult {
  use anydb_mail_core::{CreateAccountReq, MailPlane};
  use anydb_mail_server::MailServerConfig;
  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_spi_type::EngineMask;
  use anydb_srv::service::spawn_mail_listeners;
  use anydb_tenant::TenantPlane;

  // Real single inbound SMTP transaction targeting 5 recipients in one tenant over dual-stack bind.
  let probe = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  let smtp_port = probe.local_addr()?.port();
  drop(probe);

  let rt = hio::Runtime::new()?;
  rt.block_on(Box::pin(async {
    let kv = ScanCountKvStore {
      inner: MemKvStore::new(),
      scan_cnt: Rc::new(Cell::new(0)),
    };
    let obj = MemObjStore::new();
    let tp = TenantPlane::new(kv.clone())?;
    tp.bootstrap_root(EngineMask::ALL).await?;
    let root = TenantId::ROOT;
    let tenant = tp.create_tenant(root, root, "multi-rcpt", None).await?;
    let tid = TenantId::new(tenant.tenant_id).ok_or("tid")?;
    let mp = MailPlane::new(kv.clone(), obj.clone())?;
    let pool = mp.create_ip_pool(root, "default", true, true, 1).await?;
    let (dom, _) = mp
      .create_domain(tid, "multi.example", 1, pool.pool_id, 1)
      .await?;
    mp.verify_domain(tid, dom.domain_id, 2).await?;
    let mut account_id_li = Vec::new();
    for user in ["u1", "u2", "u3", "u4", "u5"] {
      let req = CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: user,
        password: b"pass",
        principal_id: Some(1),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      };
      let account = mp.create_account(&req).await?;
      account_id_li.push(account.account_id);
    }

    let stop = Shutdown::new();
    let mail_cfg = MailServerConfig {
      hostname: String::from("mx.multi.example"),
      port_li: vec![smtp_port],
      bucket_resource_id: Some(1),
      ..MailServerConfig::default()
    };
    let handles = spawn_mail_listeners(
      kv.clone(),
      obj,
      &stop,
      mail_cfg,
      anydb_mail_core::DkimKeyring::with_key(1, [0x22_u8; 32]),
    )?;

    // Envelope phase: greeting, EHLO, MAIL FROM and all 5 RCPT TO commands.
    let mut io = hio::spawn_blocking(move || -> Result<SmtpProbeIo, String> {
      let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, smtp_port));
      let writer = StdTcpStream::connect_timeout(&addr, Duration::from_secs(3))
        .map_err(|err| format!("connect timeout: {err}"))?;
      let _ = writer.set_read_timeout(Some(Duration::from_secs(3)));
      let _ = writer.set_write_timeout(Some(Duration::from_secs(3)));
      let reader = BufReader::new(writer.try_clone().map_err(|err| err.to_string())?);
      let mut io = SmtpProbeIo { writer, reader };
      let greeting = smtp_read_reply(&mut io)?;
      if !greeting.starts_with("220 ") {
        return Err(greeting);
      }
      smtp_cmd(&mut io, "EHLO test.local\r\n", "250 ")?;
      smtp_cmd(&mut io, "MAIL FROM:<sender@outside.test>\r\n", "250 ")?;
      for user in ["u1", "u2", "u3", "u4", "u5"] {
        let rcpt = format!("RCPT TO:<{user}@multi.example>\r\n");
        smtp_cmd(&mut io, &rcpt, "250 ")?;
      }
      Ok(io)
    })
    .await
    .map_err(|err| err.to_string())??;

    // Reset right before DATA so only the tenant preparation of this transaction is counted.
    kv.scan_cnt.set(0);
    let mut io = hio::spawn_blocking(move || -> Result<SmtpProbeIo, String> {
      smtp_cmd(&mut io, "DATA\r\n", "354 ")?;
      Ok(io)
    })
    .await
    .map_err(|err| err.to_string())??;
    // One prepare_tenant scans both ancestor rule tables; a per-recipient prepare costs ten.
    let prepare_scans = kv.scan_cnt.get();
    assert!(
      prepare_scans > 0 && prepare_scans <= 4,
      "5 recipients of one tenant must prepare it once, saw {prepare_scans} scans"
    );

    const BODY: &str = "From: <sender@outside.test>\r\nSubject: multi\r\n\r\nhello all 5\r\n.\r\n";
    hio::spawn_blocking(move || -> Result<(), String> {
      smtp_cmd(&mut io, BODY, "250 ")?;
      let _ = io.writer.write_all(b"QUIT\r\n");
      Ok(())
    })
    .await
    .map_err(|err| err.to_string())??;

    // Every recipient mailbox stores its own message row from the shared message counter.
    for (mid, aid) in (1_u64..).zip(&account_id_li) {
      assert!(
        mp.get_message(tid, *aid, mid).await?.is_some(),
        "account {aid} did not receive message {mid}"
      );
    }

    stop.trigger();
    for h in handles {
      h.await??;
    }
    Ok(())
  }))
}

#[cfg(feature = "mail_send")]
#[test]
fn submission_ports_465_and_587_reject_plaintext_startup_without_tls_certs() -> TestResult {
  use anydb_mail_core::DkimKeyring;
  use anydb_mail_server::MailServerConfig;
  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_srv::{error::Error as SrvError, service::spawn_mail_listeners_with_gate};

  hio::Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let keyring = DkimKeyring::with_key(1, [0x33_u8; 32]);
    for port in [465_u16, 587_u16] {
      let cfg = MailServerConfig {
        hostname: String::from("mx.submit.example"),
        port_li: vec![port],
        tls_cert_path: None,
        tls_key_path: None,
        bucket_resource_id: Some(1),
        ..MailServerConfig::default()
      };
      let Some(err) = spawn_mail_listeners_with_gate(
        MemKvStore::new(),
        MemObjStore::new(),
        &stop,
        cfg,
        None,
        keyring.clone(),
      )
      .err() else {
        return Err("submission port without TLS cert/key must fail before binding".into());
      };
      assert!(matches!(
        err,
        SrvError::Invalid(ref msg)
          if msg.contains("requires configured tls_cert_path")
      ));
    }

    let mixed_cfg = MailServerConfig {
      hostname: String::from("mx.submit.example"),
      port_li: vec![465, 587],
      tls_cert_path: Some(String::from("/nonexistent/cert.pem")),
      tls_key_path: Some(String::from("/nonexistent/key.pem")),
      bucket_resource_id: Some(1),
      ..MailServerConfig::default()
    };
    let Some(err) = spawn_mail_listeners_with_gate(
      MemKvStore::new(),
      MemObjStore::new(),
      &stop,
      mixed_cfg,
      None,
      keyring,
    )
    .err() else {
      return Err("missing PEM files must fail fast before binding".into());
    };
    assert!(matches!(
      err,
      SrvError::Invalid(ref msg) if msg.contains("tls load failed")
    ));
    Ok(())
  }))
}

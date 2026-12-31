//! End-to-end `ML10` lifecycle integration test: root CNAME base init, DNS
//! synthesis + verification task, SMTP delivery outbox emission, and loop-depth break.
#![cfg(all(feature = "dns", feature = "mail_send"))]

use core::time::Duration;
use std::{
  env, fs,
  io::{BufRead, BufReader, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::PathBuf,
  process,
  sync::atomic::{AtomicU64, Ordering},
  thread::sleep as std_sleep,
};

use anydb_mail_core::{ACTION_MAILBOX, CreateAccountReq, MailPlane, ROUTE_EXACT, RouteRuleReq};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_rel_sys::{OutboxEntry, TriggerErrorRecord};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, ShardFence};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_rel::{RowKeyAad, decode_static_row_with_aad};
use anydb_spi_tenant::{AuthSession, CapMask, EventInput, EventScope, TriggerCtx, sys_table_id};
use anydb_spi_type::{EngineId, EngineMask, KeyspaceId, PrincipalId, RowScratch, TenantId};
use anydb_srv::{
  error::Error,
  service::{
    PreloadedServices, PreloadedSpawnOpt, init_root_mail_base, spawn_core_services_preloaded,
  },
};
use anydb_tenant::{ERR_LOOP_DEPTH_EXCEEDED, RuleArgs, TenantPlane};
use hio::{Runtime, spawn_blocking};

fn unique_conf_dir(tag: &str) -> PathBuf {
  static SEQ: AtomicU64 = AtomicU64::new(0);
  let seq = SEQ.fetch_add(1, Ordering::Relaxed);
  let dir = env::temp_dir().join(format!("ml10_lifecycle_{tag}_{}_{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn free_dns_port() -> u16 {
  for _ in 0..64 {
    let tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind tcp");
    let port = tcp.local_addr().expect("tcp addr").port();
    drop(tcp);
    if UdpSocket::bind((Ipv4Addr::LOCALHOST, port)).is_ok() {
      return port;
    }
  }
  panic!("failed to reserve shared tcp/udp port");
}

fn free_tcp_port() -> u16 {
  TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
    .expect("bind tcp")
    .local_addr()
    .expect("addr")
    .port()
}

fn build_dns_txt_query(id: u16, qname: &str) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(&id.to_be_bytes());
  out.extend_from_slice(&0x0100_u16.to_be_bytes());
  out.extend_from_slice(&1_u16.to_be_bytes());
  out.extend_from_slice(&0_u16.to_be_bytes());
  out.extend_from_slice(&0_u16.to_be_bytes());
  out.extend_from_slice(&0_u16.to_be_bytes());
  for label in qname.trim_end_matches('.').split('.') {
    out.push(u8::try_from(label.len()).expect("label len"));
    out.extend_from_slice(label.as_bytes());
  }
  out.push(0);
  out.extend_from_slice(&16_u16.to_be_bytes());
  out.extend_from_slice(&1_u16.to_be_bytes());
  out
}

fn udp_txt_query(port: u16, id: u16, qname: &str) -> Vec<u8> {
  let sock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind udp");
  sock
    .set_read_timeout(Some(Duration::from_secs(2)))
    .expect("read timeout");
  let req = build_dns_txt_query(id, qname);
  let target = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let mut buf = [0_u8; 1024];
  for _ in 0..40 {
    if sock.send_to(&req, target).is_ok()
      && let Ok((n, _)) = sock.recv_from(&mut buf)
    {
      return buf[..n].to_vec();
    }
    std_sleep(Duration::from_millis(25));
  }
  panic!("no UDP DNS reply on port {port} for {qname}");
}

fn send_smtp_inbound(port: u16, rcpt: &str, subject: &str) -> Result<(), String> {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let mut stream = None;
  for _ in 0..80 {
    if let Ok(s) = TcpStream::connect(addr) {
      stream = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  let stream = stream.ok_or_else(|| format!("smtp connect timeout on {addr}"))?;
  stream
    .set_read_timeout(Some(Duration::from_secs(3)))
    .map_err(|e| e.to_string())?;
  let mut w = stream.try_clone().map_err(|e| e.to_string())?;
  let mut r = BufReader::new(stream);
  let mut read_reply = || -> Result<String, String> {
    let mut out = String::new();
    loop {
      let mut line = String::new();
      let n = r.read_line(&mut line).map_err(|e| e.to_string())?;
      if n == 0 {
        return Err(String::from("unexpected EOF from smtp listener"));
      }
      out.push_str(&line);
      if line.len() < 4 || line.as_bytes()[3] != b'-' {
        return Ok(out);
      }
    }
  };
  let greeting = read_reply()?;
  if !greeting.starts_with("220 ") {
    return Err(format!("unexpected greeting: {greeting}"));
  }
  for cmd in [
    "EHLO ml10-client.test\r\n",
    "MAIL FROM:<sender@outside.test>\r\n",
    &format!("RCPT TO:<{rcpt}>\r\n"),
    "DATA\r\n",
  ] {
    w.write_all(cmd.as_bytes()).map_err(|e| e.to_string())?;
    let reply = read_reply()?;
    if !(reply.starts_with("250") || reply.starts_with("354")) {
      return Err(format!("command `{}` failed: {reply}", cmd.trim()));
    }
  }
  let body = format!(
    "From: <sender@outside.test>\r\nTo: <{rcpt}>\r\nSubject: {subject}\r\n\r\nhello ml10\r\n.\r\n"
  );
  w.write_all(body.as_bytes()).map_err(|e| e.to_string())?;
  let data_reply = read_reply()?;
  if !data_reply.starts_with("250") {
    return Err(format!("DATA rejected: {data_reply}"));
  }
  w.write_all(b"QUIT\r\n").map_err(|e| e.to_string())?;
  let _ = read_reply();
  Ok(())
}

struct KvEventSink {
  txn: MemKvTxn,
  keys: Vec<Vec<u8>>,
}

impl EventTxnSink for KvEventSink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self.keys.push(key.clone());
    self
      .txn
      .put(key, value)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))
  }
}

fn is_sys_table_row(key: &[u8], expected_table: u64) -> bool {
  key.len() >= 19
    && key[0] == b's'
    && key[1] == 8
    && key[18] == b'r'
    && u64::from_be_bytes(key[10..18].try_into().expect("table id")) == expected_table
}

#[test]
fn ml10_root_base_normalization_dns_smtp_and_loop_breaker_e2e() {
  let dns_port = free_dns_port();
  let smtp_port = free_tcp_port();
  let dir = unique_conf_dir("e2e");
  fs::write(
    dir.join("dns.nt"),
    format!(
      "listen_addr: 127.0.0.1:{dns_port}\nlisten_port: {dns_port}\nroot_base:\n  >   ml10-base.example.  \n"
    ),
  )
  .expect("write dns.nt");
  fs::write(
    dir.join("dns-verify.nt"),
    "max_fail_cnt: 3\ngrace_ms: 60000\n",
  )
  .expect("write dns-verify.nt");
  fs::write(
    dir.join("mail.nt"),
    format!("hostname: mx1.ml10.example\nbucket_resource_id: 11\nports:\n  - {smtp_port}\n"),
  )
  .expect("write mail.nt");
  fs::write(
    dir.join("dkim.nt"),
    "v1: 5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a\n",
  )
  .expect("write dkim.nt");

  let preloaded = PreloadedServices::load(&dir, true, true).expect("load preloaded");

  Runtime::new().expect("rt").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("tenant plane");
    plane
      .bootstrap_root(EngineMask::ALL)
      .await
      .expect("bootstrap root");

    // 1. Blank and dot-only root_base values fail closed cleanly.
    for blank in ["", "   ", " . "] {
      let err = init_root_mail_base(kv.clone(), obj.clone(), blank, 1)
        .await
        .expect_err("blank root base must fail");
      assert!(matches!(err, Error::Invalid(_)), "unexpected err: {err:?}");
    }

    // 2. Trailing dot and surrounding whitespace are normalized idempotently.
    let raw_base = preloaded
      .dns
      .as_ref()
      .and_then(|dns| dns.root_base.as_deref())
      .expect("root_base present");
    init_root_mail_base(kv.clone(), obj.clone(), raw_base, 10)
      .await
      .expect("seed normalized root mail base");

    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "acme-mail", None)
      .await
      .expect("create tenant");
    let tid = TenantId::new(child.tenant_id).expect("tid");

    let caller = AuthSession {
      tenant_id: tid,
      principal_id: PrincipalId::new(1).expect("principal"),
      engine_id: EngineId::MAIL,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    plane
      .register_rule(&RuleArgs {
        caller: &caller,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::MAIL,
        source_pattern: "mail/*",
        target_fn_path: "email-worker",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("register email wildcard rule");

    let keyring = preloaded.dkim_keyring.clone().expect("dkim keyring");
    let mail_plane = MailPlane::new(kv.clone(), obj.clone())
      .expect("mail plane")
      .with_dkim_keyring(keyring);
    let root_base = mail_plane
      .cname_base_by_name(TenantId::ROOT, "ml10-base.example")
      .await
      .expect("lookup normalized base")
      .expect("normalized root base must exist");
    assert!(root_base.ns_verified);

    let pool = mail_plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 11)
      .await
      .expect("ip pool");
    let (dom, _) = mail_plane
      .create_domain(tid, "acme.example", root_base.base_id, pool.pool_id, 12)
      .await
      .expect("create inherited mail domain");
    mail_plane
      .verify_domain(tid, dom.domain_id, 13)
      .await
      .expect("verify domain");
    mail_plane
      .dkim_rotate_immediate(tid, dom.domain_id, 14)
      .await
      .expect("rotate active dkim");
    let acct = mail_plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "inbox",
        password: b"secret-pass",
        principal_id: Some(1),
        storage_quota_byte: 1024 * 1024,
        now_ms: 15,
      })
      .await
      .expect("create account");
    mail_plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "inbox",
        action: ACTION_MAILBOX,
        action_target: &acct.account_id.to_string(),
        stop_on_match: true,
      })
      .await
      .expect("create mailbox route rule");

    // 3. Spawn live DNS + verification + SMTP listeners from preloaded config.
    let stop = Shutdown::new();
    let handles = spawn_core_services_preloaded(
      kv.clone(),
      Some(obj.clone()),
      &stop,
      PreloadedSpawnOpt {
        preloaded: &preloaded,
        enable_dns: true,
        enable_mail: true,
        gate: None,
      },
    )
    .expect("spawn preloaded dns+mail");

    let dns_reply = spawn_blocking(move || udp_txt_query(dns_port, 0x4d31, "_dmarc.acme.example"))
      .await
      .expect("join dns query");
    assert!(dns_reply.len() >= 12 && (dns_reply[2] & 0x80) != 0);

    spawn_blocking(move || send_smtp_inbound(smtp_port, "inbox@acme.example", "ml10-inbound"))
      .await
      .expect("join smtp inbound")
      .expect("smtp delivery must succeed");

    // 4. Verify outbox row emission and loop-depth exceedance (`LOOP_DEPTH_EXCEEDED`).
    let pairs = kv
      .scan(
        &KeyRange::forward(Vec::new(), Vec::new(), usize::MAX),
        None,
        None,
      )
      .await
      .expect("scan kv");
    let outbox_cnt = pairs
      .iter()
      .filter(|p| is_sys_table_row(&p.key, sys_table_id::OUTBOX.get()))
      .count();
    assert_eq!(outbox_cnt, 1, "SMTP delivery must stage 1 outbox event");
    let mut scratch = RowScratch::new();
    let entry: OutboxEntry = pairs
      .iter()
      .find(|p| is_sys_table_row(&p.key, sys_table_id::OUTBOX.get()))
      .map(|p| {
        let aad = RowKeyAad::new(KeyspaceId::default(), &p.key);
        decode_static_row_with_aad(&p.val, &mut scratch, aad).expect("decode outbox entry")
      })
      .expect("outbox row");
    assert_eq!(entry.hop_depth, 1);

    let mut sink = KvEventSink {
      txn: kv.begin(None).await.expect("begin txn"),
      keys: Vec::new(),
    };
    let staged = plane
      .stage_in_txn(
        &mut sink,
        &TriggerCtx {
          trace_id: 901,
          hop_depth: 2,
        },
        &EventStageReq {
          origin_tenant_id: tid,
          occurred_ms: 2_000,
          occurrence_id: 9,
          input: EventInput {
            engine_id: EngineId::MAIL,
            source_path: String::from("mail/inbound"),
            event_kind: String::from("received"),
            payload: b"auto-reply".to_vec(),
          }
          .as_ref(),
        },
      )
      .expect("stage loop check");
    assert_eq!(staged, 0, "exceeding max_depth must trip loop breaker");
    let mut fences: Vec<ShardFence> = Vec::new();
    for key in &sink.keys {
      let fence = kv.shard_fence(key).expect("shard fence");
      if !fences.iter().any(|existing| existing.shard == fence.shard) {
        fences.push(fence);
      }
    }
    sink
      .txn
      .commit(&fences, None)
      .await
      .expect("commit trigger error");

    let pairs_after = kv
      .scan(
        &KeyRange::forward(Vec::new(), Vec::new(), usize::MAX),
        None,
        None,
      )
      .await
      .expect("scan trigger errors");
    let loop_errs: Vec<TriggerErrorRecord> = pairs_after
      .iter()
      .filter(|p| is_sys_table_row(&p.key, sys_table_id::TRIGGER_ERROR.get()))
      .map(|p| {
        let aad = RowKeyAad::new(KeyspaceId::default(), &p.key);
        decode_static_row_with_aad(&p.val, &mut scratch, aad).expect("decode trigger error")
      })
      .collect();
    assert_eq!(loop_errs.len(), 1);
    assert_eq!(
      (loop_errs[0].code, loop_errs[0].hop_depth),
      (ERR_LOOP_DEPTH_EXCEEDED, 2)
    );
    assert!(loop_errs[0].message.contains("LOOP_DEPTH_EXCEEDED"));

    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
  }));
  let _ = fs::remove_dir_all(&dir);
}

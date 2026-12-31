//! Regression tests for `R3L10_01`: startup validation and shared injection of
//! `DkimKeyring` and non-zero `bucket_resource_id` across `PreloadedServices`,
//! `service/dns.rs`, and `service/mail.rs`.
#![cfg(all(feature = "dns", feature = "mail_send"))]

use core::time::Duration;
use std::{
  env, fs,
  io::{BufRead, BufReader, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::PathBuf,
  process,
  thread::sleep as std_sleep,
};

use anydb_dns_core::DnsPlane;
use anydb_dns_server::DnsServerConfig;
use anydb_mail_core::{
  ACTION_FORWARD, ACTION_MAILBOX, CreateAccountReq, DkimKeyring, MailPlane, ROUTE_EXACT,
  RouteRuleReq,
};
use anydb_mail_server::dkim_material_for;
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_type::{EngineMask, TenantId, cname_slug};
use anydb_srv::{
  error::Error,
  service::{
    PreloadedServices, PreloadedSpawnOpt, spawn_core_services_preloaded,
    spawn_dns_listeners_with_gate,
  },
};
use anydb_tenant::TenantPlane;
use hio::{Runtime, spawn_blocking};

fn temp_conf_dir(tag: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("anydb_r3l10_01_{tag}_{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp conf dir");
  dir
}

fn free_dns_port() -> u16 {
  for _ in 0..32 {
    let tcp = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral tcp");
    let port = tcp.local_addr().expect("tcp addr").port();
    drop(tcp);
    if UdpSocket::bind(("127.0.0.1", port)).is_ok() {
      return port;
    }
  }
  panic!("failed to reserve a dual UDP/TCP loopback port");
}

fn free_tcp_port() -> u16 {
  TcpListener::bind("127.0.0.1:0")
    .expect("bind ephemeral tcp")
    .local_addr()
    .expect("tcp addr")
    .port()
}

fn build_dns_txt_query(id: u16, owner: &str) -> Vec<u8> {
  let mut pkt = Vec::with_capacity(64);
  pkt.extend_from_slice(&id.to_be_bytes());
  pkt.extend_from_slice(&[0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);
  for label in owner.trim_end_matches('.').split('.') {
    pkt.push(u8::try_from(label.len()).expect("label len"));
    pkt.extend_from_slice(label.as_bytes());
  }
  pkt.push(0);
  pkt.extend_from_slice(&16_u16.to_be_bytes());
  pkt.extend_from_slice(&1_u16.to_be_bytes());
  pkt
}

fn udp_txt_query(port: u16, id: u16, owner: &str) -> Vec<u8> {
  let req = build_dns_txt_query(id, owner);
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let sock = UdpSocket::bind("127.0.0.1:0").expect("udp cli");
  sock
    .set_read_timeout(Some(Duration::from_millis(250)))
    .expect("timeout");
  let mut buf = [0_u8; 2048];
  for _ in 0..40 {
    let _ = sock.send_to(&req, addr);
    if let Ok((n, _)) = sock.recv_from(&mut buf)
      && n >= 12
      && buf[0..2] == id.to_be_bytes()
    {
      return buf[..n].to_vec();
    }
  }
  panic!("timed out waiting for UDP TXT response for {owner}");
}

fn send_smtp_inbound(port: u16, rcpts: &[&str]) -> Result<(), String> {
  let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
  let mut stream = None;
  for _ in 0..50 {
    if let Ok(s) = TcpStream::connect_timeout(&addr, Duration::from_secs(1)) {
      let _ = s.set_read_timeout(Some(Duration::from_secs(3)));
      let _ = s.set_write_timeout(Some(Duration::from_secs(3)));
      stream = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(20));
  }
  let mut writer = stream.ok_or_else(|| String::from("smtp connect timeout"))?;
  let mut reader = BufReader::new(writer.try_clone().map_err(|e| e.to_string())?);
  let read_reply = |r: &mut BufReader<TcpStream>| -> Result<String, String> {
    let mut line = String::new();
    loop {
      line.clear();
      let n = r.read_line(&mut line).map_err(|e| e.to_string())?;
      if n == 0 {
        return Err(String::from("unexpected EOF"));
      }
      if line.len() < 4 || line.as_bytes()[3] != b'-' {
        return Ok(line);
      }
    }
  };
  let greet = read_reply(&mut reader)?;
  if !greet.starts_with("220 ") {
    return Err(greet);
  }
  let mut cmds = vec![
    String::from("EHLO relay.remote.example\r\n"),
    String::from("MAIL FROM:<sender@outside.example>\r\n"),
  ];
  for rcpt in rcpts {
    cmds.push(format!("RCPT TO:<{rcpt}>\r\n"));
  }
  cmds.push(String::from("DATA\r\n"));
  for cmd in cmds {
    writer
      .write_all(cmd.as_bytes())
      .map_err(|e| e.to_string())?;
    let resp = read_reply(&mut reader)?;
    if !(resp.starts_with("250 ") || resp.starts_with("354 ")) {
      return Err(resp);
    }
  }
  writer
    .write_all(
      b"From: <sender@outside.example>\r\nSubject: r3l10-01\r\n\r\nshared keyring and bucket check\r\n.\r\n",
    )
    .map_err(|e| e.to_string())?;
  let done = read_reply(&mut reader)?;
  if !done.starts_with("250 ") {
    return Err(done);
  }
  let _ = writer.write_all(b"QUIT\r\n");
  Ok(())
}

#[test]
fn r3l10_01_preloaded_rejects_missing_or_invalid_dkim_keyring_and_zero_bucket() {
  // 1. Static DNS without root_base succeeds without dkim.nt.
  let static_dir = temp_conf_dir("static_dns");
  fs::write(
    static_dir.join("dns.nt"),
    "listen_addr: 127.0.0.1:5353\nlisten_port: 5353\n",
  )
  .expect("dns.nt");
  fs::write(
    static_dir.join("dns-verify.nt"),
    "max_fail_cnt: 3\ngrace_ms: 60000\n",
  )
  .expect("dns-verify.nt");
  let static_pre = PreloadedServices::load(&static_dir, true, false).expect("static dns ok");
  assert!(static_pre.dkim_keyring.is_none());
  let _ = fs::remove_dir_all(&static_dir);

  // 2. Dynamic DNS (root_base configured) without dkim.nt must fail startup validation.
  let dyn_dir = temp_conf_dir("dyn_no_dkim");
  fs::write(
    dyn_dir.join("dns.nt"),
    "listen_addr: 127.0.0.1:5353\nlisten_port: 5353\nroot_base: base.example\n",
  )
  .expect("dns.nt");
  fs::write(
    dyn_dir.join("dns-verify.nt"),
    "max_fail_cnt: 3\ngrace_ms: 60000\n",
  )
  .expect("dns-verify.nt");
  let err = PreloadedServices::load(&dyn_dir, true, false).unwrap_err();
  assert!(matches!(err, Error::Invalid(ref msg) if msg.contains("dkim.nt")));
  let _ = fs::remove_dir_all(&dyn_dir);

  // 3. Mail without bucket_resource_id, zero bucket_resource_id, or missing/invalid dkim.nt must fail.
  let mail_dir = temp_conf_dir("mail_checks");
  fs::write(
    mail_dir.join("dkim.nt"),
    "v1: 5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a\n",
  )
  .expect("dkim.nt");
  fs::write(
    mail_dir.join("mail.nt"),
    "hostname: mx.example.test\nports: 2525\n",
  )
  .expect("mail.nt without bucket");
  let err_missing_bucket = PreloadedServices::load(&mail_dir, false, true).unwrap_err();
  assert!(
    matches!(err_missing_bucket, Error::Invalid(ref msg) if msg.contains("bucket_resource_id"))
  );

  fs::write(
    mail_dir.join("mail.nt"),
    "hostname: mx.example.test\nports: 2525\nbucket_resource_id: 0\n",
  )
  .expect("mail.nt zero bucket");
  let err_zero_bucket = PreloadedServices::load(&mail_dir, false, true).unwrap_err();
  assert!(matches!(err_zero_bucket, Error::Invalid(ref msg) if msg.contains("bucket_resource_id")));

  fs::write(
    mail_dir.join("mail.nt"),
    "hostname: mx.example.test\nports: 2525\nbucket_resource_id: 77\n",
  )
  .expect("mail.nt valid bucket");
  fs::write(
    mail_dir.join("dkim.nt"),
    "v1: 0000000000000000000000000000000000000000000000000000000000000000\n",
  )
  .expect("zero key");
  let err_zero_key = PreloadedServices::load(&mail_dir, false, true).unwrap_err();
  assert!(matches!(err_zero_key, Error::Invalid(ref msg) if msg.contains("dkim.nt")));

  fs::remove_file(mail_dir.join("dkim.nt")).expect("rm dkim");
  let err_missing_dkim = PreloadedServices::load(&mail_dir, false, true).unwrap_err();
  assert!(matches!(err_missing_dkim, Error::Invalid(ref msg) if msg.contains("dkim.nt")));
  let _ = fs::remove_dir_all(&mail_dir);
}

#[test]
fn r3l10_01_preloaded_dns_and_mail_share_dkim_keyring_and_persist_nonzero_bucket_id() {
  let dns_port = free_dns_port();
  let smtp_port = free_tcp_port();
  let dir = temp_conf_dir("e2e");
  fs::write(
    dir.join("dns.nt"),
    format!(
      "listen_addr: 127.0.0.1:{dns_port}\nlisten_port: {dns_port}\nroot_base: base.example\n"
    ),
  )
  .expect("dns.nt");
  fs::write(
    dir.join("dns-verify.nt"),
    "max_fail_cnt: 3\ngrace_ms: 60000\n",
  )
  .expect("dns-verify.nt");
  fs::write(
    dir.join("mail.nt"),
    format!("hostname: mx.example.test\nbucket_resource_id: 77\nports:\n  - {smtp_port}\n"),
  )
  .expect("mail.nt");
  fs::write(
    dir.join("dkim.nt"),
    "v1: 5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a\n",
  )
  .expect("dkim.nt");

  let preloaded = PreloadedServices::load(&dir, true, true).expect("load preloaded");
  let expected_keyring = preloaded.dkim_keyring.clone().expect("dkim_keyring loaded");
  assert_eq!(expected_keyring.active_ver(), Some(1));
  assert_eq!(
    preloaded
      .verify
      .as_ref()
      .expect("verify")
      .dkim_keyring
      .active_ver(),
    Some(1)
  );
  assert_eq!(
    preloaded.mail.as_ref().expect("mail").bucket_resource_id,
    Some(77)
  );

  Runtime::new().expect("rt").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let tp = TenantPlane::new(kv.clone()).expect("tenant plane");
    tp.bootstrap_root(EngineMask::ALL).await.expect("root");
    let tenant = tp
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "wired", None)
      .await
      .expect("create tenant");
    let tid = TenantId::new(tenant.tenant_id).expect("tid");

    let seed_plane = MailPlane::new(kv.clone(), obj.clone())
      .expect("mail plane")
      .with_dkim_keyring(expected_keyring.clone());
    let pool = seed_plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("ip pool");
    let (dom, _) = seed_plane
      .create_domain(tid, "example.test", 1, pool.pool_id, 1)
      .await
      .expect("create domain");
    seed_plane
      .verify_domain(tid, dom.domain_id, 2)
      .await
      .expect("verify domain");
    seed_plane
      .dkim_rotate_immediate(tid, dom.domain_id, 3)
      .await
      .expect("rotate active dkim");
    let acct = seed_plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "alice",
        password: b"pass",
        principal_id: Some(1),
        storage_quota_byte: 1024 * 1024,
        now_ms: 4,
      })
      .await
      .expect("create account");
    seed_plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "alice",
        action: ACTION_MAILBOX,
        action_target: &acct.account_id.to_string(),
        stop_on_match: true,
      })
      .await
      .expect("mailbox rule");
    seed_plane
      .allow_forward_dest(tid, "dest@remote.example", false, 4)
      .await
      .expect("allow forward dest");
    seed_plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: 2,
        match_kind: ROUTE_EXACT,
        match_pattern: "fwd",
        action: ACTION_FORWARD,
        action_target: "dest@remote.example",
        stop_on_match: true,
      })
      .await
      .expect("forward rule");

    let dns_plane = DnsPlane::new(kv.clone()).expect("dns plane");
    dns_plane
      .create_zone(tid, "example.test", false, 5)
      .await
      .expect("example.test zone");
    dns_plane
      .create_zone(TenantId::ROOT, "base.example", false, 6)
      .await
      .expect("base.example zone");

    let stop = Shutdown::new();

    // Direct call to spawn_dns_listeners_with_gate with root_base and no keyring must fail closed.
    let unkeyed_err = spawn_dns_listeners_with_gate(
      kv.clone(),
      &stop,
      DnsServerConfig {
        listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, dns_port)).to_string(),
        listen_port: dns_port,
        root_base: Some(String::from("base.example")),
        ..DnsServerConfig::default()
      },
      None,
    )
    .err()
    .expect("dynamic DNS without keyring must fail");
    assert!(matches!(unkeyed_err, Error::Invalid(_)));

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
    .expect("spawn preloaded dns and mail");

    // 1. Query s1 DKIM TXT over UDP; MailDynamic must decrypt with injected DkimKeyring.
    let slug = cname_slug(dom.domain_id);
    let dkim_owner = format!("s1.{slug}.dkim.example.test");
    let dkim_resp = spawn_blocking(move || udp_txt_query(dns_port, 0x3101, &dkim_owner))
      .await
      .expect("udp dkim query");
    assert_eq!(
      dkim_resp[3] & 0x0F,
      0,
      "DKIM query must succeed with NOERROR"
    );
    let ancount = u16::from_be_bytes([dkim_resp[6], dkim_resp[7]]);
    assert!(ancount >= 1, "DKIM TXT answer expected");
    assert!(
      dkim_resp.windows(9).any(|w| w == b"v=DKIM1; "),
      "DNS response must contain synthesized DKIM TXT record"
    );

    // 2. Deliver one mailbox + one forward message over SMTP.
    spawn_blocking(move || {
      send_smtp_inbound(smtp_port, &["alice@example.test", "fwd@example.test"])
    })
    .await
    .expect("join smtp client")
    .expect("smtp delivery ok");

    // Verify MessageRecord & OutboxRecord carry configured bucket_resource_id = 77 (> 0),
    // and forwarded OutboxRecord carries ARC signature sealed via injected DkimKeyring.
    let check_plane = MailPlane::new(kv, obj)
      .expect("check plane")
      .with_dkim_keyring(DkimKeyring::with_key(1, [0x5a_u8; 32]));
    let msg = check_plane
      .get_message(tid, acct.account_id, 1)
      .await
      .expect("get msg")
      .expect("stored message");
    assert_eq!(msg.raw_blob_ref().expect("msg blob").bucket_resource_id, 77);

    let outbox_li = check_plane.list_outbox(tid).await.expect("list outbox");
    assert_eq!(outbox_li.len(), 1);
    assert_eq!(
      outbox_li[0]
        .raw_blob_ref()
        .expect("outbox blob")
        .bucket_resource_id,
      77
    );
    let outbox_raw = String::from_utf8(
      check_plane
        .read_outbox_raw(tid, outbox_li[0].outbox_id)
        .await
        .expect("read outbox raw"),
    )
    .expect("utf8 outbox");
    assert!(
      outbox_raw.contains("ARC-Message-Signature:"),
      "forwarded outbox must carry ARC signature sealed using injected DkimKeyring"
    );

    let mat = dkim_material_for(&check_plane, "example.test")
      .await
      .expect("dkim material");
    assert_eq!(mat.len(), 1);
    assert_eq!(mat[0].selector, "s1");

    stop.trigger();
    for handle in handles {
      handle.await.expect("join").expect("service exit ok");
    }
  }));

  let _ = fs::remove_dir_all(&dir);
}

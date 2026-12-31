#![cfg(feature = "mail_send")]
//! Integration tests for concurrent mail listener admission and drain gate release (`IF176`).

use std::{
  env, fs,
  io::{BufRead, BufReader, ErrorKind, Read, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream},
  path::PathBuf,
  process,
  thread::sleep as std_sleep,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_mail_core::{CreateAccountReq, DkimKeyring, MailPlane};
use anydb_mail_server::{MailCertSnapshot, MailServerConfig};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_type::{EngineMask, TenantId};
use anydb_srv::service::{
  MailPortOpt, spawn_mail_listener_for_role, spawn_mail_listeners, spawn_mail_listeners_with_gate,
};
use anydb_tenant::TenantPlane;
use hio::{
  Runtime,
  time::{sleep, timeout},
};
use hio_smtp::ServerRole;
use sd_reload::DrainGate;

async fn wait_in_flight(gate: &DrainGate, expected: usize) {
  for _ in 0..400 {
    if gate.in_flight() == expected {
      return;
    }
    sleep(Duration::from_millis(5)).await;
  }
}

fn free_tcp_port() -> u16 {
  TcpListener::bind("127.0.0.1:0")
    .expect("bind ephemeral tcp")
    .local_addr()
    .expect("local addr")
    .port()
}

fn connect_with_retry(addr: SocketAddr) -> TcpStream {
  for _ in 0..80 {
    if let Ok(stream) = TcpStream::connect(addr) {
      stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .expect("read timeout");
      stream
        .set_write_timeout(Some(Duration::from_secs(3)))
        .expect("write timeout");
      return stream;
    }
    std_sleep(Duration::from_millis(20));
  }
  panic!("timed out connecting to {addr}");
}

fn read_smtp_reply(reader: &mut BufReader<TcpStream>) -> Result<String, String> {
  let mut line = String::new();
  loop {
    line.clear();
    let n = reader.read_line(&mut line).map_err(|err| err.to_string())?;
    if n == 0 {
      return Err(String::from("unexpected EOF"));
    }
    if line.len() < 4 || line.as_bytes()[3] != b'-' {
      return Ok(line);
    }
  }
}

fn open_hung_smtp_session(
  port: u16,
  send_ehlo: bool,
) -> Result<(TcpStream, BufReader<TcpStream>), String> {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let stream = connect_with_retry(addr);
  let mut reader = BufReader::new(stream.try_clone().map_err(|e| e.to_string())?);
  let greeting = read_smtp_reply(&mut reader)?;
  if !greeting.starts_with("220 ") {
    return Err(greeting);
  }
  if send_ehlo {
    let mut writer = stream.try_clone().map_err(|e| e.to_string())?;
    writer
      .write_all(b"EHLO hung.test\r\n")
      .map_err(|e| e.to_string())?;
    let ehlo = read_smtp_reply(&mut reader)?;
    if !ehlo.starts_with("250 ") {
      return Err(ehlo);
    }
  }
  Ok((stream, reader))
}

fn send_inbound_delivery(port: u16, rcpt: &str, subject: &str) -> Result<String, String> {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let mut writer = connect_with_retry(addr);
  let mut reader = BufReader::new(writer.try_clone().map_err(|e| e.to_string())?);
  let greeting = read_smtp_reply(&mut reader)?;
  if !greeting.starts_with("220 ") {
    return Err(greeting);
  }
  for cmd in [
    "EHLO client.test\r\n".to_owned(),
    "MAIL FROM:<sender@outside.test>\r\n".to_owned(),
    format!("RCPT TO:<{rcpt}>\r\n"),
    "DATA\r\n".to_owned(),
  ] {
    writer
      .write_all(cmd.as_bytes())
      .map_err(|e| e.to_string())?;
    let resp = read_smtp_reply(&mut reader)?;
    if !(resp.starts_with("250 ") || resp.starts_with("354 ")) {
      let _ = writer.write_all(b"QUIT\r\n");
      return Err(resp);
    }
  }
  let body = format!(
    "From: <sender@outside.test>\r\nTo: <{rcpt}>\r\nSubject: {subject}\r\n\r\nhello {subject}\r\n.\r\n"
  );
  writer
    .write_all(body.as_bytes())
    .map_err(|e| e.to_string())?;
  let end_resp = read_smtp_reply(&mut reader)?;
  let _ = writer.write_all(b"QUIT\r\n");
  let _ = read_smtp_reply(&mut reader);
  if end_resp.starts_with("250 ") {
    Ok(end_resp)
  } else {
    Err(end_resp)
  }
}

fn probe_rejected_connection(port: u16) -> bool {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let Ok(mut stream) = TcpStream::connect(addr) else {
    return true;
  };
  let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
  let mut buf = [0u8; 64];
  match stream.read(&mut buf) {
    Ok(0) => true,
    Err(err) => matches!(
      err.kind(),
      ErrorKind::ConnectionReset | ErrorKind::UnexpectedEof | ErrorKind::BrokenPipe
    ),
    Ok(_) => false,
  }
}

async fn setup_mailbox(
  kv: &MemKvStore,
  obj: &MemObjStore,
  domain_name: &str,
  local_part: &str,
) -> (TenantId, u64) {
  let tenant_plane = TenantPlane::new(kv.clone()).expect("tenant plane");
  tenant_plane
    .bootstrap_root(EngineMask::ALL)
    .await
    .expect("bootstrap root");
  let child = tenant_plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, "mail-tenant", None)
    .await
    .expect("create tenant");
  let tid = TenantId::new(child.tenant_id).expect("tenant id");

  let mp = MailPlane::new(kv.clone(), obj.clone()).expect("mail plane");
  let pool = mp
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await
    .expect("pool");
  let (dom, _) = mp
    .create_domain(tid, domain_name, 1, pool.pool_id, 1)
    .await
    .expect("domain");
  mp.verify_domain(tid, dom.domain_id, 2)
    .await
    .expect("verify domain");
  let acct = mp
    .create_account(&CreateAccountReq {
      tenant_id: tid,
      domain_id: dom.domain_id,
      local_part,
      password: b"pass",
      principal_id: Some(1),
      storage_quota_byte: 1024 * 1024,
      now_ms: 3,
    })
    .await
    .expect("account");
  (tid, acct.account_id)
}

#[test]
fn if176_gated_inbound_allows_concurrent_delivery_and_drains_cleanly() {
  let gated_port = free_tcp_port();
  let normal_port = free_tcp_port();
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let (tid, acct_id) = setup_mailbox(&kv, &obj, "drain.example", "alice").await;

    let gate = DrainGate::new();
    let stop = Shutdown::new();
    let keyring = DkimKeyring::with_key(1, [0x44_u8; 32]);
    let gated_cfg = MailServerConfig {
      hostname: String::from("mx-gated.example"),
      port_li: vec![gated_port],
      bucket_resource_id: Some(1),
      ..MailServerConfig::default()
    };
    let normal_cfg = MailServerConfig {
      hostname: String::from("mx-normal.example"),
      port_li: vec![normal_port],
      bucket_resource_id: Some(1),
      ..MailServerConfig::default()
    };

    let mut handles = spawn_mail_listeners_with_gate(
      kv.clone(),
      obj.clone(),
      &stop,
      gated_cfg,
      Some(gate.clone()),
      keyring.clone(),
    )
    .expect("spawn gated listener");
    handles.extend(
      spawn_mail_listeners(kv.clone(), obj.clone(), &stop, normal_cfg, keyring)
        .expect("spawn coexisting ungated listener"),
    );

    // 1. Open Session 1 and leave it hung mid-session on the single core.
    let (_hung_stream, _hung_reader) =
      hio::spawn_blocking(move || open_hung_smtp_session(gated_port, false))
        .await
        .expect("spawn hung client")
        .expect("open hung session");
    assert_eq!(gate.in_flight(), 1);

    // 2. While Session 1 remains hung, Session 2 completes a full delivery on the same core/port.
    hio::spawn_blocking(move || {
      send_inbound_delivery(gated_port, "alice@drain.example", "concurrent-ok")
    })
    .await
    .expect("spawn second client")
    .expect("second session must deliver while first session is hung");
    wait_in_flight(&gate, 1).await;
    assert_eq!(gate.in_flight(), 1);

    // 3. Ungated coexisting listener also serves deliveries normally.
    hio::spawn_blocking(move || {
      send_inbound_delivery(normal_port, "alice@drain.example", "normal-ok")
    })
    .await
    .expect("spawn normal client")
    .expect("coexisting ungated listener must deliver");

    let mp = MailPlane::new(kv, obj).expect("mail plane");
    assert!(
      mp.get_message(tid, acct_id, 1)
        .await
        .expect("msg 1")
        .is_some()
    );
    assert!(
      mp.get_message(tid, acct_id, 2)
        .await
        .expect("msg 2")
        .is_some()
    );

    // 4. Begin draining: new connections are rejected immediately.
    gate.begin_drain();
    assert!(
      hio::spawn_blocking(move || probe_rejected_connection(gated_port))
        .await
        .expect("probe rejected"),
      "draining mail listener must reject new deliveries"
    );
    assert_eq!(gate.in_flight(), 1);

    // 5. Trigger shutdown: hung Session 1 is cancelled and its DrainGuard + task settle to 0.
    stop.trigger();
    for handle in handles {
      let res = timeout(Duration::from_secs(3), handle)
        .await
        .expect("listener task must finish quickly on stop")
        .expect("join listener");
      res.expect("listener exit ok");
    }
    assert_eq!(gate.in_flight(), 0);
  }));
}

const TEST_SUBMIT_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBwzCCAWmgAwIBAgIUJWE7Cxqnd4+dgwKpqetf3r0pDlUwCgYIKoZIzj0EAwIw
GDEWMBQGA1UEAwwNQW55REIgVGVzdCBDQTAeFw0yNjEyMDkyMTM4MzNaFw0zNjEy
MDYyMTM4MzNaMBQxEjAQBgNVBAMMCTEyNy4wLjAuMTBZMBMGByqGSM49AgEGCCqG
SM49AwEHA0IABESCgRV12q8dgz9lc8wzV1Ikl+foig+Pm+UHOpoeEiPIL27epi5K
xyt6+LqoqtQG2icsw5+79jhblFq83N4CEfOjgZQwgZEwHAYDVR0RBBUwE4cEfwAA
AYILYW55ZGIubG9jYWwwDAYDVR0TAQH/BAIwADAOBgNVHQ8BAf8EBAMCB4AwEwYD
VR0lBAwwCgYIKwYBBQUHAwEwHQYDVR0OBBYEFLzY8Lvo2MG6UTcH9kasv6VSrULh
MB8GA1UdIwQYMBaAFHq/1PXe1EiGSBoL0E8zSnpZ/XXOMAoGCCqGSM49BAMCA0gA
MEUCIQCqwxc9rJn4NRrATao+oroagHvFdw4hczHMjPUWnJ3IHAIgDJ5HTmdQleqs
L8gEJMDiTCWFB5UV4QB2IHKF4GbZN6M=
-----END CERTIFICATE-----
";

const TEST_SUBMIT_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgPOtITsyB+Gmei709
wFqfzPvI5FaXKipOy3TDaPWxdoShRANCAAREgoEVddqvHYM/ZXPMM1dSJJfn6IoP
j5vlBzqaHhIjyC9u3qYuSscrevi6qKrUBtonLMOfu/Y4W5RavNzeAhHz
-----END PRIVATE KEY-----
";

fn write_temp_submit_tls_files(tag: u16) -> (PathBuf, String, String) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-if176-tls-{tag}-{}-{nonce}", process::id()));
  fs::create_dir_all(&dir).expect("create temp tls dir");
  let cert_path = dir.join("cert.pem");
  let key_path = dir.join("key.pem");
  fs::write(&cert_path, TEST_SUBMIT_CERT_PEM).expect("write submit cert");
  fs::write(&key_path, TEST_SUBMIT_KEY_PEM).expect("write submit key");
  (
    dir,
    cert_path.to_string_lossy().into_owned(),
    key_path.to_string_lossy().into_owned(),
  )
}

#[test]
fn if176_submit_port_concurrent_session_drain_and_cancel_zeroes_guards() {
  let submit_port = free_tcp_port();
  let (tls_dir, tls_cert_path, tls_key_path) = write_temp_submit_tls_files(submit_port);
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let (_tid, _acct_id) = setup_mailbox(&kv, &obj, "submit.example", "bob").await;

    let gate = DrainGate::new();
    let stop = Shutdown::new();
    let keyring = DkimKeyring::with_key(1, [0x44_u8; 32]);
    let tls_cert_snapshot = MailCertSnapshot::new(
      fs::read_to_string(&tls_cert_path).expect("read submit cert"),
      fs::read_to_string(&tls_key_path).expect("read submit key"),
    )
    .expect("valid submit tls snapshot");
    let cfg = MailServerConfig {
      hostname: String::from("smtp.example"),
      port_li: vec![587],
      tls_cert_path: Some(tls_cert_path),
      tls_key_path: Some(tls_key_path),
      tls_cert_snapshot: Some(tls_cert_snapshot),
      bucket_resource_id: Some(1),
      ..MailServerConfig::default()
    };
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), submit_port);
    let handle = spawn_mail_listener_for_role(
      kv,
      obj,
      &stop,
      MailPortOpt {
        mail_cfg: &cfg,
        addr,
        role: ServerRole::Submit587,
        gate: Some(gate.clone()),
        dkim_keyring: &keyring,
      },
    )
    .expect("spawn submit listener");

    // 1. Session 1 stays hung after EHLO on Submit587.
    let (mut hung1_stream, mut hung1_reader) =
      hio::spawn_blocking(move || open_hung_smtp_session(submit_port, true))
        .await
        .expect("spawn hung submit")
        .expect("open submit session 1");
    assert_eq!(gate.in_flight(), 1);

    // 2. Session 2 runs concurrently on the same core/port and completes cleanly.
    hio::spawn_blocking(move || -> Result<(), String> {
      let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), submit_port);
      let mut writer = connect_with_retry(addr);
      let mut reader = BufReader::new(writer.try_clone().map_err(|e| e.to_string())?);
      let g = read_smtp_reply(&mut reader)?;
      if !g.starts_with("220 ") {
        return Err(g);
      }
      writer
        .write_all(b"EHLO mua2.test\r\nNOOP\r\nQUIT\r\n")
        .map_err(|e| e.to_string())?;
      let r1 = read_smtp_reply(&mut reader)?;
      let r2 = read_smtp_reply(&mut reader)?;
      let r3 = read_smtp_reply(&mut reader)?;
      if !r1.starts_with("250 ") || !r2.starts_with("250 ") || !r3.starts_with("221 ") {
        return Err(format!("unexpected replies: {r1} | {r2} | {r3}"));
      }
      Ok(())
    })
    .await
    .expect("spawn submit session 2")
    .expect("submit session 2 must succeed while session 1 is hung");
    wait_in_flight(&gate, 1).await;
    assert_eq!(gate.in_flight(), 1);

    // 3. Drain gate blocks new sessions, and completes cleanly when Session 1 finishes.
    gate.begin_drain();
    assert!(
      hio::spawn_blocking(move || probe_rejected_connection(submit_port))
        .await
        .expect("probe rejected submit"),
      "draining submit listener must reject new connections"
    );
    hio::spawn_blocking(move || -> Result<(), String> {
      hung1_stream
        .write_all(b"QUIT\r\n")
        .map_err(|e| e.to_string())?;
      let bye = read_smtp_reply(&mut hung1_reader)?;
      if !bye.starts_with("221 ") {
        return Err(bye);
      }
      Ok(())
    })
    .await
    .expect("close session 1")
    .expect("session 1 clean quit");

    timeout(Duration::from_secs(3), gate.drained())
      .await
      .expect("drain future must resolve once in-flight session exits");
    assert_eq!(gate.in_flight(), 0);

    // 4. Reopen gate, hang a session, and verify stop cancels it and zeroes guards.
    gate.cancel_drain();
    let (_hung2_stream, _hung2_reader) =
      hio::spawn_blocking(move || open_hung_smtp_session(submit_port, true))
        .await
        .expect("spawn hung submit 2")
        .expect("open submit session 2");
    assert_eq!(gate.in_flight(), 1);

    stop.trigger();
    let res = timeout(Duration::from_secs(3), handle)
      .await
      .expect("submit listener task must finish on stop")
      .expect("join submit listener");
    res.expect("submit listener exit ok");
    assert_eq!(gate.in_flight(), 0);
  }));
  let _ = fs::remove_dir_all(&tls_dir);
}

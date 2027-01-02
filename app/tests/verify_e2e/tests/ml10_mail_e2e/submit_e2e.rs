//! Multi-process loopback E2E: onboarding (inherited CNAME base + DKIM + DRS KDF),
//! ephemeral `Submit587` STARTTLS + `AUTH PLAIN` + live DNS DKIM verification, and
//! PG SQL DNS tampering triggering patrol suspension + `sys/mail#*` outbox alerts.

use core::time::Duration;
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener as StdTcpListener},
  os::unix::fs::DirBuilderExt,
  path::Path,
  process::{Child, ExitStatus},
  thread,
  time::Instant,
};

use anydb_srv::service::{
  AUTH_MASK_DKIM_PASS, DnsAuthVerifier, InboundAuthInput, InboundAuthSpi, OutboxEntry,
};
use hio::{
  Runtime, current_driver,
  proc::{ProcSignal, ProcSpawnDriver},
};

use super::{
  DirGuard, NodeChild, PG_DATABASE, PG_PASSWORD, PG_USER,
  child::{
    ConfSeed, FIXTURE_TLS_CERT_PEM, FIXTURE_TLS_KEY_PEM, NodeChildSpec, ROLE_MODE_AUTO,
    write_conf_dir_with_mail_ip,
  },
  free_peer_block, free_tcp_addr, free_tcp_port, reserve_tcp_udp_port, short_uds_dir,
  submit_child::{SubmitChildSpec, spawn_submit_child},
  submit_wire::{LiveUdpDns, SmtpTlsClient, build_verified_connector, run_smtp_sink_once},
  unique_dir, wait_health_200, wait_ok, wait_pg_scalar, wait_socket, wire,
};

const ROOT_BASE: &str = "ml10-base.example";
const TEST_DOMAIN: &str = "cust.ml10.example";
const TEST_LOCAL: &str = "alice";
const TEST_MAIL_PASS: &str = "submit-secret-pw";
const TEST_RCPT: &str = "bob@remote.ml10.test";
const DKIM_MASTER_HEX: &str = "1111111111111111111111111111111111111111111111111111111111111111";

struct SubmitChildGuard {
  child: Child,
  reaped: bool,
}

impl SubmitChildGuard {
  fn spawn(spec: &SubmitChildSpec) -> Self {
    Self {
      child: spawn_submit_child(spec).unwrap_or_else(|err| panic!("{err}")),
      reaped: false,
    }
  }

  fn terminate_and_reap(&mut self, budget: Duration) -> ExitStatus {
    let pid = self.child.id();
    Runtime::new()
      .expect("signal runtime")
      .block_on(Box::pin(async {
        current_driver().proc_kill(pid, ProcSignal::Terminate)
      }))
      .unwrap_or_else(|err| panic!("SIGTERM submit child {pid}: {err}"));
    let deadline = Instant::now() + budget;
    loop {
      match self.child.try_wait() {
        Ok(Some(status)) => {
          self.reaped = true;
          return status;
        }
        Ok(None) => {}
        Err(err) => panic!("poll submit child {pid}: {err}"),
      }
      assert!(
        Instant::now() < deadline,
        "submit child {pid} did not exit within {budget:?}"
      );
      thread::sleep(Duration::from_millis(50));
    }
  }
}

impl Drop for SubmitChildGuard {
  fn drop(&mut self) {
    if !self.reaped {
      let _ = self.child.kill();
      let _ = self.child.wait();
    }
  }
}

fn write_submit_conf_dir(conf_dir: &Path, submit_port: u16) -> Result<(), String> {
  fs::DirBuilder::new()
    .recursive(true)
    .mode(0o700)
    .create(conf_dir)
    .map_err(|err| format!("create {}: {err}", conf_dir.display()))?;
  fs::create_dir_all(conf_dir.join("mail")).map_err(|e| e.to_string())?;
  let tls_dir = conf_dir.join("tls");
  fs::create_dir_all(&tls_dir).map_err(|e| e.to_string())?;
  let cert_path = tls_dir.join("cert.pem");
  let key_path = tls_dir.join("key.pem");
  fs::write(&cert_path, FIXTURE_TLS_CERT_PEM).map_err(|e| e.to_string())?;
  fs::write(&key_path, FIXTURE_TLS_KEY_PEM).map_err(|e| e.to_string())?;
  fs::write(
    conf_dir.join("mail.nt"),
    format!(
      "hostname: mx2.ml10.example\nports:\n  - {submit_port}\ntls_cert_path: {}\n\
       tls_key_path: {}\nbucket_resource_id: 7\nmax_msg_byte: 1048576\n",
      cert_path.display(),
      key_path.display()
    ),
  )
  .map_err(|e| e.to_string())?;
  fs::write(conf_dir.join("mail").join("ip.nt"), "prefer_v6: true\n").map_err(|e| e.to_string())?;
  fs::write(conf_dir.join("dkim.nt"), format!("v1: {DKIM_MASTER_HEX}\n"))
    .map_err(|e| e.to_string())?;
  Ok(())
}

fn wait_pg_query_until<F, T>(pg_addr: SocketAddr, label: &str, budget: Duration, mut check: F) -> T
where
  F: FnMut(&mut wire::PgConn) -> Result<Option<T>, String>,
{
  let deadline = Instant::now() + budget;
  loop {
    let last = match wire::PgConn::connect(pg_addr, PG_USER, PG_PASSWORD, PG_DATABASE) {
      Ok(mut conn) => match check(&mut conn) {
        Ok(Some(found)) => {
          let _ = conn.close();
          return found;
        }
        Ok(None) => String::from("condition not yet met"),
        Err(err) => err,
      },
      Err(err) => err,
    };
    if Instant::now() >= deadline {
      panic!("{label} timed out within {budget:?}: {last}");
    }
    thread::sleep(Duration::from_millis(180));
  }
}

#[test]
fn ml10_sql_onboarding_submit_dkim_and_patrol_suspend_e2e() {
  let root = unique_dir("fullchain");
  let _guard = DirGuard(root.clone());
  let (uds_dir, _uds_guard) = short_uds_dir();

  // Node 1: storage + PG SQL + authoritative DNS + background verify patrol + inbound mail.
  let conf1 = root.join("conf1");
  let data1 = root.join("data1");
  let uds1 = uds_dir.join("a1.sock");
  let admin1 = free_tcp_addr();
  let peer1 = free_peer_block();
  let pg_addr = free_tcp_addr();
  let dns_port = reserve_tcp_udp_port();
  let inbound_port = free_tcp_port();
  let seed1 = ConfSeed {
    node_id: 31,
    data_dir: data1.clone(),
    admin_listen: admin1,
    admin_uds: uds1.clone(),
    peer_listen: peer1,
    pg_plain_listen: Some(pg_addr),
    dns_port: Some(dns_port),
    mail_port_li: vec![inbound_port],
  };
  // Disable `mail/ip.nt` on node1 so it does not spawn the background outbound loop
  // and race with `submit_child`'s manual `OUTBOX_PENDING` `send_direct` relay.
  write_conf_dir_with_mail_ip(&conf1, &seed1, false).unwrap_or_else(|err| panic!("{err}"));
  fs::write(
    conf1.join("dns-verify.nt"),
    "retry_backoff_ms:\n  - 100\n  - 100\n  - 100\n\
     init_backoff_ms:\n  - 100\n  - 100\n  - 100\n  - 100\n  - 100\n\
     soft_retry_ms: 100\nverified_recheck_ms: 200\n\
     degraded_recheck_ms: 200\ngrace_ms: 300\nmax_fail_cnt: 2\nnode_check_ms: 60000\n",
  )
  .expect("write fast dns-verify.nt");

  let spec1 = NodeChildSpec {
    node_id: 31,
    data_dir: data1,
    conf_dir: conf1,
    admin_listen: admin1,
    admin_uds: Some(uds1.clone()),
    peer_listen: peer1,
    pg_listen: Some(pg_addr),
    role_mode: ROLE_MODE_AUTO,
    adopt_fd3: false,
  };
  let mut node1 = NodeChild::spawn(&spec1, None);
  wait_socket(&uds1, Duration::from_secs(60));
  let init_resp = wire::send_uds_init(&uds1, PG_USER, PG_PASSWORD, u64::MAX)
    .unwrap_or_else(|err| panic!("node1 admin uds init: {err}"));
  assert!(init_resp.ok, "node1 init failed: {}", init_resp.message);
  let health = wait_health_200(admin1, Duration::from_secs(60));
  assert!(health.contains("200") && health.contains("ok"));
  wait_ok("authoritative dns port", Duration::from_secs(60), || {
    wire::probe_dns_port(dns_port)
  });

  // Verify via live PG SQL that `admin_uds` init seeded `anydb.mail_cname_base`.
  let base_name = wait_pg_scalar(
    pg_addr,
    PG_USER,
    PG_PASSWORD,
    PG_DATABASE,
    "SELECT base_domain_norm FROM anydb.mail_cname_base WHERE base_id = 1",
    Duration::from_secs(60),
  );
  assert_eq!(base_name.as_deref(), Some(ROOT_BASE));

  // Start the loopback SMTP capture sink for `SmtpClient` DKIM-signed delivery verification.
  let sink_listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind smtp sink");
  let sink_port = sink_listener.local_addr().expect("sink addr").port();
  let sink_thread = thread::spawn(move || run_smtp_sink_once(sink_listener));

  // Node 2: stateless Submit587 child on an unprivileged ephemeral loopback port.
  let conf2 = root.join("conf2");
  let submit_port = free_tcp_port();
  write_submit_conf_dir(&conf2, submit_port).unwrap_or_else(|err| panic!("{err}"));
  let ready_file = root.join("submit.ready");
  let mut node2 = SubmitChildGuard::spawn(&SubmitChildSpec {
    node_id: 32,
    conf_dir: conf2,
    admin_listen: free_tcp_addr(),
    peer1,
    submit_port,
    dns_port,
    sink_port,
    ready_file: ready_file.clone(),
    root_base: String::from(ROOT_BASE),
    domain_name: String::from(TEST_DOMAIN),
    local_part: String::from(TEST_LOCAL),
    password: String::from(TEST_MAIL_PASS),
    sink_rcpt: String::from(TEST_RCPT),
  });

  wait_ok("submit child ready", Duration::from_secs(90), || {
    if ready_file.exists() {
      Ok(())
    } else {
      Err(String::from("submit.ready missing"))
    }
  });
  let ready_txt = fs::read_to_string(&ready_file).expect("read submit.ready");
  let (tid_str, dom_id_str) = ready_txt.trim().split_once('|').expect("ready format");
  let tid: u64 = tid_str.parse().expect("tid");
  let domain_id: u64 = dom_id_str.parse().expect("domain_id");
  assert!(tid > 0 && domain_id > 0);

  // Verify inherited CNAME base, active sealed RSA DKIM secret, and account state via PG SQL.
  let mut pg = wire::PgConn::connect(pg_addr, PG_USER, PG_PASSWORD, PG_DATABASE)
    .unwrap_or_else(|err| panic!("pg connect: {err}"));
  let dom_rows = pg
    .query_rows(&format!(
      "SELECT domain_id, bind_mode, required_dns_records::text FROM anydb.mail_domain \
       WHERE domain_norm = '{TEST_DOMAIN}'"
    ))
    .expect("select mail_domain");
  assert_eq!(dom_rows.len(), 1);
  assert_eq!(dom_rows[0][0].as_deref(), Some(dom_id_str));
  assert_eq!(dom_rows[0][1].as_deref(), Some("3"));
  let dns_checklist = dom_rows[0][2]
    .as_deref()
    .expect("required_dns_records text");
  assert!(
    dns_checklist.contains(ROOT_BASE),
    "expected inherited CNAME base {ROOT_BASE} in required_dns_records: {dns_checklist}"
  );

  let dkim_secret_len_raw = pg
    .scalar(&format!(
      "SELECT octet_length(enc_secret) FROM anydb.mail_dkim_key \
       WHERE domain_id = {domain_id} AND state = 2"
    ))
    .expect("select mail_dkim_key")
    .expect("active dkim key row");
  let dkim_secret_len: usize = dkim_secret_len_raw.parse().expect("dkim len");
  // 256B RSA_PQ_LEN + 64B DKIM_ENVELOPE_OVERHEAD = 320B exact sealed blob.
  assert!(
    dkim_secret_len >= 320,
    "expected >=320B sealed RSA-2048 secret, got {dkim_secret_len}"
  );

  let acct_rows = pg
    .query_rows(&format!(
      "SELECT local_part_norm, send_enabled, enabled FROM anydb.mail_account \
       WHERE domain_id = {domain_id} AND local_part_norm = '{TEST_LOCAL}'"
    ))
    .expect("select mail_account");
  assert_eq!(acct_rows.len(), 1);
  assert_eq!(acct_rows[0][0].as_deref(), Some(TEST_LOCAL));
  assert_eq!(acct_rows[0][1].as_deref(), Some("t"));
  assert_eq!(acct_rows[0][2].as_deref(), Some("t"));
  let _ = pg.close();

  // Wait until node1's live `spawn_dns_verify_task` patrols `cust.ml10.example` against live DNS.
  let verified_row = wait_pg_query_until(
    pg_addr,
    "dns verify patrol marks domain VERIFIED",
    Duration::from_secs(60),
    |conn| {
      let rows = conn.query_rows(&format!(
        "SELECT send_verify_state, recv_verify_state, send_gate_ok, recv_gate_ok, ownership_ok, dkim_s1_ok, rp_ok, spf_ok, dmarc_ok, mx_ok, last_check_code, last_err_detail \
         FROM anydb.mail_domain_check WHERE domain_id = {domain_id}"
      ))?;
      let Some(row) = rows.into_iter().next() else {
        return Ok(None);
      };
      if row[0].as_deref() == Some("1")
        && row[1].as_deref() == Some("1")
        && row[2].as_deref() == Some("t")
      {
        Ok(Some(row))
      } else {
        Err(format!("pending row={row:?}"))
      }
    },
  );
  for flag in &verified_row[2..10] {
    assert_eq!(flag.as_deref(), Some("t"), "all DNS checks must pass");
  }

  // Exercise real STARTTLS + AUTH PLAIN rejection/acceptance + submission over Submit587.
  let submit_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), submit_port);
  let mailbox = format!("{TEST_LOCAL}@{TEST_DOMAIN}");
  let bad_auth = wire::base64_encode(format!("\0{mailbox}\0wrong-pass").as_bytes());
  let good_auth = wire::base64_encode(format!("\0{mailbox}\0{TEST_MAIL_PASS}").as_bytes());
  let submit_eml = format!(
    "From: Alice <{mailbox}>\r\nTo: Bob <{TEST_RCPT}>\r\nSubject: ml10-submit-dkim\r\n\
     Message-ID: <ml10-1@{TEST_DOMAIN}>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\n\
     hello from ephemeral submit 587\r\n.\r\n"
  );

  Runtime::new()
    .expect("submit tls runtime")
    .block_on(Box::pin(async {
      let connector = build_verified_connector().expect("verified tls connector");
      let mut cli = SmtpTlsClient::connect(submit_addr)
        .await
        .expect("connect submit 587");
      assert_eq!(cli.read_reply().await.expect("greet").0, 220);
      let (ehlo_code, ehlo_pre) = cli
        .cmd(b"EHLO mua.cust.ml10.example\r\n")
        .await
        .expect("ehlo");
      assert_eq!(ehlo_code, 250);
      assert!(ehlo_pre.contains("STARTTLS"));
      assert!(!ehlo_pre.contains("AUTH"));

      assert_eq!(cli.cmd(b"STARTTLS\r\n").await.expect("starttls").0, 220);
      cli
        .upgrade_tls(&connector, "anydb.local")
        .await
        .expect("tls upgrade");
      let (ehlo2_code, ehlo_post) = cli
        .cmd(b"EHLO mua.cust.ml10.example\r\n")
        .await
        .expect("post-tls ehlo");
      assert_eq!(ehlo2_code, 250);
      assert!(!ehlo_post.contains("STARTTLS"));
      assert!(ehlo_post.contains("AUTH PLAIN LOGIN"));

      assert_eq!(
        cli
          .cmd(format!("MAIL FROM:<{mailbox}>\r\n").as_bytes())
          .await
          .expect("unauth mail from")
          .0,
        530
      );
      assert_eq!(
        cli
          .cmd(format!("AUTH PLAIN {bad_auth}\r\n").as_bytes())
          .await
          .expect("bad auth")
          .0,
        535
      );
      assert_eq!(
        cli
          .cmd(format!("AUTH PLAIN {good_auth}\r\n").as_bytes())
          .await
          .expect("good auth")
          .0,
        235
      );
      assert_eq!(
        cli
          .cmd(format!("MAIL FROM:<{mailbox}>\r\n").as_bytes())
          .await
          .expect("mail from")
          .0,
        250
      );
      assert_eq!(
        cli
          .cmd(format!("RCPT TO:<{TEST_RCPT}>\r\n").as_bytes())
          .await
          .expect("rcpt to")
          .0,
        250
      );
      assert_eq!(cli.cmd(b"DATA\r\n").await.expect("data").0, 354);
      assert_eq!(
        cli.cmd(submit_eml.as_bytes()).await.expect("data dot").0,
        250
      );
      assert_eq!(cli.cmd(b"QUIT\r\n").await.expect("quit").0, 221);
    }));

  // Confirm the submitted message landed in `anydb.mail_outbox` via PG SQL.
  let outbox_rows = wait_pg_query_until(
    pg_addr,
    "mail_outbox records authenticated submission",
    Duration::from_secs(30),
    |conn| {
      let rows = conn.query_rows(&format!(
        "SELECT domain_id, envelope_from, rcpt_domain FROM anydb.mail_outbox \
         WHERE domain_id = {domain_id}"
      ))?;
      Ok((!rows.is_empty()).then_some(rows))
    },
  );
  assert_eq!(outbox_rows[0][1].as_deref(), Some(mailbox.as_str()));
  assert_eq!(outbox_rows[0][2].as_deref(), Some("remote.ml10.test"));

  // Receive the DKIM-signed RFC 5322 email from node2's outbound client and verify DKIM against live DNS.
  let delivered_eml = sink_thread
    .join()
    .expect("sink thread panicked")
    .unwrap_or_else(|err| panic!("smtp sink failed: {err}"));
  let delivered_text = String::from_utf8_lossy(&delivered_eml);
  assert!(
    delivered_text.contains("DKIM-Signature:") && delivered_text.contains(TEST_DOMAIN),
    "delivered email must carry a DKIM-Signature header: {delivered_text}"
  );

  let dkim_report = Runtime::new()
    .expect("dkim verify runtime")
    .block_on(Box::pin(async {
      let verifier = DnsAuthVerifier::new(LiveUdpDns { port: dns_port });
      verifier
        .verify_report(&InboundAuthInput {
          peer: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 2525),
          helo: "mx2.ml10.example",
          sender: &mailbox,
          raw_eml: &delivered_eml,
        })
        .await
    }));
  assert_ne!(
    dkim_report.mask & AUTH_MASK_DKIM_PASS,
    0,
    "DKIM signature must verify against live authoritative DNS: {dkim_report:?}"
  );
  assert!(
    dkim_report
      .dkim_passed_domains
      .iter()
      .any(|dom| dom == TEST_DOMAIN),
    "expected {TEST_DOMAIN} in verified DKIM domains: {:?}",
    dkim_report.dkim_passed_domains
  );

  // Direct SQL mutation of the control-plane-only DNS table is rejected.
  let mut pg_tamper = wire::PgConn::connect(pg_addr, PG_USER, PG_PASSWORD, PG_DATABASE)
    .unwrap_or_else(|err| panic!("pg tamper connect: {err}"));
  let denied = pg_tamper
    .exec(&format!(
      "DELETE FROM anydb.dns_record WHERE owner_norm = 's1._domainkey.{TEST_DOMAIN}'"
    ))
    .expect_err("direct DELETE on dns_record must be rejected");
  assert!(denied.contains("42501"), "expected 42501, got {denied}");
  let dkim_record_id = pg_tamper
    .scalar(&format!(
      "SELECT record_id FROM anydb.dns_record \
       WHERE owner_norm = 's1._domainkey.{TEST_DOMAIN}'"
    ))
    .expect("select dkim dns_record id")
    .expect("active dkim dns_record missing");
  let tamper_result = pg_tamper
    .scalar(&format!(
      "SELECT anydb.dns_record_rm({dkim_record_id})::text"
    ))
    .expect("control-plane dns_record_rm failed")
    .expect("empty dns_record_rm result");
  assert!(
    tamper_result.contains("\"removed\":true"),
    "unexpected dns_record_rm response: {tamper_result}"
  );
  let _ = pg_tamper.close();

  wait_ok(
    "tampered DKIM CNAME vanishes from live DNS",
    Duration::from_secs(30),
    || {
      let txt = wire::dns_txt_follow_cname(dns_port, &format!("s1._domainkey.{TEST_DOMAIN}"))?;
      if txt.is_empty() {
        Ok(())
      } else {
        Err(format!("stale DKIM TXT still served: {txt:?}"))
      }
    },
  );

  // Wait for node1's `spawn_dns_verify_task` to transition `Verified -> Degraded -> Suspended` (`send_gate_ok = false`).
  let suspended_row = wait_pg_query_until(
    pg_addr,
    "dns verify patrol suspends domain",
    Duration::from_secs(60),
    |conn| {
      let rows = conn.query_rows(&format!(
        "SELECT send_verify_state, send_gate_ok, last_check_code FROM anydb.mail_domain_check \
         WHERE domain_id = {domain_id}"
      ))?;
      let Some(row) = rows.into_iter().next() else {
        return Ok(None);
      };
      if row[0].as_deref() == Some("3") && row[1].as_deref() == Some("f") {
        Ok(Some(row))
      } else {
        Ok(None)
      }
    },
  );
  let check_code: u16 = suspended_row[2]
    .as_deref()
    .expect("last_check_code")
    .parse()
    .expect("parse last_check_code");
  assert_ne!(
    check_code & 0x0002,
    0,
    "DIAG_DKIM bit must be recorded in last_check_code: {check_code:#x}"
  );

  // Confirm Submit587 now rejects the previously valid credentials with 535.
  Runtime::new()
    .expect("rejected auth runtime")
    .block_on(Box::pin(async {
      let connector = build_verified_connector().expect("verified tls connector");
      let mut cli = SmtpTlsClient::connect(submit_addr)
        .await
        .expect("reconnect submit 587");
      assert_eq!(cli.read_reply().await.expect("greet").0, 220);
      assert_eq!(
        cli
          .cmd(b"EHLO mua.cust.ml10.example\r\n")
          .await
          .expect("ehlo")
          .0,
        250
      );
      assert_eq!(cli.cmd(b"STARTTLS\r\n").await.expect("starttls").0, 220);
      cli
        .upgrade_tls(&connector, "anydb.local")
        .await
        .expect("tls upgrade");
      assert_eq!(
        cli
          .cmd(b"EHLO mua.cust.ml10.example\r\n")
          .await
          .expect("post-tls ehlo")
          .0,
        250
      );
      assert_eq!(
        cli
          .cmd(format!("AUTH PLAIN {good_auth}\r\n").as_bytes())
          .await
          .expect("suspended auth must reject")
          .0,
        535
      );
      assert_eq!(cli.cmd(b"QUIT\r\n").await.expect("quit").0, 221);
    }));

  // Verify `sys/mail#*` transition alert rows (`dns_degraded` + `send_suspended`) in `anydb.outbox` via PG SQL.
  let alert_rows = wait_pg_query_until(
    pg_addr,
    "sys/mail alert rows in anydb.outbox",
    Duration::from_secs(30),
    |conn| {
      let rows = conn.query_rows("SELECT payload FROM anydb.outbox ORDER BY event_id")?;
      let mut kinds = Vec::new();
      for row in rows {
        if let Some(raw) = row.first().and_then(|c| c.as_deref()) {
          let bytes = wire::decode_pg_bytea(raw)?;
          let entry = OutboxEntry {
            payload: bytes,
            ..OutboxEntry::default()
          };
          let env = entry.decode_envelope().map_err(|err| err.to_string())?;
          if env.source_path == format!("sys/mail/{TEST_DOMAIN}") {
            assert!(env.is_alert_rule, "expected alert rule flag on sys/mail");
            kinds.push(env.event_kind);
          }
        }
      }
      if kinds.iter().any(|k| k == "dns_degraded") && kinds.iter().any(|k| k == "send_suspended") {
        Ok(Some(kinds))
      } else {
        Ok(None)
      }
    },
  );
  assert!(
    alert_rows.contains(&String::from("dns_degraded"))
      && alert_rows.contains(&String::from("send_suspended")),
    "expected dns_degraded and send_suspended alerts, got {alert_rows:?}"
  );

  // Stop the stateless gateway before the storage primary.
  let st2 = node2.terminate_and_reap(Duration::from_secs(60));
  assert!(
    st2.success(),
    "submit gateway child exited abnormally: {st2:?}"
  );
  let st1 = node1.terminate_and_reap(Duration::from_secs(60));
  assert!(
    st1.success(),
    "storage/dns/pg node1 exited abnormally: {st1:?}"
  );
}

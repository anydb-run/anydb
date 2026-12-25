//! Compile-time DNS and mail service wiring tests.
#![cfg(any(feature = "dns", feature = "mail_send"))]

use std::{env, fs, path::PathBuf, process};

use anydb_mock_kv::MemKvStore;
use anydb_spi_type::EngineId;
#[cfg(feature = "mail_send")]
use anydb_spi_type::TenantId;
use anydb_srv::service::{PreloadedServices, service_engine_hub, validate_startup_for};
#[cfg(feature = "mail_send")]
use hio::MockRuntime;

fn temp_dir(tag: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("anydb_srv_{tag}_{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(dir.join("mail")).expect("temp dir");
  dir
}

#[test]
fn service_config_loads_dns_mail_and_local_send_gate() {
  let dir = temp_dir("cfg");
  #[cfg(feature = "dns")]
  {
    fs::write(
      dir.join("dns.nt"),
      "listen_addr: [::]:5300\nlisten_port: 5300\nroot_base: base.example\n",
    )
    .expect("dns.nt");
    fs::write(
      dir.join("dns-verify.nt"),
      "max_fail_cnt: 4\ngrace_ms: 120000\n",
    )
    .expect("dns-verify.nt");
  }
  #[cfg(feature = "mail_send")]
  fs::write(
    dir.join("mail.nt"),
    "hostname: mx1.example.test\nports: 2525\nbucket_resource_id: 7\n",
  )
  .expect("mail.nt");
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  fs::write(
    dir.join("dkim.nt"),
    "v1: 1111111111111111111111111111111111111111111111111111111111111111\n",
  )
  .expect("dkim.nt");
  let cfg = PreloadedServices::load(&dir, cfg!(feature = "dns"), cfg!(feature = "mail_send"))
    .expect("load config");
  assert!(!cfg.is_empty());
  validate_startup_for(&dir, cfg!(feature = "dns"), cfg!(feature = "mail_send"))
    .expect("validate_startup_for");
  #[cfg(feature = "dns")]
  {
    let dns = cfg.dns.as_ref().expect("dns preloaded");
    let verify = cfg.verify.as_ref().expect("verify preloaded");
    assert_eq!(dns.listen_port, 5300);
    assert_eq!(dns.listen_addr, "[::]:5300");
    assert_eq!(verify.max_fail_cnt, 4);
  }
  #[cfg(feature = "mail_send")]
  {
    let mail = cfg.mail.as_ref().expect("mail preloaded");
    assert_eq!(mail.hostname, "mx1.example.test");
    assert_eq!(mail.port_li, vec![2525]);
  }
  assert!(!cfg.local_send_enabled);
  fs::write(dir.join("mail").join("ip.nt"), "prefer_v6: true\n").expect("ip.nt");
  let reloaded = PreloadedServices::load(&dir, cfg!(feature = "dns"), cfg!(feature = "mail_send"))
    .expect("reload");
  #[cfg(feature = "mail_send")]
  assert!(reloaded.local_send_enabled);
  #[cfg(not(feature = "mail_send"))]
  assert!(!reloaded.local_send_enabled);
  let _ = fs::remove_dir_all(&dir);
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
    Err(anydb_spi_tenant::Error::EngineNotRegistered)
  );
}

#[cfg(feature = "mail_send")]
#[test]
fn init_root_mail_base_is_idempotent() {
  use anydb_mail_core::MailPlane;
  use anydb_mock_obj::MemObjStore;
  use anydb_srv::service::init_root_mail_base;

  let rt = MockRuntime::new().expect("runtime");
  rt.block_on(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    init_root_mail_base(store.clone(), obj.clone(), "base.example", 1)
      .await
      .expect("init base");
    init_root_mail_base(store.clone(), obj.clone(), "base.example", 2)
      .await
      .expect("idempotent base");
    let mail_plane = MailPlane::new(store, obj).expect("mail plane");
    let base = mail_plane
      .get_cname_base(TenantId::ROOT, 1)
      .await
      .expect("read")
      .expect("root base");
    assert_eq!(base.base_domain_norm, "base.example");
    assert!(base.ns_verified);
  });
}

#[cfg(feature = "dns")]
#[test]
fn multi_core_dns_and_reuseport_listeners_bind_same_port_without_eaddrinuse() {
  use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};

  use anydb_dns_server::DnsServerConfig;
  use anydb_net::Shutdown;
  use anydb_srv::service::spawn_dns_listeners;
  use hio::rt::run_each_unpinned_with;

  let probe = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("probe ephemeral port");
  let port = probe.local_addr().expect("probe addr").port();
  drop(probe);

  let outcome_li = run_each_unpinned_with(
    2,
    |_idx, _cpu, builder| builder,
    move |_ctx| async move {
      let stop = Shutdown::new();
      let dns_cfg = DnsServerConfig {
        listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, port)).to_string(),
        listen_port: port,
        ..DnsServerConfig::default()
      };
      let handle_li =
        spawn_dns_listeners(MemKvStore::new(), &stop, dns_cfg).expect("reuseport dns bind");
      stop.trigger();
      for handle in handle_li {
        handle.await.expect("join").expect("dns listener exit");
      }
      Ok::<(), String>(())
    },
  )
  .expect("run_each_unpinned_with");
  for outcome in outcome_li {
    outcome.expect("worker succeeded");
  }
}

#[cfg(feature = "mail_send")]
#[test]
fn multi_core_smtp_reuseport_listeners_bind_same_port_without_eaddrinuse() {
  use std::net::{Ipv4Addr, TcpListener as StdTcpListener};

  use anydb_mail_server::MailServerConfig;
  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_srv::service::spawn_mail_listeners_with_gate;
  use hio::rt::run_each_unpinned_with;

  let probe = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("probe ephemeral port");
  let port = probe.local_addr().expect("probe addr").port();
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
      .expect("reuseport smtp bind");
      assert_eq!(handle_li.len(), 1);
      stop.trigger();
      for handle in handle_li {
        handle.await.expect("join").expect("smtp listener exit");
      }
      Ok::<(), String>(())
    },
  )
  .expect("run_each_unpinned_with");
  for outcome in outcome_li {
    outcome.expect("worker succeeded");
  }
}

#[cfg(feature = "dns")]
#[test]
fn dns_listener_rejects_unqualified_address_without_implicit_port_fallback() {
  use anydb_dns_server::DnsServerConfig;
  use anydb_net::Shutdown;
  use anydb_srv::{error::Error as SrvError, service::spawn_dns_listeners};
  use hio::Runtime;

  Runtime::new().expect("rt").block_on(async {
    let stop = Shutdown::new();
    let bad_cfg = DnsServerConfig {
      listen_addr: String::from("127.0.0.1"),
      listen_port: 5300,
      ..DnsServerConfig::default()
    };
    let err = spawn_dns_listeners(MemKvStore::new(), &stop, bad_cfg)
      .err()
      .expect("bare host without port must fail instead of falling back");
    assert!(matches!(
      err,
      SrvError::Invalid(ref msg) if msg.contains("invalid dns listen address")
    ));
  });
}

#[cfg(feature = "mail_send")]
#[test]
fn inbound_five_recipients_same_tenant_prepares_tenant_once() {
  use core::{cell::RefCell, time::Duration};
  use std::{
    io::{BufRead, BufReader, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener, TcpStream as StdTcpStream},
    thread::sleep as std_sleep,
  };

  use anydb_mail_core::{CreateAccountReq, MailPlane};
  use anydb_mail_server::MailServerConfig;
  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_spi_type::EngineMask;
  use anydb_srv::service::{InboundTenantPrep, prepare_inbound_tenants, spawn_mail_listeners};
  use anydb_tenant::TenantPlane;

  struct CountingPrep(RefCell<Vec<TenantId>>);

  impl InboundTenantPrep for CountingPrep {
    async fn prepare_tenant_id(&self, tenant_id: TenantId) -> Result<(), anydb_mail_server::Error> {
      self.0.borrow_mut().push(tenant_id);
      Ok(())
    }
  }

  let rt = hio::Runtime::new().expect("rt");
  rt.block_on(async {
    let t1 = TenantId::new(1001).expect("t1");
    let t2 = TenantId::new(1002).expect("t2");
    let spy = CountingPrep(RefCell::new(Vec::new()));
    prepare_inbound_tenants(&spy, [t1, t1, t1, t1, t1])
      .await
      .expect("5 same-tenant recipients");
    assert_eq!(
      *spy.0.borrow(),
      vec![t1],
      "5 recipients of one tenant must trigger prepare_tenant only once"
    );

    spy.0.borrow_mut().clear();
    prepare_inbound_tenants(&spy, [t1, t2, t1, t2, t1])
      .await
      .expect("mixed-tenant recipients");
    assert_eq!(*spy.0.borrow(), vec![t1, t2]);

    // Real single inbound SMTP transaction targeting 5 recipients in one tenant over dual-stack bind.
    let probe = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("probe smtp port");
    let smtp_port = probe.local_addr().expect("probe addr").port();
    drop(probe);

    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let tp = TenantPlane::new(kv.clone()).expect("tenant plane");
    tp.bootstrap_root(EngineMask::ALL).await.expect("root");
    let tenant = tp
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "multi-rcpt", None)
      .await
      .expect("create tenant");
    let tid = TenantId::new(tenant.tenant_id).expect("tid");
    let mp = MailPlane::new(kv.clone(), obj.clone()).expect("mail plane");
    let pool = mp
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("create ip pool");
    let (dom, _) = mp
      .create_domain(tid, "multi.example", 1, pool.pool_id, 1)
      .await
      .expect("create domain");
    mp.verify_domain(tid, dom.domain_id, 2)
      .await
      .expect("verify domain");
    for user in ["u1", "u2", "u3", "u4", "u5"] {
      mp.create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: user,
        password: b"pass",
        principal_id: Some(1),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("create account");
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
    )
    .expect("spawn smtp");

    let send_res = hio::spawn_blocking(move || -> Result<(), String> {
      let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, smtp_port));
      let mut stream = None;
      for _ in 0..50 {
        if let Ok(s) = StdTcpStream::connect_timeout(&addr, Duration::from_secs(1)) {
          let _ = s.set_read_timeout(Some(Duration::from_secs(3)));
          let _ = s.set_write_timeout(Some(Duration::from_secs(3)));
          stream = Some(s);
          break;
        }
        std_sleep(Duration::from_millis(20));
      }
      let mut w = stream.ok_or_else(|| String::from("connect timeout"))?;
      let mut r = BufReader::new(w.try_clone().map_err(|e| e.to_string())?);
      let read_reply = |reader: &mut BufReader<StdTcpStream>| -> Result<String, String> {
        let mut line = String::new();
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
      };
      let greeting = read_reply(&mut r)?;
      if !greeting.starts_with("220 ") {
        return Err(greeting);
      }
      for cmd in [
        "EHLO test.local\r\n",
        "MAIL FROM:<sender@outside.test>\r\n",
        "RCPT TO:<u1@multi.example>\r\n",
        "RCPT TO:<u2@multi.example>\r\n",
        "RCPT TO:<u3@multi.example>\r\n",
        "RCPT TO:<u4@multi.example>\r\n",
        "RCPT TO:<u5@multi.example>\r\n",
        "DATA\r\n",
      ] {
        w.write_all(cmd.as_bytes()).map_err(|e| e.to_string())?;
        let resp = read_reply(&mut r)?;
        if !(resp.starts_with("250 ") || resp.starts_with("354 ")) {
          return Err(resp);
        }
      }
      w.write_all(b"From: <sender@outside.test>\r\nSubject: multi\r\n\r\nhello all 5\r\n.\r\n")
        .map_err(|e| e.to_string())?;
      let done = read_reply(&mut r)?;
      if !done.starts_with("250 ") {
        return Err(done);
      }
      let _ = w.write_all(b"QUIT\r\n");
      Ok(())
    })
    .await
    .expect("join blocking smtp client");
    send_res.expect("5-recipient SMTP delivery succeeded");

    stop.trigger();
    for h in handles {
      h.await.expect("join").expect("smtp stop ok");
    }
  });
}

#[cfg(feature = "mail_send")]
#[test]
fn submission_ports_465_and_587_reject_plaintext_startup_without_tls_certs() {
  use anydb_mail_core::DkimKeyring;
  use anydb_mail_server::MailServerConfig;
  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_srv::{error::Error as SrvError, service::spawn_mail_listeners_with_gate};

  hio::Runtime::new().expect("rt").block_on(async {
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
      let err = spawn_mail_listeners_with_gate(
        MemKvStore::new(),
        MemObjStore::new(),
        &stop,
        cfg,
        None,
        keyring.clone(),
      )
      .err()
      .expect("submission port without TLS cert/key must fail before binding");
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
    let err = spawn_mail_listeners_with_gate(
      MemKvStore::new(),
      MemObjStore::new(),
      &stop,
      mixed_cfg,
      None,
      keyring,
    )
    .err()
    .expect("missing PEM files must fail fast before binding");
    assert!(matches!(
      err,
      SrvError::Invalid(ref msg) if msg.contains("tls load failed")
    ));
  });
}

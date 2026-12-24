//! Compile-time DNS and mail service wiring tests.
#![cfg(any(feature = "dns", feature = "mail_send"))]

use std::{env, fs, path::PathBuf, process};

use anydb_mock_kv::MemKvStore;
use anydb_spi_type::EngineId;
#[cfg(feature = "mail_send")]
use anydb_spi_type::TenantId;
use anydb_srv::service::{load_mail_dns_cfg, service_engine_hub};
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
      "listen_addr: '[::]:5300'\nlisten_port: 5300\nroot_base: base.example\n",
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
    "hostname: mx1.example.test\nports: 2525\n",
  )
  .expect("mail.nt");
  let cfg = load_mail_dns_cfg(&dir).expect("load config");
  #[cfg(feature = "dns")]
  {
    assert_eq!(cfg.dns.listen_port, 5300);
    assert_eq!(cfg.verify.max_fail_cnt, 4);
  }
  #[cfg(feature = "mail_send")]
  {
    assert_eq!(cfg.mail.hostname, "mx1.example.test");
    assert_eq!(cfg.mail.port_li, vec![2525]);
  }
  assert!(!cfg.local_send_enabled);
  fs::write(dir.join("mail").join("ip.nt"), "prefer_v6: true\n").expect("ip.nt");
  assert!(
    load_mail_dns_cfg(&dir)
      .expect("load config")
      .local_send_enabled
  );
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
    assert!(
      hub
        .validate_resource_name(EngineId::DNS, "example.test")
        .is_ok()
    );
  }
  #[cfg(feature = "mail_send")]
  {
    assert!(mask.contains(EngineId::MAIL));
    assert!(hub.is_registered(EngineId::MAIL));
    assert!(
      hub
        .validate_resource_name(EngineId::MAIL, "example.test")
        .is_ok()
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
  use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};

  use hio::{rt::run_each_unpinned_with, tcp::TcpListener};

  let probe = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("probe ephemeral port");
  let port = probe.local_addr().expect("probe addr").port();
  drop(probe);

  let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
  let outcome_li = run_each_unpinned_with(
    2,
    |_idx, _cpu, builder| builder,
    move |_ctx| async move {
      let core = hio::current_net_core();
      let listener = TcpListener::bind_reused(core, addr).expect("reuseport smtp tcp bind");
      drop(listener);
      Ok::<(), String>(())
    },
  )
  .expect("run_each_unpinned_with");
  for outcome in outcome_li {
    outcome.expect("worker succeeded");
  }
}

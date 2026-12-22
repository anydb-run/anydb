//! Compile-time DNS and mail service wiring tests.

use std::{env, fs, path::PathBuf, process};

use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::{EngineId, TenantId};
use anydb_srv::service::{init_root_mail_base, load_mail_dns_cfg, service_engine_hub};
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
  fs::write(
    dir.join("dns.nt"),
    "listen_addr: '[::]:5300'\nlisten_port: 5300\nroot_base: base.example\n",
  )
  .expect("dns.nt");
  fs::write(
    dir.join("mail.nt"),
    "hostname: mx1.example.test\nports: 2525\n",
  )
  .expect("mail.nt");
  fs::write(
    dir.join("dns-verify.nt"),
    "max_fail_cnt: 4\ngrace_ms: 120000\n",
  )
  .expect("dns-verify.nt");
  let cfg = load_mail_dns_cfg(&dir).expect("load config");
  assert_eq!(cfg.dns.listen_port, 5300);
  assert_eq!(cfg.verify.max_fail_cnt, 4);
  assert_eq!(cfg.mail.hostname, "mx1.example.test");
  assert_eq!(cfg.mail.port_li, vec![2525]);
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
fn service_engine_hub_registers_dns_and_mail() {
  let hub = service_engine_hub();
  assert!(hub.is_registered(EngineId::DNS));
  assert!(hub.is_registered(EngineId::MAIL));
  assert!(
    hub
      .validate_resource_name(EngineId::DNS, "example.test")
      .is_ok()
  );
  assert!(
    hub
      .validate_resource_name(EngineId::MAIL, "example.test")
      .is_ok()
  );
}

#[test]
fn init_root_mail_base_is_idempotent() {
  let rt = MockRuntime::new().expect("runtime");
  rt.block_on(async {
    let store = MemKvStore::new();
    init_root_mail_base(store.clone(), "base.example", 1)
      .await
      .expect("init base");
    init_root_mail_base(store.clone(), "base.example", 2)
      .await
      .expect("idempotent base");
    let plane = anydb_dns_core::DnsPlane::new(store).expect("plane");
    let base = plane
      .get_cname_base(TenantId::ROOT, 1)
      .await
      .expect("read")
      .expect("root base");
    assert_eq!(base.base_domain_norm, "base.example");
    assert!(base.ns_verified);
  });
}

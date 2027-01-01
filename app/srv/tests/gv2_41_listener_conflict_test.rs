//! Regression tests for `GV2_41`: peer `+1`/`+2` offset port conflict checks,
//! `dns.nt` / `mail.nt` / `forward_http_listen` cross-validation, implicit mail role
//! handling, and zero leaked tasks when `bind_mail_http` fails to bind.

use std::error;
#[cfg(feature = "mail_send")]
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener as StdTcpListener},
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

#[cfg(feature = "mail_send")]
use anydb_spi_type::EngineId;
#[cfg(feature = "mail_send")]
use anydb_srv::config::{DaemonCfg, build_cfg_from_dir};
#[cfg(feature = "mail_send")]
use anydb_srv::role::NodeRole;
use anydb_srv::{
  config::{FileCfg, build_cfg, configure_cmd},
  error::{Error, Result as SrvResult},
};
use clap_args::clap::Command;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

#[cfg(feature = "mail_send")]
static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

#[cfg(feature = "mail_send")]
struct TempDir(PathBuf);

#[cfg(feature = "mail_send")]
impl TempDir {
  fn new(tag: &str) -> TestResult<Self> {
    let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("anydb_gv2_41_{tag}_{}_{seq}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

#[cfg(feature = "mail_send")]
impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[cfg(feature = "mail_send")]
fn free_tcp_port() -> TestResult<u16> {
  let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  Ok(listener.local_addr()?.port())
}

fn assert_invalid<T>(res: SrvResult<T>, ctx: &str) -> TestResult {
  match res {
    Err(Error::Invalid(_)) => Ok(()),
    Err(other) => Err(format!("{ctx}: expected Error::Invalid, got {other:?}").into()),
    Ok(_) => Err(format!("{ctx}: expected Error::Invalid, got Ok").into()),
  }
}

#[test]
fn peer_plus_1_and_plus_2_conflicts_are_rejected() -> TestResult {
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;

  // admin_listen colliding with peer+1 or peer+2 must return Error::Invalid.
  for offset in [1_u16, 2_u16] {
    let file: FileCfg = serde_nt::from_str(&format!(
      "\
admin_listen: 127.0.0.1:{}
pg:
  enabled: false
node:
  peer_listen: 127.0.0.1:19000
",
      19_000 + offset
    ))?;
    assert_invalid(
      build_cfg(&matches, file),
      &format!("admin_listen on peer+{offset}"),
    )?;
  }

  // Enabled engine listener colliding with peer+1 must return Error::Invalid.
  if cfg!(feature = "role-sql") {
    let file: FileCfg = serde_nt::from_str(
      "\
admin_listen: 127.0.0.1:19100
pg:
  enabled: true
  plain_listen: 127.0.0.1:19001
node:
  peer_listen: 127.0.0.1:19000
",
    )?;
    assert_invalid(build_cfg(&matches, file), "pg plain_listen on peer+1")?;
  }

  // S3 listener colliding with peer+2 must return Error::Invalid.
  let s3_file: FileCfg = serde_nt::from_str(
    "\
admin_listen: 127.0.0.1:19100
pg:
  enabled: false
node:
  peer_listen: 127.0.0.1:19000
  s3_enabled: true
  s3_listen: 127.0.0.1:19002
",
  )?;
  assert_invalid(build_cfg(&matches, s3_file), "s3_listen on peer+2")?;

  // Distinct peer IPs sharing the same base port succeed, while peer+1 overlap fails.
  let shared_ok: FileCfg = serde_nt::from_str(
    "\
admin_listen: 127.0.0.1:19100
pg:
  enabled: false
node:
  peer_listen_li:
    - 127.0.0.1:19000
    - 127.0.0.2:19000
",
  )?;
  build_cfg(&matches, shared_ok)?;

  let peer_overlap: FileCfg = serde_nt::from_str(
    "\
admin_listen: 127.0.0.1:19100
pg:
  enabled: false
node:
  peer_listen_li:
    - 127.0.0.1:19000
    - 127.0.0.2:19001
",
  )?;
  assert_invalid(
    build_cfg(&matches, peer_overlap),
    "second peer_listen_li on first peer+1",
  )?;
  Ok(())
}

#[cfg(feature = "mail_send")]
#[test]
fn dir_cfg_checks_mail_smtp_forward_http_dns_and_peer_offsets() -> TestResult {
  let tmp = TempDir::new("dir_matrix")?;
  let dir = tmp.path();
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;

  let write_base_node = |admin_port: u16, peer_port: u16| -> TestResult {
    fs::write(
      dir.join("node.nt"),
      format!(
        "\
node_id: 1
admin_listen: 127.0.0.1:{admin_port}
peer_listen: 127.0.0.1:{peer_port}
"
      ),
    )?;
    fs::write(dir.join("pg.nt"), "enabled: false\n")?;
    Ok(())
  };

  // forward_http_listen vs peer+1 and peer+2.
  write_base_node(19_100, 19_000)?;
  for offset in [1_u16, 2_u16] {
    fs::write(
      dir.join("mail.nt"),
      format!(
        "\
hostname: mx.example.test
ports:
  - 19225
forward_http_listen: 127.0.0.1:{}
",
        19_000 + offset
      ),
    )?;
    assert_invalid(
      build_cfg_from_dir(&matches, dir),
      &format!("forward_http_listen vs peer+{offset}"),
    )?;
  }

  // forward_http_listen vs admin_listen.
  fs::write(
    dir.join("mail.nt"),
    "\
hostname: mx.example.test
ports:
  - 19225
forward_http_listen: 127.0.0.1:19100
",
  )?;
  assert_invalid(
    build_cfg_from_dir(&matches, dir),
    "forward_http_listen vs admin_listen",
  )?;

  // forward_http_listen vs mail.nt port_li (SMTP).
  fs::write(
    dir.join("mail.nt"),
    "\
hostname: mx.example.test
ports:
  - 19225
  - 19587
forward_http_listen: 127.0.0.1:19587
",
  )?;
  assert_invalid(
    build_cfg_from_dir(&matches, dir),
    "forward_http_listen vs mail_cfg.port_li",
  )?;

  // mail.nt port_li (SMTP) vs peer+1, peer+2, and admin_listen.
  for bad_smtp in [19_001_u16, 19_002, 19_100] {
    fs::write(
      dir.join("mail.nt"),
      format!(
        "\
hostname: mx.example.test
ports:
  - {bad_smtp}
"
      ),
    )?;
    assert_invalid(
      build_cfg_from_dir(&matches, dir),
      &format!("mail_cfg.port_li {bad_smtp} vs peer/admin"),
    )?;
  }

  #[cfg(feature = "dns")]
  {
    // dns.nt vs peer+1 and admin_listen.
    fs::write(
      dir.join("mail.nt"),
      "enabled: false\nhostname: mx.example.test\n",
    )?;
    for bad_dns in [19_001_u16, 19_100] {
      fs::write(
        dir.join("dns.nt"),
        format!("listen_addr: 127.0.0.1:{bad_dns}\n"),
      )?;
      assert_invalid(
        build_cfg_from_dir(&matches, dir),
        &format!("dns.nt port {bad_dns} vs peer+1/admin"),
      )?;
    }

    // dns.nt vs forward_http_listen and mail_cfg.port_li.
    fs::write(dir.join("dns.nt"), "listen_addr: 127.0.0.1:19053\n")?;
    fs::write(
      dir.join("mail.nt"),
      "\
hostname: mx.example.test
ports:
  - 19225
forward_http_listen: 127.0.0.1:19053
",
    )?;
    assert_invalid(
      build_cfg_from_dir(&matches, dir),
      "forward_http_listen vs dns.nt listen_addr",
    )?;

    fs::write(
      dir.join("mail.nt"),
      "\
hostname: mx.example.test
ports:
  - 19053
",
    )?;
    assert_invalid(
      build_cfg_from_dir(&matches, dir),
      "mail_cfg.port_li vs dns.nt listen_addr",
    )?;

    // Explicit dns.nt listen_addr must not reserve default port 53 when listen_port is omitted.
    fs::write(dir.join("dns.nt"), "listen_addr: 127.0.0.1:19053\n")?;
    fs::write(
      dir.join("mail.nt"),
      "\
enabled: true
hostname: mx.example.test
ports:
  - 19225
forward_http_listen: 127.0.0.1:53
",
    )?;
    build_cfg_from_dir(&matches, dir)?;

    // Explicit dns.nt listen_port is also checked against forward_http_listen.
    fs::write(dir.join("dns.nt"), "listen_port: 19054\n")?;
    fs::write(
      dir.join("mail.nt"),
      "\
hostname: mx.example.test
ports:
  - 19225
forward_http_listen: 127.0.0.1:19054
",
    )?;
    assert_invalid(
      build_cfg_from_dir(&matches, dir),
      "forward_http_listen vs dns.nt listen_port",
    )?;
  }

  Ok(())
}

#[cfg(feature = "mail_send")]
#[test]
fn implicit_and_role_gated_mail_validation_matches_role_rs() -> TestResult {
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;

  let make_cfg = |role_li: &[&str]| -> TestResult<DaemonCfg> {
    let roles_yaml = if role_li.is_empty() {
      String::new()
    } else {
      let items: String = role_li.iter().map(|r| format!("  - {r}\n")).collect();
      format!("role_li:\n{items}")
    };
    let file: FileCfg = serde_nt::from_str(&format!(
      "\
admin_listen: 127.0.0.1:19100
pg:
  enabled: false
{roles_yaml}node:
  peer_listen: 127.0.0.1:19000
"
    ))?;
    let mut cfg = build_cfg(&matches, file)?;
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = false;
    }
    Ok(cfg)
  };

  // 1. Unresolved mail role keeps mail_nt inactive even when mail_enabled is unset.
  let mut implicit_cfg = make_cfg(&[])?;
  assert_eq!(implicit_cfg.node.mail_enabled, None);
  assert!(implicit_cfg.node.enabled_role_li.is_empty());
  implicit_cfg.dir_services.mail_nt = Some(String::from(
    "hostname: mx.example.test\nports: 19225\nforward_http_listen: 127.0.0.1:19001\n",
  ));
  implicit_cfg.validate()?;

  // 2. Explicit mail role via role_li without mail_enabled=Some(true) validates mail_nt.
  let mut explicit_role_cfg = make_cfg(&[NodeRole::Mail.as_str()])?;
  assert_eq!(explicit_role_cfg.node.mail_enabled, None);
  explicit_role_cfg.dir_services.mail_nt = Some(String::from(
    "enabled: true\nhostname: mx.example.test\nports: 19225\nforward_http_listen: 127.0.0.1:19002\n",
  ));
  assert_invalid(
    explicit_role_cfg.validate(),
    "explicit NodeRole::Mail with mail_enabled=None must validate forward_http_listen vs peer+2",
  )?;

  // 3. Explicit role list excluding Mail skips mail_nt port reservation.
  let mut excluded_role_cfg = make_cfg(&[NodeRole::Kv.as_str()])?;
  excluded_role_cfg.dir_services.mail_nt = Some(String::from(
    "hostname: mx.example.test\nports: 19225\nforward_http_listen: 127.0.0.1:19001\n",
  ));
  excluded_role_cfg.validate()?;

  // 4. Implicit mode honors `enabled: false` inside mail.nt.
  let mut file_disabled_cfg = make_cfg(&[])?;
  file_disabled_cfg.dir_services.mail_nt = Some(String::from(
    "enabled: false\nhostname: mx.example.test\nports: 19225\nforward_http_listen: 127.0.0.1:19001\n",
  ));
  file_disabled_cfg.validate()?;

  Ok(())
}

#[cfg(feature = "mail_send")]
#[test]
fn bind_mail_http_failure_leaves_zero_leaked_tasks() -> TestResult {
  use anydb_mock_kv::MemKvStore;
  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_srv::service::mail_http::bind_mail_http;
  use hio::Runtime;
  use hio_exec::CoreContext;
  use sd_reload::DrainGate;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let occupied = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let occupied_addr = occupied.local_addr()?;
    let stop = Shutdown::new();
    let gate = DrainGate::new();

    // Enter a fresh CoreContext so any detached task spawned by bind_mail_http is directly observed.
    let probe_ctx = CoreContext::new();
    {
      let _guard = probe_ctx.enter();
      let res = bind_mail_http(
        occupied_addr,
        MemKvStore::new(),
        MemObjStore::new(),
        false,
        &stop,
        Some(gate.clone()),
      );
      assert_invalid(res.map(|_| ()), "bind_mail_http on occupied port")?;
      assert!(
        !probe_ctx.has_active(),
        "failed bind_mail_http must not leak active shutdown bridge tasks"
      );
      assert!(
        !probe_ctx.has_queued(),
        "failed bind_mail_http must not queue tasks on bind failure"
      );
    }
    drop(occupied);

    // Binding on a free port still wires shutdown cleanly.
    let free_port = free_tcp_port()?;
    let free_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_port);
    let listener = bind_mail_http(
      free_addr,
      MemKvStore::new(),
      MemObjStore::new(),
      false,
      &stop,
      Some(gate),
    )?;
    let handle = listener.spawn();
    stop.trigger();
    handle.await??;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

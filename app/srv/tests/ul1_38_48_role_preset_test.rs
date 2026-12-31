//! Startup role-preset regression tests (`UL1_38` compiled presets and `UL1_48` implicit worker gate).
//!
//! The file is intentionally not gated by `required-features`, so it must compile under every
//! feature combination, including `--no-default-features --features minimal`.

use std::{
  net::{SocketAddr, TcpListener},
  path::PathBuf,
};

use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::Error as SrvError,
  role::{CompiledRoleMask, NodeRole, ResolvedRoles, validate_node_roles},
};
use clap_args::clap::Command;

const ABSENT_CONF_DIR: &str = "/nonexistent/anydb-ul1-38-48-conf";

fn free_addr() -> SocketAddr {
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
  listener.local_addr().expect("loopback listener address")
}

fn base_cfg() -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  // Keep role validation independent of any host configuration directory.
  cfg.conf_dir = PathBuf::from(ABSENT_CONF_DIR);
  cfg.admin_listen = free_addr();
  cfg.engine.shared.node_id = Some(1);
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.node.nvme_li.clear();
  cfg.node.raw_init = None;
  cfg
}

fn disable_pg(cfg: &mut DaemonCfg) {
  if let Some(pg) = cfg
    .engine_li
    .iter_mut()
    .find(|entry| entry.kind == EngineId::PG)
  {
    pg.enabled = false;
  }
}

fn enable_pg(cfg: &mut DaemonCfg) {
  if let Some(pg) = cfg
    .engine_li
    .iter_mut()
    .find(|entry| entry.kind == EngineId::PG)
  {
    pg.enabled = true;
  }
}

fn minimal_mask() -> CompiledRoleMask {
  CompiledRoleMask {
    sql: false,
    kv: false,
    obj: false,
    s3: false,
    consensus: false,
    worker: false,
    cron: false,
    compact: false,
    dns: false,
    mail: false,
  }
}

fn storage_mask() -> CompiledRoleMask {
  CompiledRoleMask {
    kv: true,
    obj: true,
    consensus: true,
    compact: true,
    ..minimal_mask()
  }
}

fn gateway_mask() -> CompiledRoleMask {
  CompiledRoleMask {
    sql: true,
    s3: true,
    worker: true,
    cron: true,
    dns: true,
    mail: true,
    ..minimal_mask()
  }
}

fn full_mask() -> CompiledRoleMask {
  CompiledRoleMask {
    sql: true,
    kv: true,
    obj: true,
    s3: true,
    consensus: true,
    worker: true,
    cron: true,
    compact: true,
    dns: true,
    mail: true,
  }
}

#[test]
fn compiled_role_mask_current_matches_compile_time_features() {
  let mask = CompiledRoleMask::current();
  assert_eq!(mask.sql, cfg!(feature = "role-sql"), "sql mask drift");
  assert_eq!(mask.kv, cfg!(feature = "role-kv"), "kv mask drift");
  assert_eq!(mask.obj, cfg!(feature = "role-obj"), "obj mask drift");
  assert_eq!(mask.s3, cfg!(feature = "role-s3"), "s3 mask drift");
  assert_eq!(
    mask.consensus,
    cfg!(feature = "role-consensus"),
    "consensus mask drift"
  );
  assert_eq!(
    mask.worker,
    cfg!(all(feature = "role-worker", feature = "worker_workerd")),
    "worker mask drift"
  );
  assert_eq!(mask.cron, cfg!(feature = "role-cron"), "cron mask drift");
  assert_eq!(
    mask.compact,
    cfg!(feature = "role-compact"),
    "compact mask drift"
  );
  assert_eq!(mask.dns, cfg!(feature = "dns"), "dns mask drift");
  assert_eq!(mask.mail, cfg!(feature = "mail_send"), "mail mask drift");

  let compiled_li = mask.compiled_li();
  let expected_li: Vec<NodeRole> = NodeRole::ALL
    .into_iter()
    .filter(|role| mask.contains(*role))
    .collect();
  assert_eq!(
    compiled_li, expected_li,
    "compiled_li order or content drift"
  );
  for role in NodeRole::ALL {
    assert_eq!(
      compiled_li.contains(&role),
      mask.contains(role),
      "compiled_li disagrees with contains for role `{role}`"
    );
  }

  assert_eq!(mask.supports_engine(EngineId::PG), mask.sql);
  assert_eq!(mask.supports_engine(EngineId::S3), mask.s3);
  assert_eq!(mask.supports_engine(EngineId::DNS), mask.dns);
  assert_eq!(mask.supports_engine(EngineId::MAIL), mask.mail);
}

#[test]
fn r16_storage_preset_validates_storage_only_and_rejects_protocols() {
  let mask = storage_mask();
  let mut cfg = base_cfg();
  disable_pg(&mut cfg);
  cfg.engine.shared.data_dir = Some(PathBuf::from("ul1-38-48-storage-data"));
  cfg.node.enabled_role_li = vec![
    NodeRole::Kv,
    NodeRole::Obj,
    NodeRole::Consensus,
    NodeRole::Compact,
  ];
  cfg.node.peer_listen = Some(free_addr());
  cfg.node.cluster_id = Some(1);

  let roles = validate_node_roles(&cfg, mask, &[]).expect("storage preset must validate");
  assert!(roles.kv && roles.obj && roles.consensus && roles.compact);
  assert!(!roles.sql && !roles.s3 && !roles.cron && !roles.worker);
  assert!(!roles.dns && !roles.mail);
  assert!(
    roles.uses_local_disk(),
    "storage preset must own local disk"
  );

  // Keeping the PG listener enabled must fail closed without `role-sql`.
  let mut pg_on = cfg.clone();
  enable_pg(&mut pg_on);
  let err = validate_node_roles(&pg_on, mask, &[])
    .expect_err("pg listener without role-sql must fail closed");
  assert!(matches!(err, SrvError::Invalid(_)), "{err}");

  for role in [
    NodeRole::Sql,
    NodeRole::S3,
    NodeRole::Dns,
    NodeRole::Mail,
    NodeRole::Worker,
    NodeRole::Cron,
  ] {
    let mut bad = cfg.clone();
    bad.node.enabled_role_li.push(role);
    let err =
      validate_node_roles(&bad, mask, &[]).expect_err("uncompiled protocol role must fail closed");
    assert!(matches!(err, SrvError::Invalid(_)), "role {role}: {err}");
  }

  for engine in [EngineId::PG, EngineId::S3, EngineId::DNS, EngineId::MAIL] {
    let err = validate_node_roles(&cfg, mask, &[engine])
      .expect_err("uncompiled protocol module must fail closed");
    assert!(
      matches!(err, SrvError::Invalid(_)),
      "engine {}: {err}",
      engine.as_str().unwrap_or("custom")
    );
  }
}

#[test]
fn r16_gateway_preset_validates_stateless_gateway_without_local_storage() {
  let mask = gateway_mask();
  let mut cfg = base_cfg();
  enable_pg(&mut cfg);
  cfg.engine.shared.data_dir = None;
  cfg.node.enabled_role_li = vec![
    NodeRole::Sql,
    NodeRole::S3,
    NodeRole::Dns,
    NodeRole::Mail,
    NodeRole::Cron,
    NodeRole::Worker,
  ];
  cfg.node.kv_peer_li = vec![free_addr()];
  cfg.node.obj_peer_li = vec![free_addr()];
  cfg.node.s3_listen = Some(free_addr());

  let roles = validate_node_roles(&cfg, mask, &[]).expect("gateway preset must validate");
  assert!(roles.sql && roles.s3 && roles.dns && roles.mail && roles.cron && roles.worker);
  assert!(!roles.kv && !roles.obj && !roles.consensus && !roles.compact);
  assert!(
    !roles.uses_local_disk(),
    "gateway preset must stay stateless"
  );

  let mut no_kv = cfg.clone();
  no_kv.node.kv_peer_li.clear();
  let err =
    validate_node_roles(&no_kv, mask, &[]).expect_err("gateway without remote KV must fail");
  assert!(matches!(err, SrvError::Invalid(_)), "{err}");

  let mut no_obj = cfg.clone();
  no_obj.node.obj_peer_li.clear();
  let err =
    validate_node_roles(&no_obj, mask, &[]).expect_err("gateway without remote Obj must fail");
  assert!(matches!(err, SrvError::Invalid(_)), "{err}");

  for role in [
    NodeRole::Kv,
    NodeRole::Obj,
    NodeRole::Consensus,
    NodeRole::Compact,
  ] {
    let mut bad = cfg.clone();
    bad.node.enabled_role_li.push(role);
    let err = validate_node_roles(&bad, mask, &[])
      .expect_err("local storage role must fail closed on a gateway preset");
    assert!(matches!(err, SrvError::Invalid(_)), "role {role}: {err}");
  }
}

#[test]
fn r16_full_and_minimal_presets_and_implicit_worker_gate() {
  let minimal = minimal_mask();
  for role in NodeRole::ALL {
    let mut cfg = base_cfg();
    disable_pg(&mut cfg);
    cfg.node.enabled_role_li = vec![role];
    let err =
      validate_node_roles(&cfg, minimal, &[]).expect_err("minimal preset must reject every role");
    assert!(matches!(err, SrvError::Invalid(_)), "role {role}: {err}");
  }
  for engine in [EngineId::PG, EngineId::S3, EngineId::DNS, EngineId::MAIL] {
    let mut cfg = base_cfg();
    disable_pg(&mut cfg);
    let err = validate_node_roles(&cfg, minimal, &[engine])
      .expect_err("minimal preset must reject every protocol engine");
    assert!(
      matches!(err, SrvError::Invalid(_)),
      "engine {}: {err}",
      engine.as_str().unwrap_or("custom")
    );
  }

  let full = full_mask();
  let mut explicit = base_cfg();
  enable_pg(&mut explicit);
  explicit.engine.shared.data_dir = Some(PathBuf::from("ul1-38-48-full-data"));
  explicit.node.enabled_role_li = NodeRole::ALL.to_vec();
  explicit.node.peer_listen = Some(free_addr());
  explicit.node.cluster_id = Some(7);
  explicit.node.s3_listen = Some(free_addr());

  let roles =
    validate_node_roles(&explicit, full, &[]).expect("full preset must validate every role");
  assert_eq!(
    roles,
    ResolvedRoles {
      sql: true,
      kv: true,
      obj: true,
      s3: true,
      consensus: true,
      worker: true,
      cron: true,
      compact: true,
      dns: true,
      mail: true,
    }
  );
  assert!(roles.uses_local_disk());

  // Implicit mode resolves the hyperconverged core plus the compiled worker runtime.
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd", "--data-dir", "ul1-38-48-implicit-data"])
    .expect("implicit matches");
  let mut implicit =
    config::build_cfg(&matches, FileCfg::default()).expect("parse-time default roles");
  implicit.conf_dir = PathBuf::from(ABSENT_CONF_DIR);
  implicit.admin_listen = free_addr();
  implicit.engine.shared.node_id = Some(1);
  implicit.engine.shared.worker_core_cnt = 1;
  implicit.node.nvme_li.clear();
  implicit.node.raw_init = None;
  let current = CompiledRoleMask::current();
  let mut expected = Vec::new();
  if current.sql {
    expected.push(NodeRole::Sql);
  }
  if current.sql && current.kv {
    expected.push(NodeRole::Kv);
  }
  if current.sql && current.kv && current.obj {
    expected.push(NodeRole::Obj);
  }
  if current.worker && current.sql && current.kv && current.obj {
    expected.push(NodeRole::Worker);
  }
  assert_eq!(implicit.node.enabled_role_li, expected);

  let mut explicit_worker = implicit.clone();
  disable_pg(&mut explicit_worker);
  explicit_worker.node.enabled_role_li = vec![NodeRole::Worker];
  let no_worker = CompiledRoleMask {
    worker: false,
    ..full
  };
  let err = validate_node_roles(&explicit_worker, no_worker, &[])
    .expect_err("explicit worker role must fail when the mask lacks it");
  assert!(matches!(err, SrvError::Invalid(_)), "{err}");
  assert!(
    err.to_string().contains("worker"),
    "unexpected worker rejection message: {err}"
  );
}

use std::{fs, path::PathBuf};

use anydb_spi_type::EngineId;
use anydb_srv::{
  config::DaemonCfg,
  error::Error as SrvError,
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, validate_node_roles},
  server::{core_io_ctx_cfg_for_core, run_generic_topology},
};

use crate::common::{base_cfg, free_addr, unique_dir};

fn disable_pg(cfg: &mut DaemonCfg) {
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
}

#[test]
fn role_validation_rejects_uncompiled_roles_conflicts_and_missing_deps() {
  let mut cfg = base_cfg();
  cfg.node.enabled_role_li = vec![NodeRole::Sql];
  let no_sql_mask = CompiledRoleMask {
    sql: false,
    kv: true,
    obj: true,
    s3: false,
    consensus: false,
    worker: false,
    cron: false,
    compact: false,
    dns: false,
    mail: false,
  };
  let err = validate_node_roles(&cfg, no_sql_mask, &[]).expect_err("uncompiled role-sql must fail");
  assert!(
    matches!(
      &err,
      SrvError::Invalid(msg)
        if msg.as_str()
          == "role `sql` is enabled in configuration but this binary was built without its feature"
    ),
    "unexpected uncompiled role-sql error: {err}"
  );

  let mut module_cfg = base_cfg();
  module_cfg.node.enabled_role_li.clear();
  let module_err = validate_node_roles(&module_cfg, no_sql_mask, &[EngineId::PG])
    .expect_err("PG module without role-sql must fail");
  assert!(
    matches!(
      &module_err,
      SrvError::Invalid(msg)
        if msg.as_str() == "registered module `pg` is not compiled into this binary"
    ),
    "unexpected uncompiled module error: {module_err}"
  );

  // Illegal combinations fail explicitly before binding listeners or opening disk stores.
  let mut s3_no_addr = base_cfg();
  disable_pg(&mut s3_no_addr);
  s3_no_addr.node.enabled_role_li = vec![NodeRole::S3, NodeRole::Kv, NodeRole::Obj];
  s3_no_addr.engine.shared.data_dir = Some(PathBuf::from("/tmp/unused"));
  let s3_mask = CompiledRoleMask {
    s3: true,
    kv: true,
    obj: true,
    ..no_sql_mask
  };
  let s3_err = validate_node_roles(&s3_no_addr, s3_mask, &[])
    .expect_err("role-s3 without s3_listen must fail");
  assert!(
    matches!(
      &s3_err,
      SrvError::Invalid(msg) if msg.as_str() == "role-s3 requires s3_listen address"
    ),
    "unexpected missing s3_listen error: {s3_err}"
  );

  let mut kv_no_obj = base_cfg();
  disable_pg(&mut kv_no_obj);
  kv_no_obj.node.enabled_role_li = vec![NodeRole::Kv];
  let kv_err = validate_node_roles(&kv_no_obj, s3_mask, &[])
    .expect_err("role-kv without obj backend must fail");
  assert!(
    matches!(
      &kv_err,
      SrvError::Invalid(msg)
        if msg.as_str()
          == "role-kv requires either local role-obj or remote obj_peer_li endpoints"
    ),
    "unexpected missing obj backend error: {kv_err}"
  );

  let mut sql_no_kv = base_cfg();
  sql_no_kv.node.enabled_role_li = vec![NodeRole::Sql];
  let full_mask = CompiledRoleMask {
    sql: true,
    ..s3_mask
  };
  let sql_err = validate_node_roles(&sql_no_kv, full_mask, &[])
    .expect_err("role-sql without kv backend must fail");
  assert!(
    matches!(
      &sql_err,
      SrvError::Invalid(msg)
        if msg.as_str()
          == "role-sql requires either local role-kv/data_dir or remote kv_peer_li endpoints"
    ),
    "unexpected missing kv backend error: {sql_err}"
  );

  let mut cons_no_peer = base_cfg();
  disable_pg(&mut cons_no_peer);
  cons_no_peer.node.enabled_role_li = vec![NodeRole::Consensus];
  cons_no_peer.engine.shared.data_dir = Some(PathBuf::from("/tmp/unused"));
  let cons_mask = CompiledRoleMask {
    consensus: true,
    ..s3_mask
  };
  let cons_err = validate_node_roles(&cons_no_peer, cons_mask, &[])
    .expect_err("role-consensus without peer_listen must fail");
  assert!(
    matches!(
      &cons_err,
      SrvError::Invalid(msg) if msg.as_str() == "role-consensus requires data_dir and peer_listen"
    ),
    "unexpected consensus dependency error: {cons_err}"
  );

  cons_no_peer.node.peer_listen = Some(free_addr());
  let cons_no_cid = validate_node_roles(&cons_no_peer, cons_mask, &[])
    .expect_err("role-consensus without cluster_id must fail");
  assert!(
    matches!(
      &cons_no_cid,
      SrvError::Invalid(msg) if msg.as_str() == "role-consensus requires non-zero cluster_id"
    ),
    "unexpected consensus cluster_id error: {cons_no_cid}"
  );
  cons_no_peer.node.cluster_id = Some(42);
  let cons_roles = validate_node_roles(&cons_no_peer, cons_mask, &[])
    .expect("role-consensus with data_dir, peer_listen, and cluster_id must pass");
  assert!(cons_roles.consensus);
}

#[test]
fn shared_nvme_budget_splits_evenly_across_cores_sharing_one_device() {
  let mut cfg = base_cfg();
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
  cfg.engine.shared.data_dir = Some(PathBuf::from("/tmp/unused"));
  cfg.node.nvme_li = vec![NvmeDeviceCfg {
    path: PathBuf::from("/tmp/nvme0"),
    io_budget_cost: 4096,
    ec_k: 1,
    ec_m: 0,
  }];
  let mask = CompiledRoleMask {
    sql: false,
    kv: true,
    obj: true,
    s3: false,
    consensus: false,
    worker: false,
    cron: false,
    compact: false,
    dns: false,
    mail: false,
  };
  let roles = validate_node_roles(&cfg, mask, &[]).expect("valid obj+kv");
  let single_dev_io = core_io_ctx_cfg_for_core(&cfg, 0, 4, roles);
  assert_eq!(single_dev_io.sched_max_cost, 1024);
  assert_eq!(single_dev_io.fixed_buf_slots, 32);

  cfg.node.nvme_li.push(NvmeDeviceCfg {
    path: PathBuf::from("/tmp/nvme1"),
    io_budget_cost: 4096,
    ec_k: 1,
    ec_m: 0,
  });
  let two_dev_io = core_io_ctx_cfg_for_core(&cfg, 0, 4, roles);
  assert_eq!(two_dev_io.sched_max_cost, 2048);

  // Query-only SQL role uses zero local disks and reserves zero fixed disk buffer slots.
  let mut query_cfg = base_cfg();
  query_cfg.node.enabled_role_li = vec![NodeRole::Sql];
  query_cfg.node.kv_peer_li = vec!["127.0.0.1:9000".parse().expect("addr")];
  let query_mask = CompiledRoleMask { sql: true, ..mask };
  let query_roles = validate_node_roles(&query_cfg, query_mask, &[]).expect("valid query role");
  let query_io = core_io_ctx_cfg_for_core(&query_cfg, 0, 4, query_roles);
  assert_eq!(query_io.fixed_buf_slots, 0);
}

#[test]
fn explicit_hard_pin_rejects_unavailable_cpu_or_unsupported_pinning_before_readiness() {
  let dir = unique_dir("if44_pin");
  let mut cfg = base_cfg();
  cfg.admin_listen = free_addr();
  cfg.engine.shared.data_dir = Some(dir.clone());
  let mask = CompiledRoleMask::current();
  let mut roles = Vec::new();
  if mask.sql {
    roles.push(NodeRole::Sql);
    if mask.kv {
      roles.push(NodeRole::Kv);
      if mask.obj {
        roles.push(NodeRole::Obj);
      }
    }
  }
  cfg.node.enabled_role_li = roles;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  // Unavailable explicit CPU ID must reject during topology CPU resolution (`IF01` + `IF44`).
  cfg.engine.shared.pin_cpu_li = vec![65_000];
  let err = run_generic_topology(cfg).expect_err("unavailable explicit CPU ID must reject startup");
  assert!(
    matches!(
      &err,
      SrvError::Invalid(msg) if msg.starts_with("topology CPU plan rejected:")
    ),
    "unexpected unavailable CPU error: {err}"
  );
  // Zero local disk stores or listeners were opened before topology validation failed.
  assert!(!dir.join("obj-core-0").exists());
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(feature = "role-sql")]
#[test]
fn query_only_sql_config_opens_zero_local_disk_stores_if43() {
  use anydb_srv::server::run_topology_unpinned;

  let dir = unique_dir("query_only");
  let mut cfg = base_cfg();
  cfg.conf_dir = dir.clone();
  cfg.admin_listen = free_addr();
  cfg.engine.shared.data_dir = Some(dir.clone());
  cfg.node.enabled_role_li = vec![NodeRole::Sql];
  cfg.node.kv_peer_li = vec![free_addr()];
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[EngineId::PG])
    .expect("query-only valid");
  assert!(roles.sql);
  assert!(!roles.kv);
  assert!(!roles.obj);
  assert!(!roles.uses_local_disk());

  // Attempting to boot without a reachable remote peer must fail cleanly rather than falling back to MemKvStore (`IF43`),
  // AND must open zero local DiskObjStore directories (`obj-core-*`).
  let err = run_topology_unpinned(cfg)
    .expect_err("unreachable remote KV must fail instead of falling back to MemKvStore");
  assert!(
    matches!(
      &err,
      SrvError::Server(msg)
        if msg.contains("kv topology discovery failed across seeds:")
    ),
    "unexpected unreachable remote KV error: {err}"
  );
  assert!(
    !dir.join("obj-core-0").exists(),
    "query-only node must open 0 local DiskObjStores"
  );
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn option_a_dual_raw_nvme_requires_data_dir_and_shares_budget() {
  let mask = CompiledRoleMask {
    obj: true,
    kv: true,
    sql: false,
    s3: false,
    consensus: false,
    worker: false,
    cron: false,
    compact: false,
    dns: false,
    mail: false,
  };
  let mut no_data = base_cfg();
  if let Some(pg) = no_data
    .engine_li
    .iter_mut()
    .find(|e| e.kind == EngineId::PG)
  {
    pg.enabled = false;
  }
  no_data.node.enabled_role_li = vec![NodeRole::Obj];
  no_data.engine.shared.data_dir = None;
  no_data.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: PathBuf::from("/dev/anydb/raw0"),
      io_budget_cost: 4096,
      ec_k: 4,
      ec_m: 2,
    },
    NvmeDeviceCfg {
      path: PathBuf::from("/dev/anydb/raw1"),
      io_budget_cost: 4096,
      ec_k: 4,
      ec_m: 2,
    },
  ];
  let err = validate_node_roles(&no_data, mask, &[])
    .expect_err("raw block nvme_li without data_dir must fail validation");
  assert!(
    matches!(
      &err,
      SrvError::Invalid(msg)
        if msg.as_str()
          == "role-obj raw block nvme_li entries require data_dir for catalog metadata"
    ),
    "unexpected raw nvme data_dir error: {err}"
  );

  let mut with_data = no_data;
  with_data.engine.shared.data_dir = Some(PathBuf::from("/tmp/anydb_opt_a_meta"));
  let roles = validate_node_roles(&with_data, mask, &[]).expect("raw nvme with data_dir valid");
  let io_cfg = core_io_ctx_cfg_for_core(&with_data, 0, 4, roles);
  assert_eq!(io_cfg.sched_max_cost, 8192);
  assert_eq!(io_cfg.fixed_buf_slots, 64);
  let sibling_io = core_io_ctx_cfg_for_core(&with_data, 1, 4, roles);
  assert_eq!(sibling_io.sched_max_cost, 1024);
  assert_eq!(sibling_io.fixed_buf_slots, 0);
}

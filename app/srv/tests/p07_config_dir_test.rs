//! Regression and contract tests for multi-file configuration directories (`P07`).

use core::cell::Cell;
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
};

use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{
    self, DEFAULT_CONF_DIR, DEFAULT_POOL_TIER, build_cfg_from_dir_with_mask, load_dir_cfg,
    parse_ec_km, resolve_conf_dir, resolve_conf_dir_from,
  },
  error::Error,
  role::{CompiledRoleMask, NodeRole},
};
use clap_args::clap::{ArgMatches, Command};
use hio_conn::TlsMode;

thread_local! {
  static SEQ: Cell<u64> = const { Cell::new(1) };
}

struct TempDir(PathBuf);

impl TempDir {
  fn new() -> Self {
    let seq = SEQ.with(|c| {
      let next = c.get();
      c.set(next + 1);
      next
    });
    let dir = env::temp_dir().join(format!("anydb-p07-cfg-{}-{seq}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp config dir");
    Self(dir)
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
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

fn empty_matches() -> ArgMatches {
  config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("empty cli args must parse")
}

fn write_nt(dir: &Path, name: &str, body: &str) {
  fs::write(dir.join(name), body).expect("write .nt test fixture");
}

#[test]
fn legacy_monolithic_config_cli_flag_is_rejected() {
  for flag in ["--config", "-c"] {
    let err = config::configure_cmd(Command::new("anydbd"))
      .try_get_matches_from(["anydbd", flag, "/tmp/legacy.nt"])
      .expect_err("legacy monolithic config flag must be rejected");
    let rendered = err.to_string();
    assert!(
      rendered.contains("unexpected argument"),
      "expected clap unknown-argument error for {flag}, got: {rendered}"
    );
  }
}

#[test]
fn resolve_conf_dir_precedence_cli_env_default() {
  assert_eq!(
    resolve_conf_dir_from(Some("/cli/conf"), Some("/env/conf")),
    Path::new("/cli/conf")
  );
  assert_eq!(
    resolve_conf_dir_from(None, Some("/env/conf")),
    Path::new("/env/conf")
  );
  assert_eq!(
    resolve_conf_dir_from(Some(""), Some("")),
    Path::new(DEFAULT_CONF_DIR)
  );
  assert_eq!(
    resolve_conf_dir_from(None, None),
    Path::new(DEFAULT_CONF_DIR)
  );

  let m = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd", "--conf-dir", "/tmp/anydb-multi"])
    .expect("--conf-dir flag must parse");
  assert_eq!(resolve_conf_dir(&m), Path::new("/tmp/anydb-multi"));

  let m_alias = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd", "--config-dir", "/tmp/anydb-alias"])
    .expect("--config-dir alias must parse");
  assert_eq!(resolve_conf_dir(&m_alias), Path::new("/tmp/anydb-alias"));
}

#[test]
fn empty_dir_without_node_nt_is_rejected_with_typed_error() {
  let tmp = TempDir::new();
  let err = load_dir_cfg(tmp.path()).expect_err("missing node.nt must fail");
  match err {
    Error::Invalid(msg) => assert!(
      msg.contains("node.nt"),
      "expected node.nt mention in error: {msg}"
    ),
    other => panic!("expected Error::Invalid, got {other:?}"),
  }
}

#[test]
fn unknown_keys_and_static_credentials_are_rejected_in_every_module() {
  let tmp = TempDir::new();
  let dir = tmp.path();

  for (name, body) in [
    ("node.nt", "node_id: 1\nroot_password: secret\n"),
    ("node.nt", "node_id: 1\nrecovery_token: static\n"),
    (
      "node.nt",
      "node_id: 1\nconsensus:\n  unknown_consensus_key: 1\n",
    ),
  ] {
    write_nt(dir, name, body);
    let err = load_dir_cfg(dir).expect_err("unknown or credential key in node.nt must fail");
    assert!(
      matches!(err, Error::Invalid(ref msg) if msg.contains("node.nt")),
      "expected typed node.nt validation failure, got {err:?}"
    );
  }

  write_nt(dir, "node.nt", "node_id: 1\n");
  for (file, body) in [
    ("obj.nt", "unknown_obj_field: true\n"),
    ("pg.nt", "unknown_pg_field: true\n"),
    ("s3.nt", "unknown_s3_field: true\n"),
    ("valkey.nt", "unknown_valkey_field: true\n"),
    ("compact.nt", "unknown_compact_field: true\n"),
    ("worker.nt", "unknown_worker_field: true\n"),
    ("cron.nt", "unknown_cron_field: true\n"),
  ] {
    write_nt(dir, file, body);
    let err = load_dir_cfg(dir).expect_err("unknown key must fail");
    assert!(
      matches!(err, Error::Invalid(ref msg) if msg.contains(file)),
      "expected typed failure naming {file}, got {err:?}"
    );
    fs::remove_file(dir.join(file)).expect("cleanup invalid fixture");
  }
}

#[test]
fn ec_km_validation_accepts_bypass_ft_and_rejects_invalid_or_overwide() {
  assert_eq!(parse_ec_km("1+0", false).expect("1+0 bypass"), (1, 0));
  assert_eq!(parse_ec_km("1+2", false).expect("1+2 ft"), (1, 2));
  assert_eq!(parse_ec_km("4+2", false).expect("4+2 standard"), (4, 2));
  assert_eq!(
    parse_ec_km("20+15", true).expect("explicit wide ec"),
    (20, 15)
  );

  for (spec, allow_wide) in [
    ("0+2", false),
    ("4", false),
    ("1+2+3", false),
    ("20+15", false),
    ("200+56", true),
    ("-1+2", false),
  ] {
    assert!(
      matches!(parse_ec_km(spec, allow_wide), Err(Error::Invalid(_))),
      "expected invalid EC error for `{spec}` (allow_wide={allow_wide})"
    );
  }
}

#[test]
fn full_multi_file_dir_composes_roles_ec_pools_and_module_configs() {
  let tmp = TempDir::new();
  let dir = tmp.path();
  let cert = dir.join("node.crt");
  let key = dir.join("node.key");
  let pg_cert = dir.join("pg.crt");
  let pg_key = dir.join("pg.key");

  write_nt(
    dir,
    "node.nt",
    &format!(
      concat!(
        "node_id: 7\n",
        "worker_core_cnt: 4\n",
        "data_dir: {}\n",
        "admin_listen: 127.0.0.1:19100\n",
        "peer_listen: 127.0.0.1:19200\n",
        "tls:\n",
        "  mode: allow\n",
        "  cert: {}\n",
        "  key: {}\n",
        "consensus:\n",
        "  seed_li:\n",
        "    - 127.0.0.1:19201\n",
        "  witness_li:\n",
        "    - 1@127.0.0.1:19200\n",
        "    - 2@127.0.0.1:19201\n",
        "  lease_ttl_ms: 5000\n",
        "  heartbeat_ms: 1000\n",
        "  shard_count: 64\n",
      ),
      dir.join("data").display(),
      cert.display(),
      key.display(),
    ),
  );
  write_nt(
    dir,
    "obj.nt",
    &format!(
      concat!(
        "nvme_li:\n",
        "  - path: {}\n",
        "    io_budget_cost: 8192\n",
        "pool_li:\n",
        "  - name: hot\n",
        "    ec: 1+2\n",
        "    stripe_byte: 131072\n",
        "    weight: 200\n",
        "  - name: local\n",
        "    ec: 1+0\n",
      ),
      dir.join("nvme0").display(),
    ),
  );
  write_nt(
    dir,
    "pg.nt",
    &format!(
      concat!(
        "plain_listen: 127.0.0.1:15432\n",
        "tls_listen: 127.0.0.1:15433\n",
        "default_org_timeout: 45000\n",
        "tls:\n",
        "  mode: require\n",
        "  cert: {}\n",
        "  key: {}\n",
      ),
      pg_cert.display(),
      pg_key.display(),
    ),
  );
  write_nt(
    dir,
    "s3.nt",
    concat!(
      "listen: 127.0.0.1:19000\n",
      "tls_listen: 127.0.0.1:19443\n",
      "region: ap-east-1\n",
      "virtual_host_domain_li:\n",
      "  - s3.example.internal\n",
      "inline_max_byte: 4096\n",
      "pack_volume_byte: 67108864\n",
      "storage_class_li:\n",
      "  - name: STANDARD\n",
      "    pool: hot\n",
    ),
  );
  write_nt(
    dir,
    "compact.nt",
    &format!(
      concat!(
        "work_dir: {}\n",
        "poll_ms: 250\n",
        "heartbeat_ms: 1500\n",
        "lease_timeout_ms: 9000\n",
        "gc_grace_ms: 30000\n",
        "max_job_cnt: 8\n",
        "bottommost_level: 5\n",
      ),
      dir.join("compact-work").display(),
    ),
  );
  write_nt(
    dir,
    "valkey.nt",
    "enabled: false\ninline_value_max_byte: 512\n",
  );
  write_nt(
    dir,
    "worker.nt",
    "max_workers: 128\nmem_limit_mb: 256\ntimeout_ms: 15000\n",
  );
  write_nt(dir, "cron.nt", "tick_ms: 500\nmax_concurrent: 32\n");

  let cfg = build_cfg_from_dir_with_mask(&empty_matches(), dir, full_mask())
    .expect("valid full directory config must build");

  assert_eq!(cfg.engine.node_id, Some(7));
  assert_eq!(cfg.engine.worker_core_cnt, 4);
  assert_eq!(cfg.engine.default_org_timeout.statement_ms, 45_000);
  assert_eq!(cfg.conf_dir, dir);
  assert_eq!(cfg.node.shard_count, Some(64));
  assert_eq!(cfg.node.consensus_peer_li.len(), 2);
  assert_eq!(cfg.node.compact_poll_ms, 250);

  for role in [
    NodeRole::Sql,
    NodeRole::Kv,
    NodeRole::Obj,
    NodeRole::S3,
    NodeRole::Consensus,
    NodeRole::Worker,
    NodeRole::Cron,
    NodeRole::Compact,
  ] {
    assert!(
      cfg.node.enabled_role_li.contains(&role),
      "missing enabled role {role}"
    );
  }

  let pg = cfg.engine_cfg(EngineId::PG).expect("pg listener");
  assert!(pg.enabled);
  assert_eq!(pg.plain_listen.to_string(), "127.0.0.1:15432");
  assert_eq!(pg.tls_listen.unwrap().to_string(), "127.0.0.1:15433");
  assert!(!cfg.engine_cfg(EngineId::VALKEY).expect("valkey").enabled);

  let pg_tls = cfg.dir_services.pg_tls.as_ref().expect("pg tls");
  assert_eq!(pg_tls.mode, TlsMode::Require);
  assert_eq!(pg_tls.cert.as_deref(), Some(pg_cert.as_path()));
  assert_eq!(pg_tls.key.as_deref(), Some(pg_key.as_path()));

  let s3 = cfg.dir_services.s3.as_ref().expect("s3 config");
  assert_eq!(s3.tls.mode, TlsMode::Allow);
  assert_eq!(s3.tls.cert.as_deref(), Some(cert.as_path()));
  assert_eq!(s3.tls.key.as_deref(), Some(key.as_path()));
  assert_eq!(s3.region.as_deref(), Some("ap-east-1"));
  assert_eq!(s3.inline_max_byte, Some(4096));
  assert_eq!(s3.pack_volume_byte, Some(67_108_864));

  assert_eq!(cfg.dir_services.pool_li.len(), 2);
  assert_eq!(cfg.dir_services.pool_li[0].ec_k, 1);
  assert_eq!(cfg.dir_services.pool_li[0].ec_m, 2);
  assert_eq!(cfg.dir_services.pool_li[0].stripe_byte, 131_072);
  assert_eq!(cfg.dir_services.pool_li[0].tier, DEFAULT_POOL_TIER);
  assert_eq!(cfg.node.nvme_li[0].ec_k, 1);
  assert_eq!(cfg.node.nvme_li[0].ec_m, 2);

  let compact = cfg.dir_services.compact.as_ref().expect("compact cfg");
  assert_eq!(compact.max_job_cnt, 8);
  assert_eq!(compact.bottommost_level, 5);
  assert_eq!(cfg.dir_services.worker.as_ref().unwrap().max_workers, 128);
  assert_eq!(cfg.dir_services.cron.as_ref().unwrap().tick_ms, 500);
}

#[test]
fn absent_or_disabled_modules_stay_disabled() {
  let tmp = TempDir::new();
  let dir = tmp.path();
  write_nt(dir, "node.nt", "node_id: 2\n");
  write_nt(
    dir,
    "obj.nt",
    "enabled: false\npool_li:\n  - name: p\n    ec: 0+0\n",
  );
  write_nt(dir, "s3.nt", "enabled: false\ninline_max_byte: 0\n");
  write_nt(dir, "compact.nt", "enabled: false\npoll_ms: 0\n");

  let cfg = build_cfg_from_dir_with_mask(&empty_matches(), dir, full_mask())
    .expect("disabled role files must not trigger role validation");
  assert!(!cfg.engine_cfg(EngineId::PG).expect("pg").enabled);
  assert!(!cfg.node.enabled_role_li.contains(&NodeRole::Sql));
  assert!(!cfg.node.enabled_role_li.contains(&NodeRole::Obj));
  assert!(!cfg.node.enabled_role_li.contains(&NodeRole::S3));
  assert!(!cfg.node.enabled_role_li.contains(&NodeRole::Compact));
  assert!(!cfg.node.s3_enabled);
}

#[test]
fn uncompiled_role_port_conflict_and_missing_tls_override_are_rejected() {
  let tmp = TempDir::new();
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    "node_id: 3\nadmin_listen: 127.0.0.1:19100\n",
  );
  write_nt(dir, "s3.nt", "listen: 127.0.0.1:19001\n");

  let mut no_s3_mask = full_mask();
  no_s3_mask.s3 = false;
  let err = build_cfg_from_dir_with_mask(&empty_matches(), dir, no_s3_mask)
    .expect_err("enabling uncompiled s3 role must fail");
  assert!(
    matches!(err, Error::Invalid(ref msg) if msg.contains("role `s3`") && msg.contains("not compiled")),
    "unexpected uncompiled role error: {err:?}"
  );

  // Conflict between s3.tls_listen and pg.plain_listen must fail.
  write_nt(dir, "pg.nt", "plain_listen: 127.0.0.1:19443\n");
  write_nt(
    dir,
    "s3.nt",
    "listen: 127.0.0.1:19001\ntls_listen: 127.0.0.1:19443\ntls:\n  mode: allow\n  cert: /tmp/a.crt\n  key: /tmp/a.key\n",
  );
  let conflict_err = build_cfg_from_dir_with_mask(&empty_matches(), dir, full_mask())
    .expect_err("port conflict across pg and s3-tls must fail");
  assert!(
    matches!(conflict_err, Error::Invalid(ref msg) if msg.contains("19443") && msg.contains("conflicts")),
    "unexpected port conflict error: {conflict_err:?}"
  );

  // Independent module TLS override without key must fail even when pg is enabled.
  fs::remove_file(dir.join("s3.nt")).expect("remove s3");
  write_nt(
    dir,
    "pg.nt",
    "plain_listen: 127.0.0.1:15432\ntls_listen: 127.0.0.1:15433\ntls:\n  mode: require\n  cert: /tmp/pg.crt\n",
  );
  let tls_err = build_cfg_from_dir_with_mask(&empty_matches(), dir, full_mask())
    .expect_err("missing key in pg.nt tls override must fail");
  assert!(
    matches!(tls_err, Error::Invalid(ref msg) if msg.contains("pg.nt") && msg.contains("cert and key")),
    "unexpected TLS override error: {tls_err:?}"
  );
}

#[test]
fn conflicting_s3_listen_empty_compact_work_dir_and_empty_pool_tier_are_rejected() {
  let tmp = TempDir::new();
  let dir = tmp.path();
  write_nt(dir, "node.nt", "node_id: 4\n");

  write_nt(
    dir,
    "s3.nt",
    "listen: 127.0.0.1:19001\nplain_listen: 127.0.0.1:19002\n",
  );
  let s3_err = build_cfg_from_dir_with_mask(&empty_matches(), dir, full_mask())
    .expect_err("conflicting s3.listen and s3.plain_listen must fail");
  assert!(
    matches!(s3_err, Error::Invalid(ref msg) if msg.contains("s3.nt") && msg.contains("conflicting")),
    "unexpected s3 conflict error: {s3_err:?}"
  );
  fs::remove_file(dir.join("s3.nt")).expect("remove s3.nt");

  write_nt(dir, "compact.nt", "work_dir:   \n");
  let compact_err = build_cfg_from_dir_with_mask(&empty_matches(), dir, full_mask())
    .expect_err("whitespace-only compact.work_dir must fail");
  assert!(
    matches!(compact_err, Error::Invalid(ref msg) if msg.contains("compact.nt") && msg.contains("work_dir")),
    "unexpected compact work_dir error: {compact_err:?}"
  );
  fs::remove_file(dir.join("compact.nt")).expect("remove compact.nt");

  write_nt(
    dir,
    "obj.nt",
    "pool_li:\n  - name: cold\n    ec: 1+2\n    tier:   \n",
  );
  let pool_err = build_cfg_from_dir_with_mask(&empty_matches(), dir, full_mask())
    .expect_err("empty obj.nt pool tier must fail");
  assert!(
    matches!(pool_err, Error::Invalid(ref msg) if msg.contains("obj.nt") && msg.contains("tier")),
    "unexpected obj pool tier error: {pool_err:?}"
  );
}

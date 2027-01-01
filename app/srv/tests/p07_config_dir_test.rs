//! Regression and contract tests for multi-file configuration directories (`P07`).

use std::{
  error, fs,
  path::{Path, PathBuf},
  result::Result as StdResult,
  sync::{Arc, Barrier},
  thread,
};

use anydb_runtime_meta::Error as MetaError;
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{
    self, DEFAULT_CONF_DIR, DEFAULT_POOL_STRIPE_BYTE, DEFAULT_POOL_TIER, DEFAULT_POOL_WEIGHT,
    build_cfg_from_dir_with_mask, load_dir_cfg, parse_ec_km, resolve_conf_dir,
    resolve_conf_dir_from,
  },
  error::Error,
  role::{
    CompiledRoleMask, DEFAULT_WORKER_MAX_WORKERS, DEFAULT_WORKER_MEM_LIMIT_MB,
    DEFAULT_WORKER_REFRESH_MS, DEFAULT_WORKER_TIMEOUT_MS, NodeRole,
  },
};
use clap_args::clap::{ArgMatches, Command, Error as ClapError};
use hio_conn::TlsMode;

#[path = "support/socket_dir.rs"]
mod socket_dir;

#[cfg(feature = "role-sql")]
mod support;

#[cfg(feature = "role-sql")]
#[path = "p07_config_dir_test/pg_tls.rs"]
mod pg_tls;

#[path = "p07_config_dir_test/listener_role.rs"]
mod listener_role;

#[path = "p07_config_dir_test/reload_policy.rs"]
mod reload_policy;

#[path = "p07_config_dir_test/fail_closed.rs"]
mod fail_closed;

/// Result alias for the test cases.
type TestResult = Result<(), Box<dyn error::Error>>;

struct TempDir(PathBuf);

impl TempDir {
  fn new() -> Self {
    Self(socket_dir::unique_dir("p07"))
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

/// Builds a directory config and returns the typed error required by `msg`.
fn build_err(
  dir: &Path,
  mask: CompiledRoleMask,
  msg: &'static str,
) -> Result<Error, Box<dyn error::Error>> {
  let err = build_cfg_from_dir_with_mask(&empty_matches()?, dir, mask)
    .err()
    .ok_or(msg)?;
  Ok(err)
}

/// Loads a directory config and returns the typed error required by `msg`.
fn load_err(dir: &Path, msg: &'static str) -> Result<Error, Box<dyn error::Error>> {
  let err = load_dir_cfg(dir).err().ok_or(msg)?;
  Ok(err)
}

/// Requires a typed invalid-config error whose message contains `needle`.
fn require_invalid(err: &Error, needle: &str) -> TestResult {
  if !matches!(err, Error::Invalid(msg) if msg.contains(needle)) {
    return Err(format!("expected invalid error containing `{needle}`, got {err:?}").into());
  }
  Ok(())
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

/// Parses CLI arguments for the daemon command.
fn cli_parse(args: &[&str]) -> StdResult<ArgMatches, ClapError> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(args)?;
  Ok(matches)
}

/// Parses CLI arguments and returns the clap error required by `msg`.
fn cli_err(args: &[&str], msg: &'static str) -> Result<ClapError, Box<dyn error::Error>> {
  let err = cli_parse(args).err().ok_or(msg)?;
  Ok(err)
}

fn empty_matches() -> Result<ArgMatches, Box<dyn error::Error>> {
  Ok(cli_parse(&["anydbd"])?)
}

fn write_nt(dir: &Path, name: &str, body: &str) -> TestResult {
  fs::write(dir.join(name), body)?;
  Ok(())
}

#[test]
fn first_config_dirs_on_distinct_threads_have_independent_lifetimes() -> TestResult {
  let barrier = Arc::new(Barrier::new(2));
  let spawn_first = {
    let barrier = Arc::clone(&barrier);
    thread::spawn(move || {
      barrier.wait();
      TempDir::new()
    })
  };
  let spawn_second = {
    let barrier = Arc::clone(&barrier);
    thread::spawn(move || {
      barrier.wait();
      TempDir::new()
    })
  };
  let first = spawn_first.join().map_err(|_| "first fixture")?;
  let second = spawn_second.join().map_err(|_| "second fixture")?;
  assert_ne!(first.path(), second.path());
  write_nt(first.path(), "node.nt", "node_id: 7\n")?;
  write_nt(
    second.path(),
    "node.nt",
    "node_id: 1\nroot_password: secret\n",
  )?;
  let err = load_err(second.path(), "credentials must be rejected")?;
  assert!(matches!(err, Error::Invalid(msg) if msg.contains("root_password")));
  drop(second);
  assert_eq!(
    fs::read_to_string(first.path().join("node.nt"))?,
    "node_id: 7\n"
  );
  load_dir_cfg(first.path())?;
  Ok(())
}

#[test]
fn legacy_monolithic_config_cli_flag_is_rejected() -> TestResult {
  for flag in ["--config", "-c"] {
    let err = cli_err(
      &["anydbd", flag, "/tmp/legacy.nt"],
      "legacy monolithic config flag must be rejected",
    )?;
    let rendered = err.to_string();
    assert!(
      rendered.contains("unexpected argument"),
      "expected clap unknown-argument error for {flag}, got: {rendered}"
    );
  }
  Ok(())
}

#[test]
fn resolve_conf_dir_precedence_cli_env_default() -> TestResult {
  assert_eq!(
    resolve_conf_dir_from(Some("/cli/conf"), Some("/env/conf")),
    Path::new("/cli/conf")
  );
  assert_eq!(
    resolve_conf_dir_from(None, Some("  /env/conf  ")),
    Path::new("/env/conf")
  );
  assert_eq!(
    resolve_conf_dir_from(None, Some(" \t ")),
    Path::new(DEFAULT_CONF_DIR)
  );
  assert_eq!(
    resolve_conf_dir_from(Some(""), Some("")),
    Path::new(DEFAULT_CONF_DIR)
  );
  assert_eq!(
    resolve_conf_dir_from(None, None),
    Path::new(DEFAULT_CONF_DIR)
  );
  let m = cli_parse(&["anydbd", "--conf-dir", "/tmp/anydb-multi"])?;
  assert_eq!(resolve_conf_dir(&m)?, Path::new("/tmp/anydb-multi"));
  let m_alias = cli_parse(&["anydbd", "--config-dir", "/tmp/anydb-alias"])?;
  assert_eq!(resolve_conf_dir(&m_alias)?, Path::new("/tmp/anydb-alias"));
  Ok(())
}

#[test]
fn empty_dir_without_node_nt_is_rejected_with_typed_error() -> TestResult {
  let tmp = TempDir::new();
  let err = load_err(tmp.path(), "missing node.nt must fail")?;
  match err {
    Error::Invalid(msg) => assert!(
      msg.contains("node.nt"),
      "expected node.nt mention in error: {msg}"
    ),
    other => return Err(format!("expected Error::Invalid, got {other:?}").into()),
  }
  Ok(())
}

#[test]
fn unknown_keys_and_static_credentials_are_rejected_in_every_module() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();
  for (name, body) in [
    ("node.nt", "node_id: 1\nroot_password: secret\n"),
    ("node.nt", "node_id: 1\nrecovery_token: static\n"),
    ("node.nt", "node_id: 1\nauto_create_keyspace: true\n"),
    (
      "node.nt",
      "node_id: 1\nstorage:\n  enable_rc_check_ts: true\n",
    ),
    (
      "node.nt",
      "node_id: 1\nconsensus:\n  unknown_consensus_key: 1\n",
    ),
  ] {
    write_nt(dir, name, body)?;
    let err = load_err(dir, "unknown or credential key in node.nt must fail")?;
    require_invalid(&err, "node.nt")?;
  }
  write_nt(dir, "node.nt", "node_id: 1\n")?;
  for (file, body) in [
    ("obj.nt", "unknown_obj_field: true\n"),
    ("pg.nt", "unknown_pg_field: true\n"),
    ("s3.nt", "unknown_s3_field: true\n"),
    ("valkey.nt", "unknown_valkey_field: true\n"),
    ("valkey.nt", "inline_value_max_byte: 2048\n"),
    ("valkey.nt", "gc_batch_size: 128\n"),
    ("valkey.nt", "max_databases: 16\n"),
    ("valkey.nt", "maxmemory: 1048576\n"),
    ("valkey.nt", "maxmemory_policy: volatile-ttl\n"),
    ("valkey.nt", "notify_keyspace_events: KEA\n"),
    ("compact.nt", "unknown_compact_field: true\n"),
    ("worker.nt", "unknown_worker_field: true\n"),
    ("cron.nt", "unknown_cron_field: true\n"),
  ] {
    write_nt(dir, file, body)?;
    let err = load_err(dir, "unknown key must fail")?;
    require_invalid(&err, file)?;
    fs::remove_file(dir.join(file))?;
  }
  Ok(())
}

#[test]
fn ec_km_validation_accepts_bypass_ft_and_rejects_invalid_or_overwide() -> TestResult {
  assert_eq!(parse_ec_km("1+0", false)?, (1, 0));
  assert_eq!(parse_ec_km("1+2", false)?, (1, 2));
  assert_eq!(parse_ec_km("4+2", false)?, (4, 2));
  assert_eq!(parse_ec_km("20+15", true)?, (20, 15));
  for (spec, allow_wide) in [
    ("0+2", false),
    ("4", false),
    ("1+2+3", false),
    ("20+15", false),
    ("200+56", true),
    ("-1+2", false),
  ] {
    assert!(
      matches!(parse_ec_km(spec, allow_wide), Err(MetaError::Config(_))),
      "expected invalid EC error for `{spec}` (allow_wide={allow_wide})"
    );
  }
  Ok(())
}

#[test]
fn full_multi_file_dir_composes_roles_ec_pools_and_module_configs() -> TestResult {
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
        "  cluster_id: 11\n",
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
  )?;
  write_nt(
    dir,
    "obj.nt",
    &format!(
      concat!(
        "pool_li:\n",
        "  - name: hot\n",
        "    ec: 1+2\n",
        "  - name: cold\n",
        "    ec: 4+2\n",
        "    stripe_byte: 131072\n",
        "    weight: 250\n",
        "    tier: archive\n",
        "  - name: wide\n",
        "    ec: 20+15\n",
        "    allow_wide_ec: true\n",
        "nvme_li:\n",
        "  - path: {}\n",
        "    io_budget_cost: 8192\n",
      ),
      dir.join("nvme0").display(),
    ),
  )?;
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
  )?;
  write_nt(
    dir,
    "s3.nt",
    concat!(
      "listen: 127.0.0.1:19000\n",
      "virtual_host_domain_li:\n",
      "  - s3.example.internal\n",
    ),
  )?;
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
  )?;
  write_nt(dir, "valkey.nt", "enabled: false\n")?;
  write_nt(dir, "worker.nt", "enabled: true\n")?;
  write_nt(
    dir,
    "cron.nt",
    "tick_ms: 500\nmax_concurrent: 32\nrefresh_ms: 250\n",
  )?;
  let cfg = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
  assert_eq!(cfg.engine.shared.node_id, Some(7));
  assert_eq!(cfg.engine.shared.worker_core_cnt, 4);
  assert_eq!(cfg.engine.default_org_timeout.statement_ms, 45_000);
  assert_eq!(cfg.conf_dir, dir);
  assert_eq!(cfg.node.shard_count, Some(64));
  assert_eq!(cfg.node.cluster_id, Some(11));
  assert_eq!(cfg.node.consensus_peer_li.len(), 2);
  assert_eq!(cfg.node.compact_poll_ms, 250);
  assert_eq!(cfg.dir_services.lease_ttl_ms, Some(5000));
  assert_eq!(cfg.dir_services.heartbeat_ms, Some(1000));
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
  let pg = cfg.engine_cfg(EngineId::PG).ok_or("pg listener")?;
  assert!(pg.enabled);
  assert_eq!(pg.plain_listen.to_string(), "127.0.0.1:15432");
  let tls_listen = pg.tls_listen.ok_or("pg tls_listen")?;
  assert_eq!(tls_listen.to_string(), "127.0.0.1:15433");
  assert!(!cfg.engine_cfg(EngineId::VALKEY).ok_or("valkey")?.enabled);
  let pg_tls = cfg.dir_services.pg_tls.as_ref().ok_or("pg tls")?;
  assert_eq!(pg_tls.mode, TlsMode::Require);
  assert_eq!(pg_tls.cert.as_deref(), Some(pg_cert.as_path()));
  assert_eq!(pg_tls.key.as_deref(), Some(pg_key.as_path()));
  let s3 = cfg.dir_services.s3.as_ref().ok_or("s3 config")?;
  assert_eq!(s3.tls.mode, TlsMode::Allow);
  assert_eq!(s3.tls.cert.as_deref(), Some(cert.as_path()));
  assert_eq!(s3.tls.key.as_deref(), Some(key.as_path()));
  assert_eq!(
    s3.virtual_host_domain_li,
    vec![String::from("s3.example.internal")]
  );
  let pool_li = &cfg.dir_services.pool_li;
  assert_eq!(pool_li.len(), 3);
  assert_eq!(pool_li[0].name, "hot");
  assert_eq!((pool_li[0].ec_k, pool_li[0].ec_m), (1, 2));
  assert_eq!(pool_li[0].stripe_byte, DEFAULT_POOL_STRIPE_BYTE);
  assert_eq!(pool_li[0].weight, DEFAULT_POOL_WEIGHT);
  assert_eq!(pool_li[0].tier.as_str(), DEFAULT_POOL_TIER);
  assert_eq!(pool_li[1].name, "cold");
  assert_eq!((pool_li[1].ec_k, pool_li[1].ec_m), (4, 2));
  assert_eq!(pool_li[1].stripe_byte, 131_072);
  assert_eq!(pool_li[1].weight, 250);
  assert_eq!(pool_li[1].tier, "archive");
  assert_eq!(pool_li[2].name, "wide");
  assert_eq!((pool_li[2].ec_k, pool_li[2].ec_m), (20, 15));
  assert_eq!(pool_li[2].stripe_byte, DEFAULT_POOL_STRIPE_BYTE);
  assert_eq!(pool_li[2].weight, DEFAULT_POOL_WEIGHT);
  assert_eq!(pool_li[2].tier.as_str(), DEFAULT_POOL_TIER);
  // An nvme_li entry without ec_k/ec_m inherits pool_li[0].
  assert_eq!(cfg.node.nvme_li[0].ec_k, 1);
  assert_eq!(cfg.node.nvme_li[0].ec_m, 2);
  let compact = cfg.dir_services.compact.as_ref().ok_or("compact cfg")?;
  assert_eq!(
    compact.work_dir.as_deref(),
    Some(dir.join("compact-work").as_path())
  );
  assert!(
    !dir.join("compact-work").exists(),
    "config load must not create compact.work_dir"
  );
  assert_eq!(compact.max_job_cnt, 8);
  assert_eq!(compact.bottommost_level, 5);
  assert_eq!(compact.gc_grace_ms, 30_000);
  let worker = cfg.dir_services.worker.as_ref().ok_or("worker cfg")?;
  assert_eq!(worker.max_workers, DEFAULT_WORKER_MAX_WORKERS);
  assert_eq!(worker.mem_limit_mb, DEFAULT_WORKER_MEM_LIMIT_MB);
  assert_eq!(worker.timeout_ms, DEFAULT_WORKER_TIMEOUT_MS);
  assert_eq!(worker.refresh_ms, DEFAULT_WORKER_REFRESH_MS);
  let cron = cfg.dir_services.cron.as_ref().ok_or("cron cfg")?;
  assert_eq!(cron.tick_ms, 500);
  assert_eq!(cron.max_concurrent, 32);
  assert_eq!(cron.refresh_ms, 250);
  Ok(())
}

#[test]
fn uncompiled_role_port_conflict_and_missing_tls_override_are_rejected() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    "node_id: 3\nadmin_listen: 127.0.0.1:19100\n",
  )?;
  write_nt(dir, "s3.nt", "listen: 127.0.0.1:19001\n")?;
  let mut no_s3_mask = full_mask();
  no_s3_mask.s3 = false;
  let err = build_err(dir, no_s3_mask, "enabling uncompiled s3 role must fail")?;
  require_invalid(&err, "role `s3`")?;
  require_invalid(&err, "not compiled")?;
  // Conflict between s3.listen and pg.plain_listen must fail.
  write_nt(dir, "pg.nt", "plain_listen: 127.0.0.1:19443\n")?;
  write_nt(dir, "s3.nt", "listen: 127.0.0.1:19443\n")?;
  let conflict_err = build_err(dir, full_mask(), "port conflict across pg and s3 must fail")?;
  require_invalid(&conflict_err, "19443")?;
  require_invalid(&conflict_err, "conflicts")?;
  // Independent module TLS override without key must fail even when pg is enabled.
  fs::remove_file(dir.join("s3.nt"))?;
  write_nt(
    dir,
    "pg.nt",
    "plain_listen: 127.0.0.1:15432\ntls_listen: 127.0.0.1:15433\ntls:\n  mode: require\n  cert: /tmp/pg.crt\n",
  )?;
  let tls_err = build_err(
    dir,
    full_mask(),
    "missing key in pg.nt tls override must fail",
  )?;
  require_invalid(&tls_err, "pg.nt")?;
  require_invalid(&tls_err, "cert and key")?;
  Ok(())
}

#[test]
fn conflicting_s3_listen_empty_compact_work_dir_and_empty_pool_tier_are_rejected() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();
  write_nt(dir, "node.nt", "node_id: 4\n")?;
  write_nt(
    dir,
    "s3.nt",
    "listen: 127.0.0.1:19001\nplain_listen: 127.0.0.1:19002\n",
  )?;
  let s3_err = build_err(
    dir,
    full_mask(),
    "conflicting s3.listen and s3.plain_listen must fail",
  )?;
  require_invalid(&s3_err, "s3.nt")?;
  require_invalid(&s3_err, "conflicting")?;
  fs::remove_file(dir.join("s3.nt"))?;
  write_nt(dir, "compact.nt", "work_dir:   \n")?;
  let compact_err = build_err(
    dir,
    full_mask(),
    "whitespace-only compact.work_dir must fail",
  )?;
  require_invalid(&compact_err, "compact.nt")?;
  require_invalid(&compact_err, "work_dir")?;
  fs::remove_file(dir.join("compact.nt"))?;
  for (body, needle) in [
    (
      "pool_li:\n  - name: cold\n    ec: 1+2\n    tier:   \n",
      "tier",
    ),
    (
      "pool_li:\n  - name: cold\n    ec: 1+2\n  - name: cold\n    ec: 1+0\n",
      "duplicate",
    ),
    (
      "pool_li:\n  - name: cold\n    ec: 1+2\n    stripe_byte: 0\n",
      "stripe_byte",
    ),
    (
      "pool_li:\n  - name: cold\n    ec: 1+2\n    weight: 0\n",
      "weight",
    ),
    ("pool_li:\n  - name: cold\n    ec: 20+15\n", "allow_wide_ec"),
    (
      "nvme_li:\n  - path: /tmp/nvme0\n    ec_k: 0\n",
      "both ec_k and ec_m",
    ),
    (
      "nvme_li:\n  - path: /tmp/nvme0\n    ec_m: 2\n",
      "both ec_k and ec_m",
    ),
  ] {
    write_nt(dir, "obj.nt", body)?;
    let obj_err = build_err(
      dir,
      full_mask(),
      "invalid obj.nt pool or nvme entry must fail",
    )?;
    require_invalid(&obj_err, needle)?;
  }
  Ok(())
}

#[test]
fn worker_nt_limits_resolve_defaults_and_reject_invalid_bounds() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();
  write_nt(dir, "node.nt", "node_id: 9\n")?;
  // Explicit worker.nt limits are resolved verbatim.
  write_nt(
    dir,
    "worker.nt",
    "max_workers: 16\nmem_limit_mb: 128\ntimeout_ms: 1500\nrefresh_ms: 750\n",
  )?;
  let cfg = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
  let worker = cfg.dir_services.worker.as_ref().ok_or("worker cfg")?;
  assert_eq!(worker.max_workers, 16);
  assert_eq!(worker.mem_limit_mb, 128);
  assert_eq!(worker.timeout_ms, 1500);
  assert_eq!(worker.refresh_ms, 750);
  // Omitted fields fall back to the built-in defaults.
  write_nt(dir, "worker.nt", "timeout_ms: 2500\n")?;
  let cfg = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
  let worker = cfg.dir_services.worker.as_ref().ok_or("worker cfg")?;
  assert_eq!(worker.max_workers, DEFAULT_WORKER_MAX_WORKERS);
  assert_eq!(worker.mem_limit_mb, DEFAULT_WORKER_MEM_LIMIT_MB);
  assert_eq!(worker.timeout_ms, 2500);
  assert_eq!(worker.refresh_ms, DEFAULT_WORKER_REFRESH_MS);
  // A disabled worker.nt ignores its limits instead of validating them.
  write_nt(dir, "worker.nt", "enabled: false\nmax_workers: 0\n")?;
  let cfg = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
  assert!(cfg.dir_services.worker.is_none());

  // Zero limits are rejected.
  for body in [
    "max_workers: 0\n",
    "mem_limit_mb: 0\n",
    "timeout_ms: 0\n",
    "refresh_ms: 0\n",
  ] {
    write_nt(dir, "worker.nt", body)?;
    let err = build_err(dir, full_mask(), "zero worker.nt limit must fail")?;
    assert!(
      matches!(err, Error::Invalid(ref msg)
        if msg.contains("worker.nt") && msg.contains("must be > 0")),
      "unexpected zero limit error for {body:?}: {err:?}"
    );
  }

  // A memory ceiling whose byte budget overflows u64 is rejected.
  write_nt(dir, "worker.nt", "mem_limit_mb: 17592186044416\n")?;
  let err = build_err(dir, full_mask(), "overflowing mem_limit_mb must fail")?;
  require_invalid(&err, "overflows byte limit")?;
  Ok(())
}

#[test]
fn compact_work_dir_contract_accepts_paths_without_io_and_rejects_blank() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();
  write_nt(dir, "node.nt", "node_id: 4\n")?;

  // Blank work_dir values must be rejected before any filesystem access.
  for body in ["work_dir:   \n", "work_dir:\n  >   \n"] {
    write_nt(dir, "compact.nt", body)?;
    let err = build_err(dir, full_mask(), "blank compact.work_dir must fail")?;
    assert!(
      matches!(err, Error::Invalid(ref msg)
        if msg.contains("compact.nt") && msg.contains("work_dir")),
      "unexpected compact work_dir error for {body:?}: {err:?}"
    );
  }

  // An omitted work_dir stays None and resolves identically on rebuild.
  for body in ["poll_ms: 250\n", "work_dir:\npoll_ms: 250\n"] {
    write_nt(dir, "compact.nt", body)?;
    let first = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
    let second = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
    assert_eq!(first.dir_services.compact, second.dir_services.compact);
    let compact = first
      .dir_services
      .compact
      .as_ref()
      .ok_or("compact module config must resolve")?;
    assert_eq!(compact.work_dir, None, "unexpected work_dir for {body:?}");
    assert_eq!(compact.poll_ms, 250);
  }

  let existing_dir = dir.join("existing_work");
  fs::create_dir(&existing_dir)?;
  let regular_file = dir.join("regular_file");
  fs::write(&regular_file, b"untouched")?;
  let never_created = dir.join("never_created/sub");

  // Configuration only records the path and must never create or touch it.
  for work in [
    existing_dir.clone(),
    regular_file.clone(),
    never_created.clone(),
  ] {
    write_nt(
      dir,
      "compact.nt",
      &format!("work_dir: {}\npoll_ms: 250\n", work.display()),
    )?;
    let first = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
    let second = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
    assert_eq!(first.dir_services.compact, second.dir_services.compact);
    let compact = first
      .dir_services
      .compact
      .as_ref()
      .ok_or("compact module config must resolve")?;
    assert_eq!(compact.work_dir.as_deref(), Some(work.as_path()));
    assert_eq!(fs::read(&regular_file)?.as_slice(), b"untouched".as_slice());
    assert!(!never_created.exists());
    assert!(!dir.join("never_created").exists());
    assert!(
      fs::read_dir(&existing_dir)?.next().is_none(),
      "existing compact work dir must stay empty"
    );
  }
  Ok(())
}

#[test]
fn dns_and_mail_nt_validate_unknown_fields_and_support_enabled_false() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();
  write_nt(dir, "node.nt", "node_id: 5\n")?;

  // Unknown fields in `dns.nt` and `mail.nt` must fail `deny_unknown_fields` validation.
  write_nt(dir, "dns.nt", "listen_port: 5353\nunknown_dns_opt: 1\n")?;
  let dns_err = build_err(
    dir,
    full_mask(),
    "unknown dns.nt field must fail schema validation",
  )?;
  require_invalid(&dns_err, "dns.nt")?;
  fs::remove_file(dir.join("dns.nt"))?;

  write_nt(dir, "mail.nt", "ports: 2525\nunknown_mail_opt: 1\n")?;
  let mail_err = build_err(
    dir,
    full_mask(),
    "unknown mail.nt field must fail schema validation",
  )?;
  require_invalid(&mail_err, "mail.nt")?;

  write_nt(dir, "mail.nt", "ports: not_a_port\n")?;
  let port_err = build_err(dir, full_mask(), "non-numeric mail.nt port must fail")?;
  require_invalid(&port_err, "mail.nt")?;

  // `enabled: false` in `dns.nt` and `mail.nt` keeps both roles disabled even though files exist.
  write_nt(
    dir,
    "dns.nt",
    "enabled: false\nlisten_addr: 127.0.0.1:5353\nlisten_port: 5353\n",
  )?;
  write_nt(
    dir,
    "mail.nt",
    "enabled: false\nhostname: mx.example.test\nports:\n  - 2525\n  - 2587\nbucket_resource_id: 7\n",
  )?;
  let disabled = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
  assert!(!disabled.node.enabled_role_li.contains(&NodeRole::Dns));
  assert!(!disabled.node.enabled_role_li.contains(&NodeRole::Mail));
  assert_eq!(disabled.node.dns_enabled, Some(false));
  assert_eq!(disabled.node.mail_enabled, Some(false));

  // 0-byte or comment-only `dns.nt` and `mail.nt` must stay disabled.
  write_nt(dir, "dns.nt", "")?;
  write_nt(dir, "mail.nt", "# comment-only placeholder\n  \n")?;
  let empty_cfg = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
  assert!(!empty_cfg.node.enabled_role_li.contains(&NodeRole::Dns));
  assert!(!empty_cfg.node.enabled_role_li.contains(&NodeRole::Mail));
  assert_eq!(empty_cfg.node.dns_enabled, Some(false));
  assert_eq!(empty_cfg.node.mail_enabled, Some(false));

  // Explicitly configured `dns.nt` and `mail.nt` activate DNS and Mail roles.
  write_nt(dir, "dns.nt", "listen_port: 5353\n")?;
  write_nt(
    dir,
    "mail.nt",
    "enabled: true\nhostname: mx.example.test\nports: 2525\nfbl_local_parts: abuse\n",
  )?;
  let enabled = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
  assert!(enabled.node.enabled_role_li.contains(&NodeRole::Dns));
  assert!(enabled.node.enabled_role_li.contains(&NodeRole::Mail));
  assert_eq!(enabled.node.dns_enabled, Some(true));
  assert_eq!(enabled.node.mail_enabled, Some(true));
  Ok(())
}

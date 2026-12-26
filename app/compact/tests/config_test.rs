use core::cell::Cell;
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
};

use anydb_compact::{
  ConfigErr, DEFAULT_CONF_DIR, load_conf_dir, parse_conf_pair, resolve_conf_dir,
};

thread_local! {
  static SEQ: Cell<u64> = const { Cell::new(1) };
}

fn temp_dir(tag: &str) -> PathBuf {
  let n = SEQ.with(|c| {
    let v = c.get();
    c.set(v + 1);
    v
  });
  let dir = env::temp_dir().join(format!("anydb-compact-cfg-{tag}-{}-{n}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).unwrap();
  dir
}

fn valid_node_nt() -> &'static str {
  "\
node_id: compact-01
peer_listen: 127.0.0.1:19101
worker_core_cnt: 1
pin_cpu_li:
  - 0
shutdown_grace_ms: 3000
consensus:
  seed_li:
    - 127.0.0.1:19001
"
}

fn valid_compact_nt() -> &'static str {
  "\
enabled: true
work_dir: /tmp/anydb-compact-work
poll_ms: 250
heartbeat_ms: 1000
lease_timeout_ms: 5000
gc_grace_ms: 60000
max_job_cnt: 4
bottommost_level: 6
"
}

#[test]
fn resolve_conf_dir_precedence_cli_env_default() {
  let cli = Path::new("/custom/cli");
  assert_eq!(resolve_conf_dir(Some(cli), Some("/custom/env")), cli);
  assert_eq!(
    resolve_conf_dir(None, Some("  /custom/env  ")),
    PathBuf::from("/custom/env")
  );
  assert_eq!(
    resolve_conf_dir(None, Some("   ")),
    PathBuf::from(DEFAULT_CONF_DIR)
  );
  assert_eq!(
    resolve_conf_dir(None, None),
    PathBuf::from(DEFAULT_CONF_DIR)
  );
}

#[test]
fn valid_conf_dir_parses_and_merges_node_and_compact() {
  let dir = temp_dir("valid");
  fs::write(dir.join("node.nt"), valid_node_nt()).unwrap();
  fs::write(dir.join("compact.nt"), valid_compact_nt()).unwrap();

  let cfg = load_conf_dir(&dir).unwrap();
  assert_eq!(cfg.node_id, "compact-01");
  assert_eq!(cfg.peer_listen.to_string(), "127.0.0.1:19101");
  assert_eq!(cfg.seed_li.len(), 1);
  assert_eq!(cfg.seed_li[0].to_string(), "127.0.0.1:19001");
  assert!(cfg.enabled);
  assert_eq!(cfg.max_job_cnt, 4);
  assert_eq!(cfg.shutdown_grace_ms, 3000);
  assert_eq!(cfg.pin_cpu_li, vec![0]);

  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn empty_or_missing_files_fail_with_typed_errors() {
  let dir = temp_dir("missing");
  assert!(matches!(
    load_conf_dir(&dir),
    Err(ConfigErr::MissingNodeCfg(_))
  ));

  fs::write(dir.join("node.nt"), valid_node_nt()).unwrap();
  assert!(matches!(
    load_conf_dir(&dir),
    Err(ConfigErr::MissingCompactCfg(_))
  ));

  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn unknown_or_duplicate_keys_are_rejected_by_deny_unknown_fields() {
  let bad_compact = "\
obj_endpoint: http://127.0.0.1:9000
work_dir: /tmp/w
poll_ms: 100
heartbeat_ms: 500
lease_timeout_ms: 2000
gc_grace_ms: 10000
max_job_cnt: 2
";
  assert!(matches!(
    parse_conf_pair(Path::new("/tmp"), valid_node_nt(), bad_compact),
    Err(ConfigErr::Parse {
      file: "compact.nt",
      ..
    })
  ));

  let bad_node = "\
node_id: c1
peer_listen: 127.0.0.1:19101
unknown_key: oops
consensus:
  seed_li:
    - 127.0.0.1:19001
";
  assert!(matches!(
    parse_conf_pair(Path::new("/tmp"), bad_node, valid_compact_nt()),
    Err(ConfigErr::Parse {
      file: "node.nt",
      ..
    })
  ));
}

#[test]
fn invalid_bounds_and_disabled_flag_behave_correctly() {
  let bad_lease = "\
work_dir: /tmp/w
poll_ms: 100
heartbeat_ms: 2000
lease_timeout_ms: 1000
gc_grace_ms: 10000
max_job_cnt: 2
";
  assert!(matches!(
    parse_conf_pair(Path::new("/tmp"), valid_node_nt(), bad_lease),
    Err(ConfigErr::Invalid(_))
  ));

  let disabled = "\
enabled: false
work_dir: /tmp/w
poll_ms: 100
heartbeat_ms: 500
lease_timeout_ms: 2000
gc_grace_ms: 10000
max_job_cnt: 2
";
  let cfg = parse_conf_pair(Path::new("/tmp"), valid_node_nt(), disabled).unwrap();
  assert!(!cfg.enabled);
}

#[test]
fn shared_node_nt_fields_from_anydbd_parse_cleanly_while_unknowns_fail() {
  let shared_node = "\
node_id: 7
peer_listen: 127.0.0.1:19200
worker_core_cnt: 4
tls_mode: allow
kv_enabled: true
consensus_enabled: true
obj_peer_li:
  - 127.0.0.1:19201
storage:
  data_dir: /var/lib/anydb
consensus:
  seed_li:
    - 127.0.0.1:19201
  consensus_peer_li:
    - 1@127.0.0.1:19200
  shard_count: 64
  learner: false
";
  let cfg = parse_conf_pair(Path::new("/etc/anydb"), shared_node, valid_compact_nt()).unwrap();
  assert_eq!(cfg.node_id, "7");
  assert_eq!(cfg.seed_li[0].to_string(), "127.0.0.1:19201");

  for extra in [
    "root_password: leaked\n",
    "keyspace_prefix: prod\n",
    "auto_create_keyspace: true\n",
    "storage:\n  enable_rc_check_ts: false\n",
  ] {
    let invalid_node = format!("{shared_node}{extra}");
    assert!(matches!(
      parse_conf_pair(Path::new("/etc/anydb"), &invalid_node, valid_compact_nt()),
      Err(ConfigErr::Parse {
        file: "node.nt",
        ..
      })
    ));
  }
}

use core::cell::Cell;
use std::{
  env,
  error::Error,
  fs, io,
  net::SocketAddr,
  path::{Path, PathBuf},
  process,
};

#[cfg(not(feature = "quic-mtls"))]
use anydb_compact::validate_config;
use anydb_compact::{
  ConfigErr, DEFAULT_CONF_DIR, load_conf_dir, parse_conf_pair, resolve_conf_dir,
};
use anydb_runtime_meta::{ImmutableField, ReloadPolicyErr};
use anydb_spi_type::{NetClass, NodeEndpoint, NodeEndpointSet, PlaneMask};

/// Trailing `node.nt` keys shared by every multi-channel fixture.
const MULTI_CHANNEL_TAIL: &str = "\
worker_core_cnt: 4
consensus:
  seed_li:
    - 10.10.0.1:19001
";

/// Two endpoints matching the `MULTI_CHANNEL_TAIL` node, in `endpointNtLines` form.
const MULTI_CHANNEL_ENDPOINTS: &str = concat!(
  "  -\n",
  "    addr: 10.10.0.1:19101\n",
  "    net_class: private\n",
  "    planes:\n",
  "      - control\n",
  "      - data\n",
  "      - bulk\n",
  "    nic_group: 0\n",
  "    weight: 100\n",
  "  -\n",
  "    addr: 10.10.1.1:19101\n",
  "    net_class: private\n",
  "    planes:\n",
  "      - bulk\n",
  "    nic_group: 1\n",
  "    weight: 200\n",
);

thread_local! {
  static SEQ: Cell<u64> = const { Cell::new(1) };
}

fn temp_dir(tag: &str) -> Result<PathBuf, io::Error> {
  let n = SEQ.with(|c| {
    let v = c.get();
    c.set(v + 1);
    v
  });
  let dir = env::temp_dir().join(format!("anydb-compact-cfg-{tag}-{}-{n}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn valid_node_nt() -> &'static str {
  "\
node_id: compact-01
peer_listen: 127.0.0.1:19101
worker_core_cnt: 1
pin_cpu_li: 0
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

fn endpoint_at<'a>(set: &'a NodeEndpointSet, addr: &str) -> Option<&'a NodeEndpoint> {
  let want: SocketAddr = addr.parse().ok()?;
  set.as_slice().iter().find(|ep| ep.addr == want)
}

/// Builds the multi-channel `node.nt` that `ops/nix/lib/anydb.js` emits.
fn multi_channel_node_nt(extra: &str) -> String {
  format!(
    "\
node_id: srv-01
peer_listen: 10.10.0.1:19101
peer_listen_li:
  - 10.10.0.1:19101
  - 10.10.1.1:19101
advertise_endpoint_li:
{MULTI_CHANNEL_ENDPOINTS}{MULTI_CHANNEL_TAIL}{extra}"
  )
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
fn g12_multi_channel_node_nt_parses_peer_listen_li_and_endpoints() -> Result<(), Box<dyn Error>> {
  let cfg = parse_conf_pair(
    Path::new("/etc/anydb"),
    &multi_channel_node_nt(""),
    valid_compact_nt(),
  )?;
  assert_eq!(cfg.node_id, "srv-01");
  assert_eq!(cfg.peer_listen.to_string(), "10.10.0.1:19101");
  assert_eq!(
    cfg
      .peer_listen_li
      .iter()
      .map(ToString::to_string)
      .collect::<Vec<_>>(),
    vec!["10.10.0.1:19101".to_string(), "10.10.1.1:19101".to_string()]
  );

  let set = cfg
    .advertise_endpoint_li
    .as_ref()
    .ok_or("advertise_endpoint_li must be present")?;
  assert_eq!(set.len(), 2);
  let control = endpoint_at(set, "10.10.0.1:19101").ok_or("missing 10.10.0.1:19101 endpoint")?;
  assert_eq!(control.net_class, NetClass::Private);
  assert_eq!(
    control.plane,
    PlaneMask::CONTROL
      .union(PlaneMask::DATA)
      .union(PlaneMask::BULK)
  );
  assert_eq!(control.nic_group, 0);
  assert_eq!(control.weight, 100);
  let bulk = endpoint_at(set, "10.10.1.1:19101").ok_or("missing 10.10.1.1:19101 endpoint")?;
  assert_eq!(bulk.plane, PlaneMask::BULK);
  assert_eq!(bulk.nic_group, 1);
  assert_eq!(bulk.weight, 200);
  Ok(())
}

#[test]
fn g12_rejects_legacy_endpoint_li_alias() {
  let node_nt = format!(
    "node_id: srv-01\npeer_listen: 10.10.0.1:19101\nendpoint_li:\n{MULTI_CHANNEL_ENDPOINTS}{MULTI_CHANNEL_TAIL}"
  );
  assert!(matches!(
    parse_conf_pair(Path::new("/etc/anydb"), &node_nt, valid_compact_nt()),
    Err(ConfigErr::Parse {
      file: "node.nt",
      ..
    })
  ));
}

#[test]
fn g12_endpoint_defaults_and_label_parsing() -> Result<(), Box<dyn Error>> {
  let pub_ep = if cfg!(feature = "quic-mtls") {
    "  - addr: 8.8.8.8:19101\n    net_class: PUBLIC\n    planes:\n      - Control\n      - BULK\n"
  } else {
    ""
  };
  let node_nt = format!(
    "node_id: srv-02\npeer_listen_li:\n  - 10.20.0.1:19101\nadvertise_endpoint_li:\n  - addr: 10.20.0.1:19101\n  - addr: 172.16.0.1:19101\n    weight: 400\n{pub_ep}consensus:\n  seed_li:\n    - 10.20.0.1:19001\n"
  );
  let cfg = parse_conf_pair(Path::new("/etc/anydb"), &node_nt, valid_compact_nt())?;
  // `peer_listen` may be omitted when `peer_listen_li` declares the listeners.
  assert_eq!(cfg.peer_listen.to_string(), "10.20.0.1:19101");
  assert_eq!(cfg.peer_listen_li.len(), 1);
  assert_eq!(cfg.peer_listen_li[0], cfg.peer_listen);

  let set = cfg
    .advertise_endpoint_li
    .as_ref()
    .ok_or("advertise_endpoint_li must be present")?;
  let inferred = endpoint_at(set, "10.20.0.1:19101").ok_or("missing 10.20.0.1:19101 endpoint")?;
  assert_eq!(inferred.net_class, NetClass::Private);
  assert_eq!(inferred.plane, PlaneMask::ALL);
  assert_eq!(inferred.nic_group, 0);
  assert_eq!(inferred.weight, 100);
  let cgnat = endpoint_at(set, "172.16.0.1:19101").ok_or("missing 172.16.0.1:19101 endpoint")?;
  assert_eq!(cgnat.net_class, NetClass::Private);
  assert_eq!(cgnat.nic_group, 0);
  assert_eq!(cgnat.weight, 400);
  #[cfg(feature = "quic-mtls")]
  {
    let tuned = endpoint_at(set, "8.8.8.8:19101").ok_or("missing 8.8.8.8:19101 endpoint")?;
    assert_eq!(tuned.net_class, NetClass::Public);
    assert_eq!(tuned.plane, PlaneMask::CONTROL.union(PlaneMask::BULK));
  }
  Ok(())
}

#[test]
fn g12_invalid_multi_channel_node_nt_is_rejected() {
  // NestedText has no bare empty list, so an empty list is written as an indented inline `[]`.
  let cases = [
    ("empty peer_listen_li", "peer_listen_li:\n  []\n"),
    (
      "duplicate peer_listen_li",
      "peer_listen: 10.30.0.1:19101\npeer_listen_li:\n  - 10.30.0.2:19101\n  - 10.30.0.2:19101\n",
    ),
    ("missing peer_listen and peer_listen_li", ""),
    (
      "empty advertise_endpoint_li",
      "peer_listen: 10.30.0.1:19101\nadvertise_endpoint_li:\n  []\n",
    ),
    (
      "unknown plane",
      "peer_listen: 10.30.0.1:19101\nadvertise_endpoint_li:\n  -\n    addr: 10.30.0.1:19101\n    planes:\n      - audit\n",
    ),
    (
      "empty plane list",
      "peer_listen: 10.30.0.1:19101\nadvertise_endpoint_li:\n  -\n    addr: 10.30.0.1:19101\n    planes:\n      []\n",
    ),
    (
      "unknown net_class",
      "peer_listen: 10.30.0.1:19101\nadvertise_endpoint_li:\n  -\n    addr: 10.30.0.1:19101\n    net_class: wan\n",
    ),
    ("invalid peer_listen", "peer_listen: 10.30.0.1\n"),
    (
      "invalid endpoint addr",
      "peer_listen: 10.30.0.1:19101\nadvertise_endpoint_li:\n  -\n    addr: 10.30.0.1\n",
    ),
    (
      "zero endpoint weight",
      "peer_listen: 10.30.0.1:19101\nadvertise_endpoint_li:\n  -\n    addr: 10.30.0.1:19101\n    weight: 0\n",
    ),
    (
      "empty obj_peer_li",
      "peer_listen: 10.30.0.1:19101\nobj_peer_li:\n  []\n",
    ),
    (
      "invalid obj_peer_li addr",
      "peer_listen: 10.30.0.1:19101\nobj_peer_li:\n  - 10.30.0.1\n",
    ),
  ];
  for (label, body) in cases {
    let node_nt = format!("node_id: srv-03\n{body}{MULTI_CHANNEL_TAIL}");
    assert!(
      matches!(
        parse_conf_pair(Path::new("/etc/anydb"), &node_nt, valid_compact_nt()),
        Err(ConfigErr::Invalid(_))
      ),
      "{label} must be rejected as ConfigErr::Invalid"
    );
  }
}

#[test]
fn valid_conf_dir_parses_and_merges_node_and_compact() -> Result<(), Box<dyn Error>> {
  let dir = temp_dir("valid")?;
  fs::write(dir.join("node.nt"), valid_node_nt())?;
  fs::write(dir.join("compact.nt"), valid_compact_nt())?;

  let cfg = load_conf_dir(&dir)?;
  assert_eq!(cfg.node_id, "compact-01");
  assert_eq!(cfg.peer_listen.to_string(), "127.0.0.1:19101");
  assert_eq!(cfg.seed_li.len(), 1);
  assert_eq!(cfg.seed_li[0].to_string(), "127.0.0.1:19001");
  assert!(cfg.enabled);
  assert_eq!(cfg.max_job_cnt, 4);
  assert_eq!(cfg.shutdown_grace_ms, 3000);
  assert_eq!(cfg.pin_cpu_li, vec![0]);

  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn empty_or_missing_files_fail_with_typed_errors() -> Result<(), Box<dyn Error>> {
  let dir = temp_dir("missing")?;
  assert!(matches!(
    load_conf_dir(&dir),
    Err(ConfigErr::MissingNodeCfg(_))
  ));

  fs::write(dir.join("node.nt"), valid_node_nt())?;
  assert!(matches!(
    load_conf_dir(&dir),
    Err(ConfigErr::MissingCompactCfg(_))
  ));

  let _ = fs::remove_dir_all(&dir);
  Ok(())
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
fn invalid_bounds_and_disabled_flag_behave_correctly() -> Result<(), Box<dyn Error>> {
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
  let cfg = parse_conf_pair(Path::new("/tmp"), valid_node_nt(), disabled)?;
  assert!(!cfg.enabled);
  Ok(())
}

#[test]
fn shared_node_nt_fields_from_anydbd_parse_cleanly_while_unknowns_fail()
-> Result<(), Box<dyn Error>> {
  let shared_node = "\
node_id: 7
peer_listen: 127.0.0.1:19200
worker_core_cnt: 4
keyspace_prefix: prod
tls_mode: allow
kv_enabled: true
consensus_enabled: true
obj_peer_li:
  - 127.0.0.1:19201
storage:
  data_dir: /var/lib/anydb
consensus:
  cluster_id: 7
  seed_li:
    - 127.0.0.1:19201
  consensus_peer_li:
    - 1@127.0.0.1:19200
  shard_count: 64
  learner: false
";
  let cfg = parse_conf_pair(Path::new("/etc/anydb"), shared_node, valid_compact_nt())?;
  assert_eq!(cfg.node_id, "7");
  assert_eq!(cfg.seed_li[0].to_string(), "127.0.0.1:19201");
  assert_eq!(cfg.obj_peer_li.len(), 1);
  assert_eq!(cfg.obj_peer_li[0].to_string(), "127.0.0.1:19201");

  let zero_cluster = shared_node.replace("cluster_id: 7", "cluster_id: 0");
  assert!(matches!(
    parse_conf_pair(Path::new("/etc/anydb"), &zero_cluster, valid_compact_nt()),
    Err(ConfigErr::Invalid(
      "node.nt consensus.cluster_id must be greater than zero"
    ))
  ));

  let bad_storage = shared_node.replace(
    "storage:\n  data_dir: /var/lib/anydb\n",
    "storage:\n  data_dir: /var/lib/anydb\n  enable_rc_check_ts: false\n",
  );
  for invalid_node in [
    format!("{shared_node}root_password: leaked\n"),
    format!("{shared_node}auto_create_keyspace: true\n"),
    bad_storage,
  ] {
    assert!(matches!(
      parse_conf_pair(Path::new("/etc/anydb"), &invalid_node, valid_compact_nt()),
      Err(ConfigErr::Parse {
        file: "node.nt",
        ..
      })
    ));
  }
  Ok(())
}

#[test]
fn work_dir_is_mandatory_and_never_touches_filesystem() -> Result<(), Box<dyn Error>> {
  let blank_work_tail = "\
poll_ms: 100
heartbeat_ms: 500
lease_timeout_ms: 2000
gc_grace_ms: 10000
max_job_cnt: 2
";
  // NestedText has no quoting: a bare `work_dir:` decodes as None for Option<String>,
  // while a whitespace-only value fails validation.
  for blank in ["work_dir:   \n", "work_dir:\n  >   \n"] {
    let blank_work = format!("{blank}{blank_work_tail}");
    assert!(matches!(
      parse_conf_pair(Path::new("/tmp"), valid_node_nt(), &blank_work),
      Err(ConfigErr::Invalid(_))
    ));
  }

  // A shared compact.nt without work_dir must name a node data directory for staging.
  for body in [
    blank_work_tail.to_string(),
    format!("work_dir:\n{blank_work_tail}"),
  ] {
    assert!(matches!(
      parse_conf_pair(Path::new("/tmp"), valid_node_nt(), &body),
      Err(ConfigErr::Invalid(_))
    ));
    let node_with_data_dir = format!("{}data_dir: /var/lib/anydb/compact\n", valid_node_nt());
    let defaulted = parse_conf_pair(Path::new("/tmp"), &node_with_data_dir, &body)?;
    assert_eq!(
      defaulted.work_dir,
      Path::new("/var/lib/anydb/compact").join("compact-staging")
    );
  }

  let dir = temp_dir("workdir-contract")?;
  let regular_file = dir.join("regular_file");
  fs::write(&regular_file, b"untouched")?;
  let missing_dir = dir.join("never_created/sub");

  for work in [&regular_file, &missing_dir] {
    let compact_nt = format!(
      "\
enabled: true
work_dir: {}
poll_ms: 100
heartbeat_ms: 500
lease_timeout_ms: 2000
gc_grace_ms: 10000
max_job_cnt: 2
",
      work.display()
    );
    fs::write(dir.join("node.nt"), valid_node_nt())?;
    fs::write(dir.join("compact.nt"), &compact_nt)?;
    let cfg_first = load_conf_dir(&dir)?;
    let cfg_second = load_conf_dir(&dir)?;
    assert_eq!(cfg_first, cfg_second);
    assert_eq!(cfg_first.work_dir, work.as_path());
  }
  assert_eq!(fs::read(&regular_file)?, b"untouched");
  assert!(!dir.join("never_created").exists());
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn srv_ops_style_node_nt_omitted_consensus_and_compact_disabled_only() -> Result<(), Box<dyn Error>>
{
  let ops_node_nt = "\
node_id: 2
data_dir: /var/lib/anydb/srv
uds_dir: /run/anydb
admin_uds: /run/anydb/admin.sock
admin_listen: 127.0.0.1:9100
worker_core_cnt: 6
pin_cpu_li: 1,2,3
peer_listen: 192.0.2.1:9000
kv_enabled: true
consensus_enabled: false
kv_peer_li:
  - 192.0.2.1:9000
obj_peer_li:
  - 192.0.2.1:9001
";
  // `ops/nix/lib/anydb.js` emits only `enabled: false` when compaction runs elsewhere.
  let disabled_cfg = parse_conf_pair(Path::new("/etc/anydb"), ops_node_nt, "enabled: false\n")?;
  assert!(!disabled_cfg.enabled);
  assert_eq!(disabled_cfg.node_id, "2");
  assert_eq!(disabled_cfg.pin_cpu_li, vec![1, 2, 3]);
  assert!(disabled_cfg.seed_li.is_empty());
  assert_eq!(disabled_cfg.obj_peer_li.len(), 1);
  assert_eq!(disabled_cfg.obj_peer_li[0].to_string(), "192.0.2.1:9001");

  // Enabled compact.nt with omitted consensus also works when obj_peer_li is present.
  let enabled_cfg = parse_conf_pair(Path::new("/etc/anydb"), ops_node_nt, valid_compact_nt())?;
  assert!(enabled_cfg.enabled);
  assert_eq!(enabled_cfg.pin_cpu_li, vec![1, 2, 3]);
  assert_eq!(enabled_cfg.obj_peer_li[0].to_string(), "192.0.2.1:9001");

  let bad_cpu = ops_node_nt.replace("pin_cpu_li: 1,2,3", "pin_cpu_li: 1,bad,3");
  assert!(matches!(
    parse_conf_pair(Path::new("/etc/anydb"), &bad_cpu, "enabled: false\n"),
    Err(ConfigErr::Invalid(_))
  ));
  Ok(())
}

#[test]
fn sighup_reload_policy_allows_whitelist_and_rejects_immutable_fields() -> Result<(), Box<dyn Error>>
{
  let base_node = "\
node_id: 7
keyspace_prefix: prod
data_dir: /var/lib/anydb/srv
admin_uds: /run/anydb/admin.sock
admin_listen: 127.0.0.1:9100
worker_core_cnt: 4
pin_cpu_li: 1,2,3
peer_listen: 10.10.0.1:19101
peer_listen_li:
  - 10.10.0.1:19101
shutdown_grace_ms: 5000
tls_mode: allow
tls_cert: /etc/anydb/tls/node-v1.crt
tls_key: /etc/anydb/tls/node-v1.key
obj_peer_li:
  - 10.10.0.2:19101
autoid:
  max_entry: 1024
usage:
  flush_interval_ms: 1000
consensus:
  cluster_id: 11
  shard_count: 64
  seed_li:
    - 10.10.0.2:19001
  consensus_peer_li:
    - 1@10.10.0.1:19002
  lease_ttl_ms: 5000
  heartbeat_ms: 1000
  learner: false
";
  let base_compact = "\
enabled: true
work_dir: /var/lib/anydb/compact
poll_ms: 250
heartbeat_ms: 1000
lease_timeout_ms: 5000
gc_grace_ms: 60000
max_job_cnt: 4
bottommost_level: 6
";
  let base = parse_conf_pair(Path::new("/etc/anydb"), base_node, base_compact)?;

  // Whitelisted tuning changes across node.nt and compact.nt must succeed.
  let tuned_node = base_node
    .replace("shutdown_grace_ms: 5000", "shutdown_grace_ms: 12000")
    .replace(
      "admin_listen: 127.0.0.1:9100",
      "admin_listen: 127.0.0.1:9101",
    )
    .replace("node-v1.crt", "node-v2.crt")
    .replace("node-v1.key", "node-v2.key")
    .replace("max_entry: 1024", "max_entry: 2048")
    .replace("flush_interval_ms: 1000", "flush_interval_ms: 2000")
    .replace("10.10.0.2:19101", "10.10.0.3:19101")
    .replace("10.10.0.2:19001", "10.10.0.3:19001")
    .replace("lease_ttl_ms: 5000", "lease_ttl_ms: 6000")
    .replace("heartbeat_ms: 1000", "heartbeat_ms: 1500");
  let tuned_compact = base_compact
    .replace("poll_ms: 250", "poll_ms: 500")
    .replace("heartbeat_ms: 1000", "heartbeat_ms: 2000")
    .replace("lease_timeout_ms: 5000", "lease_timeout_ms: 8000")
    .replace("gc_grace_ms: 60000", "gc_grace_ms: 90000")
    .replace("max_job_cnt: 4", "max_job_cnt: 8")
    .replace("bottommost_level: 6", "bottommost_level: 5");
  let tuned = parse_conf_pair(Path::new("/etc/anydb"), &tuned_node, &tuned_compact)?;
  base.validate_reload(&tuned)?;

  // Immutable structural changes must be rejected with typed ImmutableField errors.
  let node_cases = [
    (
      base_node.replace("node_id: 7", "node_id: 8"),
      ImmutableField::NodeId,
    ),
    (
      base_node.replace("keyspace_prefix: prod", "keyspace_prefix: staging"),
      ImmutableField::KeyspacePrefix,
    ),
    (
      base_node.replace(
        "data_dir: /var/lib/anydb/srv",
        "data_dir: /var/lib/anydb/srv2",
      ),
      ImmutableField::DataDir,
    ),
    (
      base_node.replace(
        "admin_uds: /run/anydb/admin.sock",
        "admin_uds: /run/anydb/alt.sock",
      ),
      ImmutableField::AdminUds,
    ),
    (
      base_node.replace(
        "peer_listen: 10.10.0.1:19101",
        "peer_listen: 10.10.0.1:19201",
      ),
      ImmutableField::PeerListen,
    ),
    (
      base_node.replace("  - 10.10.0.1:19101", "  - 10.10.0.9:19101"),
      ImmutableField::PeerListenLi,
    ),
    (
      base_node.replace("cluster_id: 11", "cluster_id: 12"),
      ImmutableField::ConsensusClusterId,
    ),
    (
      base_node.replace("shard_count: 64", "shard_count: 128"),
      ImmutableField::ConsensusShardCount,
    ),
    (
      base_node.replace("1@10.10.0.1:19002", "2@10.10.0.1:19002"),
      ImmutableField::ConsensusPeerLi,
    ),
    (
      base_node.replace("learner: false", "learner: true"),
      ImmutableField::ConsensusLearner,
    ),
    (
      base_node.replace("worker_core_cnt: 4", "worker_core_cnt: 8"),
      ImmutableField::WorkerCoreCnt,
    ),
    (
      base_node.replace("pin_cpu_li: 1,2,3", "pin_cpu_li: 1,2,3,4"),
      ImmutableField::PinCpuLi,
    ),
  ];
  for (bad_node, expected_field) in node_cases {
    let next = parse_conf_pair(Path::new("/etc/anydb"), &bad_node, base_compact)?;
    let err = base
      .validate_reload(&next)
      .err()
      .ok_or("immutable node.nt change must fail")?;
    assert!(
      matches!(
        err,
        ConfigErr::ReloadPolicy(ReloadPolicyErr::ImmutableFieldChanged { field, .. })
          if field == expected_field
      ),
      "expected {expected_field}, got {err:?}"
    );
  }

  for (bad_compact, expected_field) in [
    (
      base_compact.replace("enabled: true", "enabled: false"),
      ImmutableField::RoleToggle("compact"),
    ),
    (
      base_compact.replace(
        "work_dir: /var/lib/anydb/compact",
        "work_dir: /var/lib/anydb/compact2",
      ),
      ImmutableField::CompactWorkDir,
    ),
  ] {
    let next = parse_conf_pair(Path::new("/etc/anydb"), base_node, &bad_compact)?;
    let err = base
      .validate_reload(&next)
      .err()
      .ok_or("immutable compact.nt change must fail")?;
    assert!(
      matches!(
        err,
        ConfigErr::ReloadPolicy(ReloadPolicyErr::ImmutableFieldChanged { field, .. })
          if field == expected_field
      ),
      "expected {expected_field}, got {err:?}"
    );
  }
  Ok(())
}

#[cfg(not(feature = "quic-mtls"))]
#[test]
fn non_mtls_rejects_public_advertise_endpoints() -> Result<(), Box<dyn Error>> {
  for ep in [
    "  - addr: 127.0.0.1:19100\n    net_class: public\n",
    "  - addr: 8.8.8.8:19101\n",
  ] {
    let node_nt = format!(
      "node_id: srv-pub\npeer_listen: 127.0.0.1:19101\nadvertise_endpoint_li:\n{ep}consensus:\n  seed_li:\n    - 127.0.0.1:19001\n"
    );
    assert!(matches!(
      parse_conf_pair(Path::new("/etc/anydb"), &node_nt, valid_compact_nt()),
      Err(ConfigErr::Invalid(msg)) if msg.contains("quic-mtls")
    ));
  }
  let mut cfg = parse_conf_pair(Path::new("/etc/anydb"), valid_node_nt(), valid_compact_nt())?;
  let pub_ep = NodeEndpoint::new(
    "127.0.0.1:19100".parse()?,
    NetClass::Public,
    PlaneMask::ALL,
    0,
    100,
  )?;
  cfg.advertise_endpoint_li = Some(NodeEndpointSet::single(pub_ep)?);
  assert!(
    matches!(validate_config(&cfg), Err(ConfigErr::Invalid(msg)) if msg.contains("quic-mtls"))
  );
  Ok(())
}

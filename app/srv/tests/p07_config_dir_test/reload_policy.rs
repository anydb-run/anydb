//! Tests for shared `ops`/`srv` config parity and SIGHUP whitelist reload policy (`P07`).

use std::{fs::read_to_string, path::Path};

use anydb_runtime_meta::{ImmutableField, ReloadPolicyErr};
use anydb_srv::{
  config::{build_cfg_from_dir_with_mask, load_dir_cfg},
  role::NodeRole,
};

use super::{TempDir, TestResult, empty_matches, full_mask, write_nt};

/// Writes the baseline config files into `tmp` while rooting machine-local paths at `stable`.
///
/// Keeping immutable paths identical across temp dirs isolates the whitelist reload checks.
fn write_baseline_dir(tmp: &TempDir, stable: &Path) -> TestResult {
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    &format!(
      concat!(
        "node_id: 7\n",
        "keyspace_prefix: prod\n",
        "data_dir: {}\n",
        "admin_uds: {}\n",
        "admin_listen: 127.0.0.1:19100\n",
        "worker_core_cnt: 4\n",
        "pin_cpu_li: 1,2,3\n",
        "peer_listen: 127.0.0.1:19200\n",
        "peer_listen_li:\n",
        "  - 127.0.0.1:19200\n",
        "shutdown_grace_ms: 5000\n",
        "tls:\n",
        "  mode: allow\n",
        "  cert: /etc/anydb/node-v1.crt\n",
        "  key: /etc/anydb/node-v1.key\n",
        "autoid:\n",
        "  max_entry: 1024\n",
        "usage:\n",
        "  flush_interval_ms: 1000\n",
        "kv_peer_li:\n",
        "  - 127.0.0.1:19210\n",
        "obj_peer_li:\n",
        "  - 127.0.0.1:19211\n",
        "consensus:\n",
        "  cluster_id: 11\n",
        "  shard_count: 64\n",
        "  init_shard_li:\n",
        "    - 1\n",
        "    - 2\n",
        "  consensus_peer_li:\n",
        "    - 1@127.0.0.1:19200\n",
        "    - 2@127.0.0.1:19201\n",
        "  lease_ttl_ms: 5000\n",
        "  heartbeat_ms: 1000\n",
        "  learner: false\n",
      ),
      stable.join("data").display(),
      stable.join("admin.sock").display(),
    ),
  )?;
  write_nt(
    dir,
    "obj.nt",
    &format!(
      concat!(
        "enabled: true\n",
        "pool_li:\n",
        "  - name: hot\n",
        "    ec: 1+2\n",
        "    stripe_byte: 65536\n",
        "    tier: standard\n",
        "nvme_li:\n",
        "  - path: {}\n",
        "    io_budget_cost: 4096\n",
      ),
      stable.join("nvme0").display(),
    ),
  )?;
  write_nt(dir, "pg.nt", "plain_listen: 127.0.0.1:15432\n")?;
  write_nt(
    dir,
    "compact.nt",
    "enabled: true\npoll_ms: 250\nheartbeat_ms: 1000\nlease_timeout_ms: 5000\ngc_grace_ms: 30000\nmax_job_cnt: 4\n",
  )?;
  Ok(())
}

#[test]
fn ops_style_compact_disabled_and_omitted_consensus_loads_cleanly() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    &format!(
      concat!(
        "node_id: 2\n",
        "data_dir: {}\n",
        "worker_core_cnt: 3\n",
        "pin_cpu_li: 1,2,3\n",
        "peer_listen: 127.0.0.1:19200\n",
      ),
      dir.join("data").display(),
    ),
  )?;
  write_nt(dir, "compact.nt", "enabled: false\n")?;

  let cfg = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
  assert_eq!(cfg.engine.shared.node_id, Some(2));
  assert_eq!(cfg.engine.shared.pin_cpu_li, vec![1, 2, 3]);
  assert!(!cfg.node.enabled_role_li.contains(&NodeRole::Compact));
  assert!(!cfg.node.enabled_role_li.contains(&NodeRole::Consensus));
  assert!(cfg.dir_services.compact.is_none());
  Ok(())
}

#[test]
fn reload_policy_allows_whitelist_and_rejects_immutable_fields() -> TestResult {
  let tmp = TempDir::new();
  write_baseline_dir(&tmp, tmp.path())?;
  let dir = tmp.path();
  let base_snap = load_dir_cfg(dir)?.to_reload_snapshot();

  // Whitelisted tuning reload: shutdown_grace_ms, admin_listen, tls cert rotation,
  // usage, autoid, storage.peer_endpoint_li, kv_peer_li, obj_peer_li, compact tuning.
  let tuned_dir = TempDir::new();
  write_baseline_dir(&tuned_dir, dir)?;
  let tdir = tuned_dir.path();
  let orig_node = read_to_string(tdir.join("node.nt"))?;
  let tuned_node = orig_node
    .replace("shutdown_grace_ms: 5000", "shutdown_grace_ms: 15000")
    .replace(
      "admin_listen: 127.0.0.1:19100",
      "admin_listen: 127.0.0.1:19102",
    )
    .replace("node-v1.crt", "node-v2.crt")
    .replace("node-v1.key", "node-v2.key")
    .replace("max_entry: 1024", "max_entry: 4096")
    .replace("flush_interval_ms: 1000", "flush_interval_ms: 2500")
    .replace("127.0.0.1:19210", "127.0.0.1:19310")
    .replace("127.0.0.1:19211", "127.0.0.1:19311")
    .replace("lease_ttl_ms: 5000", "lease_ttl_ms: 7500")
    .replace("heartbeat_ms: 1000", "heartbeat_ms: 1500")
    + "storage:\n  peer_endpoint_li: 127.0.0.1:19200,127.0.0.1:19201\n";
  write_nt(tdir, "node.nt", &tuned_node)?;
  write_nt(
    tdir,
    "compact.nt",
    "enabled: true\npoll_ms: 500\nheartbeat_ms: 2000\nlease_timeout_ms: 9000\ngc_grace_ms: 45000\nmax_job_cnt: 8\n",
  )?;
  write_nt(
    tdir,
    "pg.nt",
    "plain_listen: 127.0.0.1:15432\ndefault_org_timeout: 30000\n",
  )?;
  let tuned_snap = load_dir_cfg(tdir)?.to_reload_snapshot();
  base_snap.validate_reload(&tuned_snap)?;

  // Immutable structural diffs must be rejected with clear typed ImmutableField errors.
  let base_node = read_to_string(dir.join("node.nt"))?;
  let base_obj = read_to_string(dir.join("obj.nt"))?;
  let cases: Vec<(&str, String, ImmutableField)> = vec![
    (
      "node.nt",
      base_node.replace("node_id: 7", "node_id: 9"),
      ImmutableField::NodeId,
    ),
    (
      "node.nt",
      base_node.replace("keyspace_prefix: prod", "keyspace_prefix: dev"),
      ImmutableField::KeyspacePrefix,
    ),
    (
      "node.nt",
      base_node.replace(
        &dir.join("data").display().to_string(),
        &dir.join("data2").display().to_string(),
      ),
      ImmutableField::DataDir,
    ),
    (
      "node.nt",
      base_node.replace(
        "peer_listen: 127.0.0.1:19200",
        "peer_listen: 127.0.0.1:19299",
      ),
      ImmutableField::PeerListen,
    ),
    (
      "node.nt",
      base_node.replace("shard_count: 64", "shard_count: 128"),
      ImmutableField::ConsensusShardCount,
    ),
    (
      "obj.nt",
      base_obj.replace("nvme0", "nvme1"),
      ImmutableField::ObjNvmeLi,
    ),
    (
      "obj.nt",
      base_obj.replace("ec: 1+2", "ec: 4+2"),
      ImmutableField::ObjPoolEc,
    ),
    (
      "obj.nt",
      base_obj.replace("stripe_byte: 65536", "stripe_byte: 131072"),
      ImmutableField::ObjPoolStripeByte,
    ),
    (
      "obj.nt",
      base_obj.replace("tier: standard", "tier: archive"),
      ImmutableField::ObjPoolTier,
    ),
    (
      "pg.nt",
      String::from("enabled: false\nplain_listen: 127.0.0.1:15432\n"),
      ImmutableField::RoleToggle("pg"),
    ),
  ];

  for (file, body, expected) in cases {
    let mut_dir = TempDir::new();
    write_baseline_dir(&mut_dir, dir)?;
    write_nt(mut_dir.path(), file, &body)?;
    let next_snap = load_dir_cfg(mut_dir.path())?.to_reload_snapshot();
    let err = base_snap
      .validate_reload(&next_snap)
      .err()
      .ok_or("immutable diff must fail")?;
    assert!(
      matches!(
        err,
        ReloadPolicyErr::ImmutableFieldChanged { field, .. } if field == expected
      ),
      "expected {expected}, got {err:?}"
    );
  }
  Ok(())
}

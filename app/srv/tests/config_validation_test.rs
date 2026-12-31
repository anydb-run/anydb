//! Early validation tests for consensus timing bounds, node IDs, and peer IDs.

use std::{
  fs,
  net::SocketAddr,
  path::{Path, PathBuf},
};

use anydb_srv::{
  config::{self, FileCfg, build_cfg_from_dir_with_mask, configure_cmd},
  error::Error as SrvError,
  role::{CompiledRoleMask, validate_dir_services},
};
use clap_args::clap::{ArgMatches, Command};

#[path = "support/socket_dir.rs"]
mod socket_dir;

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Self {
    Self(socket_dir::unique_dir(tag))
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

fn matches(arg_li: &[&str]) -> ArgMatches {
  configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(arg_li)
    .expect("valid CLI arguments")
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

fn write_node_nt(dir: &Path, body: &str) {
  fs::write(dir.join("node.nt"), body).expect("write node.nt fixture");
}

#[test]
fn consensus_lease_ttl_must_exceed_heartbeat_in_dir_and_service_validation() {
  for (idx, (ttl, hb)) in [(500_u64, 500_u64), (300_u64, 500_u64)]
    .into_iter()
    .enumerate()
  {
    let tmp = TempDir::new(&format!("cfg-lease-hb-{idx}"));
    write_node_nt(
      tmp.path(),
      &format!(
        "node_id: 1\nconsensus:\n  cluster_id: 1\n  lease_ttl_ms: {ttl}\n  heartbeat_ms: {hb}\n"
      ),
    );
    let err = build_cfg_from_dir_with_mask(&matches(&["anydbd"]), tmp.path(), full_mask())
      .expect_err("lease_ttl_ms <= heartbeat_ms must be rejected");
    assert!(
      matches!(&err, SrvError::Invalid(msg) if msg.contains("lease_ttl_ms") && msg.contains("heartbeat_ms")),
      "unexpected error for ({ttl}, {hb}): {err}"
    );

    let mut cfg = config::build_cfg(&matches(&["anydbd"]), FileCfg::default()).expect("base cfg");
    cfg.dir_services.lease_ttl_ms = Some(ttl);
    cfg.dir_services.heartbeat_ms = Some(hb);
    let svc_err =
      validate_dir_services(&cfg).expect_err("validate_dir_services must reject lease <= hb");
    assert!(
      matches!(&svc_err, SrvError::Invalid(msg) if msg.contains("lease_ttl_ms") && msg.contains("heartbeat_ms")),
      "unexpected service error for ({ttl}, {hb}): {svc_err}"
    );
  }

  let tmp = TempDir::new("cfg-lease-hb-ok");
  write_node_nt(
    tmp.path(),
    "node_id: 1\nconsensus:\n  cluster_id: 1\n  lease_ttl_ms: 501\n  heartbeat_ms: 500\n",
  );
  let cfg = build_cfg_from_dir_with_mask(&matches(&["anydbd"]), tmp.path(), full_mask())
    .expect("lease_ttl_ms > heartbeat_ms must succeed");
  assert_eq!(cfg.dir_services.lease_ttl_ms, Some(501));
  assert_eq!(cfg.dir_services.heartbeat_ms, Some(500));
  validate_dir_services(&cfg).expect("validate_dir_services accepts lease > hb");
}

#[test]
fn zero_node_id_is_rejected_in_dir_and_cli_parsing() {
  let tmp = TempDir::new("cfg-zero-node");
  write_node_nt(tmp.path(), "node_id: 0\n");

  for args in [&["anydbd"][..], &["anydbd", "--node-id", "7"][..]] {
    let err = build_cfg_from_dir_with_mask(&matches(args), tmp.path(), full_mask())
      .expect_err("node.nt node_id: 0 must be rejected");
    assert!(
      matches!(&err, SrvError::Invalid(msg) if msg.contains("node_id")),
      "unexpected dir error: {err}"
    );
  }

  let cli_err = config::build_cfg(&matches(&["anydbd", "--node-id", "0"]), FileCfg::default())
    .expect_err("CLI --node-id 0 must be rejected");
  assert!(
    matches!(&cli_err, SrvError::Invalid(msg) if msg.contains("node-id")),
    "unexpected CLI error: {cli_err}"
  );

  let tmp_ok = TempDir::new("cfg-cli-zero-over-dir");
  write_node_nt(tmp_ok.path(), "node_id: 7\n");
  let dir_cli_err = build_cfg_from_dir_with_mask(
    &matches(&["anydbd", "--node-id", "0"]),
    tmp_ok.path(),
    full_mask(),
  )
  .expect_err("CLI --node-id 0 must also fail with dir config");
  assert!(
    matches!(&dir_cli_err, SrvError::Invalid(msg) if msg.contains("node-id")),
    "unexpected dir+CLI error: {dir_cli_err}"
  );
}

#[test]
fn zero_consensus_peer_id_is_rejected_across_entry_points() {
  let file: FileCfg = serde_nt::from_str("node:\n  consensus_peer_li:\n    - 0@127.0.0.1:9002\n")
    .expect("parse FileCfg");
  let file_err = config::build_cfg(&matches(&["anydbd"]), file)
    .expect_err("FileCfg zero consensus_peer_li peer_id must fail");
  assert!(
    matches!(&file_err, SrvError::Invalid(msg) if msg.contains("consensus peer") && msg.contains("non-zero")),
    "unexpected FileCfg error: {file_err}"
  );

  let tmp = TempDir::new("cfg-zero-peer");
  write_node_nt(
    tmp.path(),
    "node_id: 1\nconsensus:\n  cluster_id: 1\n  consensus_peer_li:\n    - 0@127.0.0.1:9002\n",
  );
  let dir_err = build_cfg_from_dir_with_mask(&matches(&["anydbd"]), tmp.path(), full_mask())
    .expect_err("node.nt consensus_peer_li zero peer_id must fail");
  assert!(
    matches!(&dir_err, SrvError::Invalid(msg) if msg.contains("consensus peer") && msg.contains("non-zero")),
    "unexpected dir error: {dir_err}"
  );

  let mut cfg = config::build_cfg(&matches(&["anydbd"]), FileCfg::default()).expect("base cfg");
  let addr: SocketAddr = "127.0.0.1:9002".parse().expect("socket addr");
  cfg.node.consensus_peer_li = vec![(0, addr)];
  let val_err = cfg
    .validate()
    .expect_err("DaemonCfg::validate must reject peer_id == 0");
  assert!(
    matches!(&val_err, SrvError::Invalid(msg) if msg.contains("consensus_peer_li") && msg.contains("greater than zero")),
    "unexpected validate error: {val_err}"
  );
}

//! Node id resolution of the non-PostgreSQL listener assembly.

use anydb_net::PID_NODE_MASK;
use anydb_srv::{
  config::{self, FileCfg, configure_cmd},
  server::cluster_node_id,
};
use clap_args::clap::{ArgMatches, Command};

fn matches(arg_li: &[&str]) -> ArgMatches {
  configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(arg_li)
    .expect("valid arguments")
}

fn cfg_with(node_id: Option<u32>) -> anydb_srv::DaemonCfg {
  config::build_cfg(
    &matches(&["anydbd"]),
    FileCfg {
      node_id,
      ..FileCfg::default()
    },
  )
  .expect("resolved configuration")
}

#[test]
fn explicit_node_id_is_honored_inside_the_wire_field() {
  assert_eq!(cluster_node_id(&cfg_with(Some(1))).expect("valid id"), 1);
  assert_eq!(
    cluster_node_id(&cfg_with(Some(PID_NODE_MASK))).expect("valid id"),
    PID_NODE_MASK
  );
}

#[test]
fn zero_and_overflowing_node_ids_are_rejected() {
  assert!(cluster_node_id(&cfg_with(Some(0))).is_err());
  assert!(cluster_node_id(&cfg_with(Some(PID_NODE_MASK + 1))).is_err());
}

#[test]
fn a_missing_node_id_is_sampled_inside_the_wire_field() {
  let node_id = cluster_node_id(&cfg_with(None)).expect("sampled node id");
  assert!(
    (1..=PID_NODE_MASK).contains(&node_id),
    "node id {node_id} escaped the wire field"
  );
}

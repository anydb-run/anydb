//! Regression tests for `HI1_29`: `consensus_seed_li` keeps a `peer_listen` port of `0`
//! unmodified while still applying the witness port offset to concrete ports.

#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
mod consensus_seed_tests {
  use std::net::SocketAddr;

  use anydb_srv::{
    config::{self, FileCfg},
    role::ResolvedRoles,
    server::node_topo::consensus_seed_li,
  };
  use clap_args::clap::Command;

  #[test]
  fn consensus_seed_li_keeps_port_zero_peer_listen_unchanged() {
    let matches = config::configure_cmd(Command::new("anydbd"))
      .try_get_matches_from(["anydbd"])
      .expect("parse empty anydbd args");
    let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("build default cfg");
    cfg.node.consensus_peer_li.clear();
    cfg.dir_services.peer_listen_li.clear();
    cfg.node.peer_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
    let roles = ResolvedRoles {
      consensus: true,
      ..ResolvedRoles::default()
    };

    assert_eq!(
      consensus_seed_li(&cfg, roles),
      vec![SocketAddr::from(([127, 0, 0, 1], 0))]
    );

    cfg.node.peer_listen = Some(SocketAddr::from(([127, 0, 0, 1], 40_000)));
    assert_eq!(
      consensus_seed_li(&cfg, roles),
      vec![SocketAddr::from(([127, 0, 0, 1], 40_002))]
    );
  }
}

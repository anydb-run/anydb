//! Valkey sparse database bound of the daemon configuration.

#![cfg(feature = "valkey")]

use anydb_srv::config::{self, FileCfg, configure_cmd};
use clap_args::clap::{ArgMatches, Command};

fn matches(arg_li: &[&str]) -> ArgMatches {
  configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(arg_li)
    .expect("valid arguments")
}

#[test]
fn max_databases_defaults_to_unbounded_and_accepts_a_bound() {
  let cfg =
    config::build_cfg(&matches(&["anydbd"]), FileCfg::default()).expect("default configuration");
  assert_eq!(cfg.valkey.max_databases, 0);

  let file: FileCfg = serde_nt::from_str("valkey:\n  max_databases: 16\n").expect("valkey bound");
  let cfg = config::build_cfg(&matches(&["anydbd"]), file).expect("bounded configuration");
  assert_eq!(cfg.valkey.max_databases, 16);
}

//! Valkey startup validation without the deterministic simulator.
//!
//! A production build must never fall back to an in-memory store when no PD
//! endpoint is configured. The suite exercises the explicit rejection path.

use std::error;

use anydb_srv::config;
use clap_args::clap::Command;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn valkey_without_pd_endpoint_is_rejected() -> TestResult {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--pg-enabled",
    "false",
    "--mariadb-enabled",
    "false",
    "--oracle-enabled",
    "false",
    "--valkey-enabled",
    "true",
    "--valkey-plain-listen",
    "127.0.0.1:0",
    "--admin-listen",
    "127.0.0.1:0",
    "--worker-core-cnt",
    "1",
    "--pd-endpoint-li",
    "",
  ])?;
  let err = config::build_cfg(&matches, config::FileCfg::default())
    .expect_err("an empty pd_endpoint_li must never resolve a daemon configuration");
  assert!(err.to_string().contains("pd_endpoint_li"), "{err}");
  Ok(())
}

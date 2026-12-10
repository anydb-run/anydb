//! Valkey startup validation without the deterministic simulator.
//!
//! A production build must never fall back to an in-memory store when no PD
//! endpoint is configured. This suite only compiles without the `mock` feature,
//! so the explicit rejection path is exercised instead of the simulator path.

#![cfg(not(feature = "mock"))]

use std::{error, time::Duration};

use anydb_net::Shutdown;
use anydb_srv::{config, server};
use clap_args::clap::Command;
use hio::{Runtime, time::timeout};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Deadline that bounds one failed startup.
const STARTUP_DEADLINE: Duration = Duration::from_secs(10);

#[test]
fn valkey_without_pd_endpoint_is_rejected() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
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
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    assert!(cfg.engine.pd_endpoint_li.is_empty());
    let result = timeout(STARTUP_DEADLINE, server::serve(cfg, Shutdown::new()))
      .await
      .map_err(|_| String::from("valkey startup without PD hung"))?;
    let err = result.expect_err("valkey must reject an empty pd_endpoint_li");
    assert!(err.to_string().contains("pd_endpoint_li"), "{err}");
    Ok(())
  })
}

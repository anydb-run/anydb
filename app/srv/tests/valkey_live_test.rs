//! Valkey daemon wiring: TLS gating, `6379` defaults and quota validation.
//!
//! The live end-to-end path needs a real PD/TiKV cluster, so the suite verifies
//! every check that runs before the first gRPC connection is opened and refuses
//! a listener that would otherwise leak a runtime or a background task.

use std::error;

use anydb_base::EngineKind;
use anydb_net::TlsMode;
use anydb_srv::config::{self, EngineFileCfg, FileCfg};
use clap_args::clap::{ArgMatches, Command, Error as ClapError};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Parses the daemon grammar with the requested extra arguments.
fn matches(extra: &[&str]) -> Result<ArgMatches, ClapError> {
  let mut arg_li = vec![
    "anydbd",
    "--pg-enabled",
    "false",
    "--mariadb-enabled",
    "false",
    "--oracle-enabled",
    "false",
    "--valkey-enabled",
    "true",
    "--admin-listen",
    "127.0.0.1:0",
    "--worker-core-cnt",
    "1",
  ];
  arg_li.extend_from_slice(extra);
  config::configure_cmd(Command::new("anydbd")).try_get_matches_from(arg_li)
}

#[test]
fn tls_require_without_material_is_rejected_before_start() -> TestResult {
  let matches = matches(&["--tls-mode", "require"])?;
  let err = config::build_cfg(&matches, FileCfg::default())
    .expect_err("TLS require without certificate material must be refused");
  assert!(err.to_string().contains("tls_cert"), "{err}");
  Ok(())
}

#[test]
fn valkey_defaults_bind_6379_and_the_store_quota() -> TestResult {
  let matches = matches(&[])?;
  let cfg = config::build_cfg(&matches, FileCfg::default())?;
  let listener = cfg
    .engine_cfg(EngineKind::Valkey)
    .expect("the valkey listener is enabled");
  assert_eq!(listener.plain_listen.port(), 6379);
  assert_eq!(EngineKind::Valkey.default_port(), 6379);
  assert_eq!(cfg.valkey.inline_value_max_bytes, 1_024);
  assert_eq!(cfg.valkey.gc_batch_size, 256);
  assert_eq!(cfg.engine.tls_mode, TlsMode::Disabled);
  Ok(())
}

#[test]
fn zero_gc_batch_is_rejected() -> TestResult {
  let matches = matches(&[])?;
  let file = FileCfg {
    valkey: Some(EngineFileCfg {
      gc_batch_size: Some(0),
      ..EngineFileCfg::default()
    }),
    ..FileCfg::default()
  };
  let err = config::build_cfg(&matches, file)
    .expect_err("a zero GC batch must never resolve a daemon configuration");
  assert!(err.to_string().contains("gc_batch_size"), "{err}");
  Ok(())
}

#[test]
fn zero_inline_bound_is_rejected() -> TestResult {
  let matches = matches(&[])?;
  let file = FileCfg {
    valkey: Some(EngineFileCfg {
      inline_value_max_bytes: Some(0),
      ..EngineFileCfg::default()
    }),
    ..FileCfg::default()
  };
  let err = config::build_cfg(&matches, file)
    .expect_err("a zero inline bound must never resolve a daemon configuration");
  assert!(err.to_string().contains("inline_value_max_bytes"), "{err}");
  Ok(())
}

//! CLI and `.nt` precedence, aliases and validation.

use anydb::TlsMode;
use anydb_srv::config::{self, FileCfg, configure_cmd};
use clap_args::clap::{ArgMatches, Command};

fn matches(arg_li: &[&str]) -> ArgMatches {
  configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(arg_li)
    .expect("valid arguments")
}

#[test]
fn default_is_documented_value() {
  let cfg =
    config::build_cfg(&matches(&["anydbd"]), FileCfg::default()).expect("empty configuration");
  assert_eq!(cfg.plain_listen.to_string(), "127.0.0.1:5432");
  assert_eq!(cfg.admin_listen.to_string(), "127.0.0.1:9187");
  assert_eq!(cfg.engine.worker_core_cnt, 1);
  assert_eq!(cfg.engine.keyspace, "anydb");
  assert_eq!(cfg.engine.default_tenant_timeout.statement_ms, 0);
  assert_eq!(cfg.shutdown_grace_ms, 30_000);
  assert!(cfg.engine.pd_endpoint_li.is_empty());
}

#[test]
fn cli_overrides_file_and_file_overrides_default() {
  let file: FileCfg = serde_nt::from_str(
    "keyspace: file_ks\nworker_core_cnt: 3\nautoid:\n  max_entries: 128\n  min_step: 4\n",
  )
  .expect("parse nested text");
  let cfg = config::build_cfg(
    &matches(&[
      "anydb",
      "--keyspace",
      "cli_ks",
      "--autoid-max-entries",
      "64",
    ]),
    file,
  )
  .expect("resolved configuration");
  assert_eq!(cfg.engine.keyspace, "cli_ks");
  assert_eq!(cfg.engine.worker_core_cnt, 3);
  assert_eq!(cfg.engine.autoid.max_entry, 64);
  assert_eq!(cfg.engine.autoid.min_step, 4);
}

#[test]
fn autoid_accepts_both_singular_and_plural_key() {
  let plural: FileCfg = serde_nt::from_str("autoid:\n  max_entries: 99\n").expect("plural alias");
  let singular: FileCfg = serde_nt::from_str("autoid:\n  max_entry: 99\n").expect("singular key");
  assert_eq!(plural.autoid.expect("plural").max_entry, Some(99));
  assert_eq!(singular.autoid.expect("singular").max_entry, Some(99));
}

#[test]
fn invalid_value_is_reported() {
  assert!(
    config::build_cfg(
      &matches(&["anydb", "--tls-mode", "sometimes"]),
      FileCfg::default()
    )
    .is_err()
  );
  assert!(
    config::build_cfg(
      &matches(&["anydb", "--keyspace-id", "16777216"]),
      FileCfg::default()
    )
    .is_err()
  );
  assert!(
    config::build_cfg(
      &matches(&["anydb", "--plain-listen", "not-an-address"]),
      FileCfg::default()
    )
    .is_err()
  );
}

#[test]
fn tls_certificate_pair_switches_to_allow() {
  let cfg = config::build_cfg(
    &matches(&[
      "anydb",
      "--tls-cert",
      "server.crt",
      "--tls-key",
      "server.key",
    ]),
    FileCfg::default(),
  )
  .expect("certificate configuration");
  assert_eq!(cfg.engine.tls_mode, TlsMode::Allow);
}

#[test]
fn explicit_disabled_tls_wins_over_certificate_pair() {
  let cfg = config::build_cfg(
    &matches(&[
      "anydb",
      "--tls-mode",
      "disabled",
      "--tls-cert",
      "server.crt",
      "--tls-key",
      "server.key",
    ]),
    FileCfg::default(),
  )
  .expect("explicit mode is valid");
  assert_eq!(cfg.engine.tls_mode, TlsMode::Disabled);
  assert!(cfg.engine.tls_mode_explicit);
}

#[test]
fn auto_create_keyspace_accepts_an_explicit_false() {
  let file: FileCfg = serde_nt::from_str("auto_create_keyspace: false\n").expect("nested text");
  let cfg = config::build_cfg(&matches(&["anydb"]), file).expect("file override");
  assert!(!cfg.engine.auto_create_keyspace);

  let cfg = config::build_cfg(
    &matches(&["anydb", "--auto-create-keyspace", "false"]),
    FileCfg::default(),
  )
  .expect("cli override");
  assert!(!cfg.engine.auto_create_keyspace);
}

#[test]
fn csv_list_is_trimmed() {
  let cfg = config::build_cfg(
    &matches(&[
      "anydb",
      "--pin-cpu-li",
      "0, 2, 4",
      "--pd-endpoint-li",
      " 10.0.0.1:2379 , 10.0.0.2:2379 ",
    ]),
    FileCfg::default(),
  )
  .expect("list configuration");
  assert_eq!(cfg.engine.pin_cpu_li, vec![0, 2, 4]);
  assert_eq!(
    cfg.engine.pd_endpoint_li,
    vec!["10.0.0.1:2379", "10.0.0.2:2379"]
  );
}

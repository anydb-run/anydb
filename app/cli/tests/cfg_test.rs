//! Global configuration precedence and target formatting tests.

use std::{env, fs, path::PathBuf, process};

use anydb_cli::{
  cfg::{CliFileCfg, OutputFormat, SslMode, Target, parse_duration_ms, split_user_tenant},
  cli::{build_cfg, configure_cmd, load_file_cfg},
};
use clap_args::clap::{ArgMatches, Command};
use hio_cert::client::ClientVerifyMode;

#[test]
fn ssl_mode_selects_connector_verification() {
  assert_eq!(
    SslMode::VerifyFull.tls_client_mode(),
    ClientVerifyMode::VerifyFull
  );
  assert_eq!(
    SslMode::VerifyCa.tls_client_mode(),
    ClientVerifyMode::VerifyCa
  );
  for mode in [
    SslMode::Disable,
    SslMode::Allow,
    SslMode::Prefer,
    SslMode::Require,
  ] {
    assert_eq!(mode.tls_client_mode(), ClientVerifyMode::NoVerify);
  }
}

fn parse_match(arg_li: &[&str]) -> ArgMatches {
  let mut full = vec!["anydb"];
  full.extend_from_slice(arg_li);
  configure_cmd(Command::new("anydb"))
    .try_get_matches_from(full)
    .expect("arguments parse")
}

fn temp_path(tag: &str) -> PathBuf {
  env::temp_dir().join(format!("anydb_cli_{}_{tag}.nt", process::id()))
}

#[test]
fn nested_text_file_is_parsed() {
  let path = temp_path("file");
  fs::write(
    &path,
    "host: file-host\nport: 6000\nuser: bob\npassword: s3cret\n\
     sslmode: require\nformat: json\ndefault_tenant_timeout: 7s\n",
  )
  .expect("write config");
  let file = load_file_cfg(Some(&path)).expect("load config");
  fs::remove_file(&path).expect("remove config");
  assert_eq!(file.host.as_deref(), Some("file-host"));
  assert_eq!(file.port, Some(6000));
  assert_eq!(file.sslmode, Some(SslMode::Require));
  assert_eq!(file.format, Some(OutputFormat::Json));
  assert_eq!(file.default_tenant_timeout.as_deref(), Some("7s"));
}

#[test]
fn command_line_wins_over_file() {
  let parsed = parse_match(&[
    "--host",
    "cli-host",
    "--port",
    "6543",
    "--sslmode",
    "verify-full",
    "--format",
    "csv",
    "shell",
  ]);
  let file = CliFileCfg {
    host: Some(String::from("file-host")),
    port: Some(1234),
    sslmode: Some(SslMode::Disable),
    format: Some(OutputFormat::Table),
    ..CliFileCfg::default()
  };
  let cfg = build_cfg(&parsed, file).expect("resolve config");
  assert_eq!(cfg.host, "cli-host");
  assert_eq!(cfg.port, 6543);
  assert_eq!(cfg.sslmode, SslMode::VerifyFull);
  assert_eq!(cfg.format, OutputFormat::Csv);
}

#[test]
fn no_tls_overrides_sslmode() {
  let parsed = parse_match(&["--no-tls", "--sslmode", "require", "shell"]);
  let cfg = build_cfg(&parsed, CliFileCfg::default()).expect("resolve config");
  assert_eq!(cfg.sslmode, SslMode::Disable);
}

#[test]
fn cli_sslmode_wins_over_file_no_tls() {
  let parsed = parse_match(&["--sslmode", "require", "shell"]);
  let file = CliFileCfg {
    no_tls: Some(true),
    sslmode: Some(SslMode::VerifyFull),
    ..CliFileCfg::default()
  };
  let cfg = build_cfg(&parsed, file).expect("resolve config");
  assert_eq!(cfg.sslmode, SslMode::Require);
}

#[test]
fn file_no_tls_disables_file_sslmode() {
  let parsed = parse_match(&["shell"]);
  let file = CliFileCfg {
    no_tls: Some(true),
    sslmode: Some(SslMode::Require),
    ..CliFileCfg::default()
  };
  let cfg = build_cfg(&parsed, file).expect("resolve config");
  assert_eq!(cfg.sslmode, SslMode::Disable);
}

#[test]
fn file_defaults_fill_missing_values() {
  let parsed = parse_match(&["shell"]);
  let file = CliFileCfg {
    sslmode: Some(SslMode::Allow),
    format: Some(OutputFormat::Json),
    default_tenant_timeout: Some(String::from("250ms")),
    ..CliFileCfg::default()
  };
  let cfg = build_cfg(&parsed, file).expect("resolve config");
  assert_eq!(cfg.sslmode, SslMode::Allow);
  assert_eq!(cfg.format, OutputFormat::Json);
  assert_eq!(cfg.default_tenant_timeout, Some(250));
}

#[test]
fn target_label_uses_compound_role_and_tenant() {
  let parsed = parse_match(&[
    "--user",
    "alice@acme",
    "--host",
    "db.internal",
    "--port",
    "5433",
    "--database",
    "app",
    "shell",
  ]);
  let cfg = build_cfg(&parsed, CliFileCfg::default()).expect("resolve config");
  assert_eq!(cfg.effective_tenant().as_deref(), Some("acme"));
  let target = Target::from_cfg(&cfg);
  assert_eq!(target.display_tenant().as_deref(), Some("acme"));
  assert_eq!(target.label(), "alice@acme@db.internal:5433/app");
}

#[test]
fn splits_compound_login_names() {
  assert_eq!(
    split_user_tenant("bob@tenant"),
    (String::from("bob"), Some(String::from("tenant")))
  );
  assert_eq!(split_user_tenant("bob"), (String::from("bob"), None));
}

#[test]
fn global_flags_after_subcommand_are_seen() {
  let parsed = parse_match(&["shell", "--host", "late-host", "--format", "json"]);
  let cfg = build_cfg(&parsed, CliFileCfg::default()).expect("resolve config");
  assert_eq!(cfg.host, "late-host");
  assert_eq!(cfg.format, OutputFormat::Json);
}

#[test]
fn keyspace_prefix_selection_and_defaults() {
  let parsed = parse_match(&["--keyspace-prefix", "prod", "shell"]);
  let cfg = build_cfg(&parsed, CliFileCfg::default()).expect("cli prefix");
  assert_eq!(cfg.keyspace_prefix, "prod");
  assert!(cfg.keyspace_prefix_explicit);

  let file = CliFileCfg {
    keyspace_prefix: Some(String::from("tenant_a")),
    ..CliFileCfg::default()
  };
  let cfg = build_cfg(&parse_match(&["shell"]), file).expect("file prefix");
  assert_eq!(cfg.keyspace_prefix, "tenant_a");
  assert!(cfg.keyspace_prefix_explicit);

  let cfg = build_cfg(&parse_match(&["shell"]), CliFileCfg::default()).expect("default prefix");
  assert_eq!(cfg.keyspace_prefix, "anydb");
  assert!(!cfg.keyspace_prefix_explicit);
}

#[test]
fn removed_keyspace_alias_is_rejected() {
  let result = configure_cmd(Command::new("anydb")).try_get_matches_from([
    "anydb",
    "--keyspace",
    "prod",
    "shell",
  ]);
  assert!(result.is_err());

  let path = temp_path("keyspace_alias");
  fs::write(&path, "keyspace: prod\n").expect("write config");
  let result = load_file_cfg(Some(&path));
  fs::remove_file(&path).expect("remove config");
  assert!(result.is_err(), "unknown .nt keys must be rejected");
}

#[test]
fn unknown_file_key_is_rejected() {
  for text in [
    "host_typo: db.local\n",
    "no_tls: true\nextra_option: 1\n",
    "keyspace: prod\n",
    "format: json\nsslmode: prefer\nunknown: value\n",
  ] {
    let path = temp_path("unknown_key");
    fs::write(&path, text).expect("write config");
    let result = load_file_cfg(Some(&path));
    fs::remove_file(&path).expect("remove config");
    assert!(result.is_err(), "`{text}` must be rejected");
  }
}

#[test]
fn invalid_sslmode_is_rejected() {
  let result = configure_cmd(Command::new("anydb")).try_get_matches_from([
    "anydb",
    "--sslmode",
    "bogus",
    "shell",
  ]);
  assert!(result.is_err());
}

#[test]
fn splits_compound_login_names_with_edge_cases() {
  assert_eq!(
    split_user_tenant("alice@acme"),
    (String::from("alice"), Some(String::from("acme")))
  );
  assert_eq!(split_user_tenant("alice"), (String::from("alice"), None));
  assert_eq!(split_user_tenant("@acme"), (String::from("@acme"), None));
}

#[test]
fn parses_duration_suffixes() {
  assert_eq!(parse_duration_ms("5000").unwrap(), 5_000);
  assert_eq!(parse_duration_ms("500ms").unwrap(), 500);
  assert_eq!(parse_duration_ms("1.5s").unwrap(), 1_500);
  assert_eq!(parse_duration_ms("2m").unwrap(), 120_000);
  assert!(parse_duration_ms("2w").is_err());
}

#[test]
fn rejects_duration_overflow() {
  assert!(parse_duration_ms("99999999999999999999ms").is_err());
  assert!(parse_duration_ms("1e308").is_err());
  assert!(parse_duration_ms(&format!("{}d", u64::MAX)).is_err());
}

#[test]
fn tls_modes_classify_requirements() {
  assert!(SslMode::Require.requires_tls());
  assert!(SslMode::VerifyFull.verifies_certificate());
  assert!(!SslMode::Prefer.requires_tls());
}

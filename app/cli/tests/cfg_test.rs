//! Global configuration precedence and target formatting tests.

use std::{env, fs, path::PathBuf, process};

use anydb_cli::{
  cfg::{CliFileCfg, OutputFormat, SslMode, Target, parse_duration_ms, split_user_org},
  cli::{build_cfg, configure_cmd, load_file_cfg},
};
use clap_args::clap::{ArgMatches, Command, error::ErrorKind as ClapErrorKind};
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

#[test]
fn usage_user_filter_parses() {
  let parsed = parse_match(&["usage", "user", "--user-id", "7"]);
  let Some(("usage", usage)) = parsed.subcommand() else {
    panic!("missing usage subcommand");
  };
  let Some(("user", user)) = usage.subcommand() else {
    panic!("missing usage user subcommand");
  };
  assert_eq!(
    user.get_one::<String>("user-id").map(String::as_str),
    Some("7")
  );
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
     sslmode: require\nformat: json\ndefault_org_timeout: 7s\n",
  )
  .expect("write config");
  let file = load_file_cfg(Some(&path)).expect("load config");
  fs::remove_file(&path).expect("remove config");
  assert_eq!(file.host.as_deref(), Some("file-host"));
  assert_eq!(file.port, Some(6000));
  assert_eq!(file.sslmode, Some(SslMode::Require));
  assert_eq!(file.format, Some(OutputFormat::Json));
  assert_eq!(file.default_org_timeout.as_deref(), Some("7s"));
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
    default_org_timeout: Some(String::from("250ms")),
    ..CliFileCfg::default()
  };
  let cfg = build_cfg(&parsed, file).expect("resolve config");
  assert_eq!(cfg.sslmode, SslMode::Allow);
  assert_eq!(cfg.format, OutputFormat::Json);
  assert_eq!(cfg.default_org_timeout, Some(250));
}

#[test]
fn target_label_uses_compound_role_and_org() {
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
  assert_eq!(cfg.effective_org().as_deref(), Some("acme"));
  let target = Target::from_cfg(&cfg);
  assert_eq!(target.display_org().as_deref(), Some("acme"));
  assert_eq!(target.label(), "alice@acme@db.internal:5433/app");
}

#[test]
fn splits_compound_login_names() {
  assert_eq!(
    split_user_org("bob@org"),
    (String::from("bob"), Some(String::from("org")))
  );
  assert_eq!(split_user_org("bob"), (String::from("bob"), None));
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
    keyspace_prefix: Some(String::from("org_a")),
    ..CliFileCfg::default()
  };
  let cfg = build_cfg(&parse_match(&["shell"]), file).expect("file prefix");
  assert_eq!(cfg.keyspace_prefix, "org_a");
  assert!(cfg.keyspace_prefix_explicit);

  let cfg = build_cfg(&parse_match(&["shell"]), CliFileCfg::default()).expect("default prefix");
  assert_eq!(cfg.keyspace_prefix, "anydb");
  assert!(!cfg.keyspace_prefix_explicit);
}

#[test]
fn removed_pd_and_keyspace_options_are_rejected() {
  for (arg_li, expected_kind) in [
    (
      vec!["anydb", "--keyspace", "prod", "shell"],
      ClapErrorKind::UnknownArgument,
    ),
    (
      vec!["anydb", "--pd", "127.0.0.1:2379", "shell"],
      ClapErrorKind::UnknownArgument,
    ),
    (
      vec!["anydb", "keyspace", "list"],
      ClapErrorKind::InvalidSubcommand,
    ),
  ] {
    let err = configure_cmd(Command::new("anydb"))
      .try_get_matches_from(arg_li)
      .expect_err("removed flag or subcommand must be rejected");
    assert_eq!(err.kind(), expected_kind, "unexpected clap error: {err}");
  }

  for (text, key) in [
    ("keyspace: prod\n", "keyspace"),
    ("pd: 127.0.0.1:2379\n", "pd"),
  ] {
    let path = temp_path("removed_cfg");
    fs::write(&path, text).expect("write config");
    let err = load_file_cfg(Some(&path)).expect_err("removed .nt key must be rejected");
    fs::remove_file(&path).expect("remove config");
    let msg = err.to_string();
    assert!(
      msg.contains("unknown field") && msg.contains(key),
      "unexpected config error for `{text}`: {msg}"
    );
  }
}

#[test]
fn unknown_file_key_is_rejected() {
  for (text, key) in [
    ("host_typo: db.local\n", "host_typo"),
    ("no_tls: true\nextra_option: 1\n", "extra_option"),
    ("keyspace: prod\n", "keyspace"),
    ("format: json\nsslmode: prefer\nunknown: value\n", "unknown"),
  ] {
    let path = temp_path("unknown_key");
    fs::write(&path, text).expect("write config");
    let err = load_file_cfg(Some(&path)).expect_err("unknown .nt key must be rejected");
    fs::remove_file(&path).expect("remove config");
    let msg = err.to_string();
    assert!(
      msg.contains("unknown field") && msg.contains(key),
      "unexpected config error for `{text}`: {msg}"
    );
  }
}

#[test]
fn invalid_sslmode_is_rejected() {
  let err = configure_cmd(Command::new("anydb"))
    .try_get_matches_from(["anydb", "--sslmode", "bogus", "shell"])
    .expect_err("invalid sslmode must fail");
  assert_eq!(err.kind(), ClapErrorKind::InvalidValue, "{err}");
  assert!(err.to_string().contains("bogus"), "{err}");
}

#[test]
fn splits_compound_login_names_with_edge_cases() {
  assert_eq!(
    split_user_org("alice@acme"),
    (String::from("alice"), Some(String::from("acme")))
  );
  assert_eq!(split_user_org("alice"), (String::from("alice"), None));
  assert_eq!(split_user_org("@acme"), (String::from("@acme"), None));
}

#[test]
fn parses_duration_suffixes() {
  assert_eq!(parse_duration_ms("5000").unwrap(), 5_000);
  assert_eq!(parse_duration_ms("500ms").unwrap(), 500);
  assert_eq!(parse_duration_ms("1.5s").unwrap(), 1_500);
  assert_eq!(parse_duration_ms("2m").unwrap(), 120_000);
  assert_eq!(parse_duration_ms("2min").unwrap(), 120_000);
  assert_eq!(parse_duration_ms("1H").unwrap(), 3_600_000);
  let err = parse_duration_ms("2w").expect_err("unsupported suffix `w` must fail");
  assert!(
    err.to_string().contains("unknown duration suffix"),
    "unexpected duration error: {err}"
  );
}

#[test]
fn rejects_duration_overflow() {
  let huge_err = parse_duration_ms("99999999999999999999ms").expect_err("u64 overflow must fail");
  assert!(
    huge_err.to_string().contains("invalid duration"),
    "unexpected overflow error: {huge_err}"
  );
  let sci_err = parse_duration_ms("1e308").expect_err("scientific notation must fail");
  assert!(
    sci_err.to_string().contains("unknown duration suffix"),
    "unexpected scientific notation error: {sci_err}"
  );
  let day_err = parse_duration_ms(&format!("{}d", u64::MAX)).expect_err("day overflow must fail");
  assert!(
    day_err
      .to_string()
      .contains("duration overflows milliseconds"),
    "unexpected day overflow error: {day_err}"
  );
}

#[test]
fn tls_modes_classify_requirements() {
  assert!(SslMode::Require.requires_tls());
  assert!(SslMode::VerifyFull.verifies_certificate());
  assert!(!SslMode::Prefer.requires_tls());
}

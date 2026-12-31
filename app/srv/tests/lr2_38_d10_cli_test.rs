//! CLI validation tests for `--repair-raw-offline` (`LR2_38` D10).

use std::error::Error as StdError;

use anydb_srv::config::{configure_cmd, parse_repair_raw_offline};
use clap_args::clap::Command;

type TestResult = Result<(), Box<dyn StdError>>;

fn cmd() -> Command {
  configure_cmd(Command::new("anydbd"))
}

#[test]
fn repair_raw_offline_absent_returns_false() -> TestResult {
  let matches = cmd().try_get_matches_from(["anydbd"])?;
  assert!(!parse_repair_raw_offline(&matches)?);
  Ok(())
}

#[test]
fn repair_raw_offline_requires_confirm_flag() {
  assert!(
    cmd()
      .try_get_matches_from(["anydbd", "--repair-raw-offline", "--roles", "obj"])
      .is_err()
  );
  assert!(
    cmd()
      .try_get_matches_from(["anydbd", "--confirm-offline-repair", "--roles", "obj"])
      .is_err()
  );
}

#[test]
fn repair_raw_offline_requires_roles_obj() -> TestResult {
  assert!(
    cmd()
      .try_get_matches_from(["anydbd", "--repair-raw-offline", "--confirm-offline-repair",])
      .is_err()
  );
  for bad_roles in ["sql", "obj,sql", ""] {
    let matches = cmd().try_get_matches_from([
      "anydbd",
      "--repair-raw-offline",
      "--confirm-offline-repair",
      "--roles",
      bad_roles,
    ])?;
    assert!(
      parse_repair_raw_offline(&matches).is_err(),
      "expected rejection for --roles {bad_roles:?}"
    );
  }
  Ok(())
}

#[test]
fn repair_raw_offline_rejects_conflicting_offline_and_init_flags() {
  let cases: &[&[&str]] = &[
    &[
      "anydbd",
      "--repair-raw-offline",
      "--confirm-offline-repair",
      "--roles",
      "obj",
      "--replace-meta-replica",
      "--old-uuid",
      "00112233445566778899aabbccddeeff",
      "--new-drive",
      "/tmp/new",
      "--confirm-replace-replica",
    ],
    &[
      "anydbd",
      "--repair-raw-offline",
      "--confirm-offline-repair",
      "--roles",
      "obj",
      "--replace-meta-replica",
    ],
    &[
      "anydbd",
      "--repair-raw-offline",
      "--confirm-offline-repair",
      "--roles",
      "obj",
      "--init-raw-cluster",
      "00112233445566778899aabbccddeeff",
      "--init-raw-device",
      "259:0:1048576",
    ],
    &[
      "anydbd",
      "--repair-raw-offline",
      "--confirm-offline-repair",
      "--roles",
      "obj",
      "--init-raw-device",
      "259:0:1048576",
    ],
  ];
  for args in cases {
    assert!(
      cmd().try_get_matches_from(*args).is_err(),
      "expected conflict for {args:?}"
    );
  }
}

#[test]
fn repair_raw_offline_valid_flags_parse_cleanly() -> TestResult {
  let matches = cmd().try_get_matches_from([
    "anydbd",
    "--repair-raw-offline",
    "--confirm-offline-repair",
    "--roles",
    "obj",
  ])?;
  assert!(parse_repair_raw_offline(&matches)?);
  Ok(())
}

use std::mem::size_of;

use anydb_spi_cron::{CronAction, CronErr, parse_action};
use cron_tick::CronExpr;

#[test]
fn cron_err_size_and_action_parsing() {
  assert!(size_of::<CronErr>() <= 24);
  assert!(CronErr::KeyLocked.is_retryable());
  assert!(!CronErr::EpochFenced.is_retryable());
  assert!(!CronErr::ClaimFenced.is_retryable());
  assert!(!CronErr::Store(Box::from("key locked")).is_retryable());

  let worker = parse_action("ops", "worker:///ops/cert/scan").unwrap();
  match worker {
    CronAction::WorkerFn { target, .. } => {
      assert_eq!(&*target, "ops/cert/scan");
    }
    CronAction::DbCmd { .. } => panic!("expected WorkerFn"),
  }

  for bad in [
    "worker:///",
    "worker:///../escape",
    "worker:///ops//scan",
    "worker:///ops/\x01scan",
    "worker:///ops/\x7fscan",
  ] {
    assert!(
      matches!(
        parse_action("ops", bad),
        Err(CronErr::InvalidExpr(ref msg)) if &**msg == "invalid worker target"
      ),
      "expected InvalidExpr for {bad:?}"
    );
  }

  let sql = parse_action("ops", "SELECT 1").unwrap();
  match sql {
    CronAction::DbCmd { db_name, cmd } => {
      assert_eq!(&*db_name, "ops");
      assert_eq!(&*cmd, "SELECT 1");
    }
    CronAction::WorkerFn { .. } => panic!("expected DbCmd"),
  }
}

#[test]
fn five_and_six_field_cron_tz_leap_year_and_sunday() {
  // 2024-02-28 23:59:30 UTC (1709164770).
  let expr = CronExpr::parse("0 0 29 2 *").unwrap();
  let next = expr.next_fire_sec(1_709_164_770, 0).unwrap();
  // 2024-02-29 00:00:00 UTC.
  assert_eq!(next, 1_709_164_800);

  // After 2024-02-29 00:00:00 UTC, next Feb 29 is 2028-02-29 00:00:00 UTC.
  let next_leap = expr.next_fire_sec(1_709_164_800, 0).unwrap();
  // 2028-02-29 00:00:00 UTC = 2024-02-29 + (365*3 + 366) days.
  assert_eq!(next_leap, 1_709_164_800 + (365 * 3 + 366) * 86_400);

  // 6-field expression with UTC+8 offset crossing midnight.
  let sec_expr = CronExpr::parse("30 15 0 * * *").unwrap();
  // 2026-01-01 00:00:00 UTC is 2026-01-01 08:00:00 UTC+8.
  let utc_midnight = 1_767_225_600_i64;
  let fire = sec_expr.next_fire_sec(utc_midnight, 8 * 3600).unwrap();
  // Next 00:15:30 UTC+8 is 2026-01-01 16:15:30 UTC.
  assert_eq!(fire, utc_midnight + 16 * 3600 + 15 * 60 + 30);

  // Both 0 and 7 denote Sunday.
  let sun0 = CronExpr::parse("0 12 * * 0").unwrap();
  let sun7 = CronExpr::parse("0 12 * * 7").unwrap();
  assert_eq!(
    sun0.next_fire_sec(utc_midnight, 0).unwrap(),
    sun7.next_fire_sec(utc_midnight, 0).unwrap()
  );

  // Invalid expressions and timezone offset rejected.
  assert!(CronExpr::parse("0 * *").is_err());
  assert!(CronExpr::parse("*/0 * * * *").is_err());
  assert!(sun0.next_fire_sec(0, 20 * 3600).is_err());
}

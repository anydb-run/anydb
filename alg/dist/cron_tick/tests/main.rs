use core::mem::size_of;

use aok::{OK, Void};
use cron_tick::{CronExpr, Error};
use log::info;

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

#[test]
fn error_size_and_display() {
  const {
    assert!(size_of::<Error>() <= 96);
  }
  let expr_err = CronExpr::parse("bad").unwrap_err();
  assert!(expr_err.to_string().contains("invalid cron expression"));
  let tz_err = CronExpr::parse("* * * * *")
    .unwrap()
    .next_fire_sec(0, 60_000)
    .unwrap_err();
  assert_eq!(tz_err, Error::InvalidTz);
  assert_eq!(tz_err.to_string(), "invalid timezone offset");
}

#[test]
fn five_and_six_field_syntax() -> Void {
  // 2026-01-01 00:00:00 UTC (Thursday).
  let base = 1_767_225_600_i64;

  // 5-field expression fires at second 0.
  let five = CronExpr::parse("  15   8  *  *  * ").unwrap();
  assert_eq!(five.next_fire_sec(base, 0)?, base + 8 * 3600 + 15 * 60);

  // 6-field expression fires at specified second.
  let six = CronExpr::parse("45 15 8 * * *").unwrap();
  assert_eq!(six.next_fire_sec(base, 0)?, base + 8 * 3600 + 15 * 60 + 45);

  // Strict > after_unix_sec: exact match advances to next fire.
  let exact = base + 8 * 3600 + 15 * 60 + 45;
  assert_eq!(six.next_fire_sec(exact, 0)?, exact + 86_400);
  info!("five_and_six_field_syntax ok");
  OK
}

#[test]
fn macro_schedules() -> Void {
  let base = 1_767_225_600_i64 + 123;
  let pair_li = [
    ("@yearly", "0 0 1 1 *"),
    ("@annually", "0 0 1 1 *"),
    ("@monthly", "0 0 1 * *"),
    ("@weekly", "0 0 * * 0"),
    ("@daily", "0 0 * * *"),
    ("@midnight", "0 0 * * *"),
    ("@hourly", "0 * * * *"),
    ("@DAILY", "0 0 * * *"),
    ("@HOURLY", "0 * * * *"),
  ];
  for (macro_str, raw_str) in pair_li {
    let m = CronExpr::parse(macro_str)?;
    let r = CronExpr::parse(raw_str)?;
    assert_eq!(m, r, "macro mismatch for {macro_str}");
    assert_eq!(m.next_fire_sec(base, 0)?, r.next_fire_sec(base, 0)?);
  }
  OK
}

#[test]
fn ranges_steps_lists_and_sunday() -> Void {
  let base = 1_767_225_600_i64; // 2026-01-01 00:00:00 UTC (Thu)
  let expr = CronExpr::parse("10,40 5-25/10 1-3 * * *")?;
  assert_eq!(expr.next_fire_sec(base, 0)?, base + 3600 + 5 * 60 + 10);
  assert_eq!(
    expr.next_fire_sec(base + 3600 + 5 * 60 + 10, 0)?,
    base + 3600 + 5 * 60 + 40
  );
  assert_eq!(
    expr.next_fire_sec(base + 3600 + 5 * 60 + 40, 0)?,
    base + 3600 + 15 * 60 + 10
  );

  // Open-ended step from start value (`5/20` in seconds -> 5, 25, 45).
  let sec_step = CronExpr::parse("5/20 0 0 * * *")?;
  assert_eq!(sec_step.next_fire_sec(base, 0)?, base + 5);
  assert_eq!(sec_step.next_fire_sec(base + 5, 0)?, base + 25);
  assert_eq!(sec_step.next_fire_sec(base + 25, 0)?, base + 45);
  assert_eq!(sec_step.next_fire_sec(base + 45, 0)?, base + 86_400 + 5);

  // Both 0 and 7 denote Sunday.
  let sun0 = CronExpr::parse("0 12 * * 0")?;
  let sun7 = CronExpr::parse("0 12 * * 7")?;
  assert_eq!(sun0.next_fire_sec(base, 0)?, sun7.next_fire_sec(base, 0)?);
  // 2026-01-01 is Thu -> Sunday is 2026-01-04 (3 days later) at 12:00:00.
  assert_eq!(sun0.next_fire_sec(base, 0)?, base + 3 * 86_400 + 12 * 3600);

  // Open-ended weekday steps stay within Monday..Saturday and never fold 7 into Sunday.
  let step = CronExpr::parse("0 12 * * 1/2")?;
  // 2026-01-01 Thu -> hits Fri Jan 2 (+1 day), then Mon Jan 5 (+4 days).
  let first = step.next_fire_sec(base, 0)?;
  assert_eq!(first, base + 86_400 + 12 * 3600);
  assert_eq!(step.next_fire_sec(first, 0)?, base + 4 * 86_400 + 12 * 3600);
  let mut next = first;
  for _ in 0..10 {
    next = step.next_fire_sec(next, 0)?;
    // Base day 2026-01-01 is Thursday, so Sunday is +3 days modulo a week.
    let day = (next - base).div_euclid(86_400);
    assert_ne!(day.rem_euclid(7), 3, "weekday step 1/2 must not hit Sunday");
  }
  OK
}

#[test]
fn dom_and_dow_vixie_semantics() -> Void {
  // 2026-01-01 00:00:00 UTC is Thursday.
  // First Monday is 2026-01-05 (+4 days); 15th is 2026-01-15 (+14 days).
  let base = 1_767_225_600_i64;
  let both = CronExpr::parse("0 9 15 * 1")?;

  // Both DOM and DOW restricted -> OR semantics: hits Monday Jan 5 first.
  let hit1 = both.next_fire_sec(base, 0)?;
  assert_eq!(hit1, base + 4 * 86_400 + 9 * 3600);

  // Next Monday is Jan 12 (+11 days), then DOM 15 (+14 days).
  let hit2 = both.next_fire_sec(hit1, 0)?;
  assert_eq!(hit2, base + 11 * 86_400 + 9 * 3600);
  let hit3 = both.next_fire_sec(hit2, 0)?;
  assert_eq!(hit3, base + 14 * 86_400 + 9 * 3600);

  // When DOW is `*`, only DOM applies.
  let dom_only = CronExpr::parse("0 9 15 * *")?;
  assert_eq!(
    dom_only.next_fire_sec(base, 0)?,
    base + 14 * 86_400 + 9 * 3600
  );

  // When DOM is `*`, only DOW applies.
  let dow_only = CronExpr::parse("0 9 * * 1")?;
  assert_eq!(
    dow_only.next_fire_sec(base, 0)?,
    base + 4 * 86_400 + 9 * 3600
  );
  OK
}

#[test]
fn stepped_day_fields_preserve_leading_star_semantics() -> Void {
  // Offsets from 2026-01-01 00:00:00 UTC, excluding the base itself.
  const BASE: i64 = 1_767_225_600;
  for (raw, first_day, second_day) in [
    ("0 0 */2 * 1", 4, 18),  // Jan 5 and Jan 19
    ("0 0 5 * */2", 35, 63), // Feb 5 and Mar 5
    ("0 0 1-31/2 * 1", 2, 4),
    ("0 0 5 * 0-6", 1, 2),
    ("0 0 */2 * 0-6", 2, 4),
    ("0 0 5 * 1,*/2", 2, 3),
    ("0 0 5 * */2,1", 4, 35),
  ] {
    let expr = CronExpr::parse(raw)?;
    assert_eq!(expr, CronExpr::parse(&format!("0 {raw}"))?);
    let first = expr.next_fire_sec(BASE, 0)?;
    assert_eq!(first, BASE + first_day * 86_400, "{raw}");
    assert_eq!(
      expr.next_fire_sec(first, 0)?,
      BASE + second_day * 86_400,
      "{raw}"
    );
  }
  OK
}

#[test]
fn leap_year_and_month_rollover() -> Void {
  // 2024-02-28 23:59:30 UTC (1709164770).
  let expr = CronExpr::parse("0 0 29 2 *")?;
  let first = expr.next_fire_sec(1_709_164_770, 0)?;
  assert_eq!(first, 1_709_164_800);

  // Next Feb 29 is 2028-02-29 00:00:00 UTC.
  let second = expr.next_fire_sec(first, 0)?;
  assert_eq!(second, 1_709_164_800 + (365 * 3 + 366) * 86_400);

  // 2100 is NOT a leap year; from 2096-02-29 00:00:00 UTC it jumps 8 years to 2104-02-29.
  // 2096-02-29 00:00:00 UTC = 3_981_312_000.
  let y2096 = 3_981_312_000_i64;
  let y2104 = expr.next_fire_sec(y2096, 0)?;
  assert_eq!(y2104, y2096 + (365 * 7 + 366) * 86_400);

  // Day 31 skips February, April, etc.
  // 2026-01-31 00:00:00 UTC = 1_769_817_600. Next 31st is 2026-03-31 (+59 days).
  let d31 = CronExpr::parse("0 0 31 * *")?;
  assert_eq!(
    d31.next_fire_sec(1_769_817_600, 0)?,
    1_769_817_600 + 59 * 86_400
  );
  OK
}

#[test]
fn timezone_offsets_and_pre_epoch() -> Void {
  // 2026-01-01 00:00:00 UTC.
  let utc_midnight = 1_767_225_600_i64;
  let expr = CronExpr::parse("30 15 0 * * *")?;

  // UTC+8: 2026-01-01 00:00:00 UTC is 08:00:00 local -> next 00:15:30 local is +16h15m30s.
  assert_eq!(
    expr.next_fire_sec(utc_midnight, 8 * 3600)?,
    utc_midnight + 16 * 3600 + 15 * 60 + 30
  );

  // UTC-5: 2026-01-01 00:00:00 UTC is 2025-12-31 19:00:00 local -> next 00:15:30 local is +5h15m30s.
  assert_eq!(
    expr.next_fire_sec(utc_midnight, -5 * 3600)?,
    utc_midnight + 5 * 3600 + 15 * 60 + 30
  );

  // Extreme valid timezone bounds (-12h and +14h).
  let min_tz = -12 * 3600;
  let max_tz = 14 * 3600;
  assert!(expr.next_fire_sec(utc_midnight, min_tz).is_ok());
  assert!(expr.next_fire_sec(utc_midnight, max_tz).is_ok());

  // Pre-epoch negative timestamp: 1969-12-31 23:59:30 UTC (-30) -> 1970-01-01 00:00:00 UTC (0).
  let midnight = CronExpr::parse("0 0 * * *")?;
  assert_eq!(midnight.next_fire_sec(-30, 0)?, 0);
  OK
}

#[test]
fn invalid_expressions_and_errors() {
  let bad_expr_li = [
    "",
    "   ",
    "0 * *",
    "0 0 0 0 0 0 0",
    "60 * * * *",
    "* 24 * * *",
    "* * 0 * *",
    "* * 32 * *",
    "* * * 0 *",
    "* * * 13 *",
    "* * * * 8",
    "60 * * * * *",
    "*/0 * * * *",
    "10-5 * * * *",
    "abc * * * *",
    "1,,2 * * * *",
    "1-5/2/3 * * * *",
  ];
  for raw in bad_expr_li {
    assert!(
      matches!(CronExpr::parse(raw), Err(Error::InvalidExpr(_))),
      "expected InvalidExpr for `{raw}`"
    );
  }

  // Impossible date (Feb 31) exhausts search horizon.
  let feb31 = CronExpr::parse("0 0 31 2 *").unwrap();
  assert!(matches!(
    feb31.next_fire_sec(1_767_225_600, 0),
    Err(Error::InvalidExpr(_))
  ));

  // Invalid timezone offsets.
  let valid = CronExpr::parse("* * * * *").unwrap();
  for tz in [-43_201, 50_401, i32::MIN, i32::MAX] {
    assert_eq!(valid.next_fire_sec(0, tz).unwrap_err(), Error::InvalidTz);
  }

  // Timestamp overflow.
  assert!(matches!(
    valid.next_fire_sec(i64::MAX, 0),
    Err(Error::InvalidExpr(_))
  ));
  assert!(matches!(
    valid.next_fire_sec(i64::MAX - 10, 3600),
    Err(Error::InvalidExpr(_))
  ));
}

#[test]
fn second_interval_schedules() -> Void {
  // 1 second advances to the next whole second.
  let one = CronExpr::parse("1 second")?;
  assert_eq!(one.next_fire_sec(100, 0)?, 101);
  assert_eq!(one.next_fire_sec(-1, 0)?, 0);

  // 15 seconds aligns to Unix epoch multiples; the unit is case-insensitive.
  let fifteen = CronExpr::parse("15 seconds")?;
  assert_eq!(CronExpr::parse("15 SECONDS")?, fifteen);
  assert_eq!(CronExpr::parse("15 second")?, fifteen);
  assert_eq!(fifteen.next_fire_sec(0, 0)?, 15);
  assert_eq!(fifteen.next_fire_sec(15, 0)?, 30);
  assert_eq!(fifteen.next_fire_sec(29, 0)?, 30);
  // The timezone offset is validated but does not shift fixed intervals.
  assert_eq!(fifteen.next_fire_sec(0, 8 * 3600)?, 15);
  assert!(matches!(
    fifteen.next_fire_sec(0, 20 * 3600),
    Err(Error::InvalidTz)
  ));

  // 59 seconds is the largest accepted interval.
  let fifty_nine = CronExpr::parse("59 seconds")?;
  assert_eq!(fifty_nine.next_fire_sec(0, 0)?, 59);
  assert_eq!(fifty_nine.next_fire_sec(59, 0)?, 118);
  assert!(matches!(
    fifty_nine.next_fire_sec(i64::MAX, 0),
    Err(Error::InvalidExpr(_))
  ));
  OK
}

#[test]
fn rejected_interval_reboot_and_at_forms() {
  for raw in [
    "0 second",
    "0 seconds",
    "60 second",
    "60 seconds",
    "120 seconds",
    "-1 seconds",
    "15 seconds extra",
    "15 secs",
    "seconds",
    "@reboot",
    "@REBOOT",
    "at",
    "at abc",
    "at 10 20",
    "at 99999999999999999999999",
  ] {
    assert!(
      matches!(CronExpr::parse(raw), Err(Error::InvalidExpr(_))),
      "expected InvalidExpr for `{raw}`"
    );
  }
}

#[test]
fn last_day_of_month_symbol() -> Void {
  // 2026-01-01 00:00:00 UTC (non-leap year).
  let base = 1_767_225_600_i64;
  let last = CronExpr::parse("0 0 $ * *")?;
  let jan31 = last.next_fire_sec(base, 0)?;
  assert_eq!(jan31, base + 30 * 86_400);
  // Non-leap February closes on the 28th.
  let feb28 = last.next_fire_sec(jan31, 0)?;
  assert_eq!(feb28, jan31 + 28 * 86_400);
  // March has 31 days, April has 30.
  let mar31 = last.next_fire_sec(feb28, 0)?;
  assert_eq!(mar31, feb28 + 31 * 86_400);
  let apr30 = last.next_fire_sec(mar31, 0)?;
  assert_eq!(apr30, mar31 + 30 * 86_400);

  // Leap-year February closes on the 29th: 2024-02-01 -> 2024-02-29 -> 2024-03-31.
  let feb1_2024 = 1_706_745_600_i64;
  assert_eq!(last.next_fire_sec(feb1_2024, 0)?, 1_709_164_800);
  assert_eq!(
    last.next_fire_sec(1_709_164_800, 0)?,
    1_709_164_800 + 31 * 86_400
  );

  // `$` restricts to a single month.
  let feb_last = CronExpr::parse("0 0 $ 2 *")?;
  assert_eq!(feb_last.next_fire_sec(base, 0)?, feb28);

  // `$` may be listed with explicit days.
  let first_or_last = CronExpr::parse("0 0 1,$ * *")?;
  assert_eq!(first_or_last.next_fire_sec(base - 1, 0)?, base);
  assert_eq!(first_or_last.next_fire_sec(base, 0)?, jan31);

  // `$` only applies to the day-of-month field and takes no ranges or steps.
  for raw in ["0 0 $/2 * *", "0 0 1-$ * *", "0 0 * * $"] {
    assert!(
      matches!(CronExpr::parse(raw), Err(Error::InvalidExpr(_))),
      "expected InvalidExpr for `{raw}`"
    );
  }
  OK
}

#[test]
fn one_shot_at_schedule() -> Void {
  let due = 1_800_000_000_i64;
  let expr = CronExpr::parse("at 1800000000")?;
  assert_eq!(CronExpr::parse("  AT   1800000000  ")?, expr);

  // Before the due timestamp the schedule fires exactly at that instant.
  assert_eq!(expr.next_fire_sec(0, 0)?, due);
  assert_eq!(expr.next_fire_sec(due - 1, 0)?, due);
  // Absolute Unix seconds are independent of the configured timezone offset.
  assert_eq!(expr.next_fire_sec(0, 8 * 3600)?, due);

  // At or after the due timestamp the schedule never fires again.
  assert!(matches!(
    expr.next_fire_sec(due, 0),
    Err(Error::InvalidExpr(_))
  ));
  assert!(matches!(
    expr.next_fire_sec(due + 1, 0),
    Err(Error::InvalidExpr(_))
  ));

  // Invalid timezone offsets are rejected before dispatch.
  assert!(matches!(
    expr.next_fire_sec(0, 20 * 3600),
    Err(Error::InvalidTz)
  ));

  // Pre-epoch target timestamps also work.
  let past = CronExpr::parse("at -5")?;
  assert_eq!(past.next_fire_sec(-6, 0)?, -5);
  assert!(matches!(
    past.next_fire_sec(-5, 0),
    Err(Error::InvalidExpr(_))
  ));
  OK
}

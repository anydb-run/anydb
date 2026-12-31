//! LA5_04 unit tests for UTC-midnight rounding of whole-day lifecycle expiry.

use anydb_s3_gateway::{
  LifecycleRule, day_expiry_ms, is_current_expired, is_multipart_expired, is_noncurrent_expired,
  wants_expired_dm_cleanup,
};

const MS_PER_DAY: u64 = 86_400_000;
const BASE_MIDNIGHT_MS: u64 = 1_767_225_600_000;

fn sample_rule(filter_verified: bool) -> LifecycleRule {
  LifecycleRule {
    id: "r1".to_owned(),
    prefix: String::new(),
    enabled: true,
    expiration_days: Some(1),
    expiration_date: None,
    expired_object_delete_marker: true,
    noncurrent_days: Some(1),
    abort_multipart_days: Some(1),
    filter_verified,
  }
}

#[test]
fn unverified_lifecycle_filter_never_matches() {
  let now_ms = 10 * MS_PER_DAY;
  let legacy = sample_rule(false);
  let legacy_rules = [&legacy];
  assert!(!is_current_expired(&legacy_rules, "any", 0, now_ms));
  assert!(!is_noncurrent_expired(&legacy_rules, "any", 0, now_ms));
  assert!(!is_multipart_expired(&legacy_rules, "any", 0, now_ms));
  assert!(!wants_expired_dm_cleanup(&legacy_rules, "any"));

  let verified = sample_rule(true);
  let verified_rules = [&verified];
  assert!(is_current_expired(&verified_rules, "any", 0, now_ms));
  assert!(is_noncurrent_expired(&verified_rules, "any", 0, now_ms));
  assert!(is_multipart_expired(&verified_rules, "any", 0, now_ms));
  assert!(wants_expired_dm_cleanup(&verified_rules, "any"));
}

#[test]
fn whole_day_expiry_rounds_up_to_utc_midnight() {
  let noon_ms = BASE_MIDNIGHT_MS + 12 * 3_600_000;
  let cases = [
    (BASE_MIDNIGHT_MS, 1, BASE_MIDNIGHT_MS + MS_PER_DAY),
    (BASE_MIDNIGHT_MS + 1, 1, BASE_MIDNIGHT_MS + 2 * MS_PER_DAY),
    (noon_ms, 1, BASE_MIDNIGHT_MS + 2 * MS_PER_DAY),
    (BASE_MIDNIGHT_MS, 3, BASE_MIDNIGHT_MS + 3 * MS_PER_DAY),
    (BASE_MIDNIGHT_MS + 1, 3, BASE_MIDNIGHT_MS + 4 * MS_PER_DAY),
    (noon_ms, 3, BASE_MIDNIGHT_MS + 4 * MS_PER_DAY),
  ];
  for (start_ms, days, expected_ms) in cases {
    assert_eq!(day_expiry_ms(start_ms, days), Some(expected_ms));
    let mut rule = sample_rule(true);
    rule.expiration_days = Some(days);
    rule.noncurrent_days = Some(days);
    rule.abort_multipart_days = Some(days);
    let rules = [&rule];
    let before_ms = expected_ms - 1;
    assert!(!is_current_expired(&rules, "key", start_ms, before_ms));
    assert!(!is_noncurrent_expired(&rules, "key", start_ms, before_ms));
    assert!(!is_multipart_expired(&rules, "key", start_ms, before_ms));
    assert!(is_current_expired(&rules, "key", start_ms, expected_ms));
    assert!(is_noncurrent_expired(&rules, "key", start_ms, expected_ms));
    assert!(is_multipart_expired(&rules, "key", start_ms, expected_ms));
  }
}

#[test]
fn explicit_expiration_date_is_not_rounded() {
  let exact_ms = BASE_MIDNIGHT_MS + 5 * MS_PER_DAY + 12_345;
  let mut rule = sample_rule(true);
  rule.expiration_days = None;
  rule.expiration_date = Some(exact_ms);
  let rules = [&rule];
  assert!(!is_current_expired(&rules, "key", 0, exact_ms - 1));
  assert!(is_current_expired(&rules, "key", 0, exact_ms));
}

#[test]
fn extreme_day_counts_never_wrap_to_early_expiry() {
  let max_aligned_ms = (u64::MAX / MS_PER_DAY) * MS_PER_DAY;
  assert_eq!(
    day_expiry_ms(0, u32::MAX),
    Some(u64::from(u32::MAX) * MS_PER_DAY)
  );
  assert_eq!(day_expiry_ms(max_aligned_ms, 1), None);
  assert_eq!(day_expiry_ms(max_aligned_ms, u32::MAX), None);
  assert_eq!(day_expiry_ms(u64::MAX, 1), None);

  let mut huge = sample_rule(true);
  huge.expiration_days = Some(u32::MAX);
  huge.noncurrent_days = Some(u32::MAX);
  huge.abort_multipart_days = Some(u32::MAX);
  let rules = [&huge];
  assert!(!is_current_expired(&rules, "key", max_aligned_ms, u64::MAX));
  assert!(!is_noncurrent_expired(
    &rules,
    "key",
    max_aligned_ms,
    u64::MAX
  ));
  assert!(!is_multipart_expired(
    &rules,
    "key",
    max_aligned_ms,
    u64::MAX
  ));
}

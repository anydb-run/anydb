//! Storage-tier policy constants and write admission.

use anydb_base::{StorageEpoch, StorageTier, TierPolicy, TierWritePolicy, Tso};

#[test]
fn hot_only_is_the_zero_cost_default() {
  let policy = TierPolicy::HOT_ONLY;
  assert_eq!(policy.tier, StorageTier::Hot);
  assert_eq!(policy.write_policy, TierWritePolicy::ReadWrite);
  assert_eq!(policy.cold_after_sec, 0);
  assert_eq!(policy.cold_watermark_ts, Tso::ZERO);
  // The default derives the same hot placement.
  assert_eq!(TierPolicy::default().tier, StorageTier::Hot);
}

#[test]
fn write_admission_rejects_cold_and_read_only() {
  let hot = TierPolicy::HOT_ONLY;
  assert!(hot.allows_write());

  let cold = TierPolicy {
    tier: StorageTier::Cold,
    ..hot
  };
  assert_ne!(cold.tier, StorageTier::Hot);
  assert!(!cold.allows_write());

  let read_only = TierPolicy {
    write_policy: TierWritePolicy::ReadOnly,
    ..hot
  };
  assert!(!read_only.allows_write());

  let append = TierPolicy {
    tier: StorageTier::Hybrid,
    write_policy: TierWritePolicy::AppendOnly,
    cold_after_sec: 3_600,
    cold_watermark_ts: Tso::new(42),
    cold_epoch: StorageEpoch::new(7),
  };
  assert_ne!(append.tier, StorageTier::Hot);
  assert!(append.allows_write());
}

#[test]
fn discriminant_round_trip() {
  for tier in [StorageTier::Hot, StorageTier::Hybrid, StorageTier::Cold] {
    assert_eq!(StorageTier::from_u8(tier.as_u8()), Some(tier));
  }
  for policy in [
    TierWritePolicy::ReadWrite,
    TierWritePolicy::AppendOnly,
    TierWritePolicy::ReadOnly,
  ] {
    assert_eq!(TierWritePolicy::from_u8(policy.as_u8()), Some(policy));
  }
  assert_eq!(StorageTier::from_u8(3), None);
  assert_eq!(TierWritePolicy::from_u8(3), None);
}

#[test]
fn default_policy_is_exactly_hot_only() {
  assert_eq!(TierPolicy::default(), TierPolicy::HOT_ONLY);
}

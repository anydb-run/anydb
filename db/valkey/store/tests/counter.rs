use anydb_base::{DatabaseId, TenantId};
use anydb_valkey_store::{
  ADAPTIVE_COUNTER_SHARD_CNT, ADAPTIVE_COUNTER_SPLIT_THRESHOLD, AdaptiveCounter, CounterDelta,
  CounterPlan, ONE_PC_MAX_MUTATION_CNT, ValkeyMeta, ValkeyType, counter_slot_key,
};

fn tenant() -> TenantId {
  TenantId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

#[test]
fn cold_counter_stays_inline_with_one_mutation() {
  let mut counter = AdaptiveCounter::cold(0);
  for expected in 1..=32 {
    let plan = counter.apply(b"field", 1).unwrap();
    assert_eq!(plan, CounterPlan::Inline { len: expected });
    assert_eq!(plan.mutation_cnt(), 1);
    assert!(plan.mutation_cnt() <= 3);
    assert!(!counter.sharded());
  }
  assert_eq!(counter.len(), 32);
  let plan = counter.apply(b"field", 1).unwrap();
  assert!(plan.mutation_cnt() <= ONE_PC_MAX_MUTATION_CNT);
}

#[test]
fn meta_round_trips_the_inline_length_and_sharded_mode() {
  let mut meta = ValkeyMeta::new(ValkeyType::Hash, 1);
  meta.exact_len = 9;
  let counter = AdaptiveCounter::from_meta(&meta);
  assert_eq!(counter.len(), 9);
  assert!(!counter.sharded());
  meta.len_mode = 1;
  meta.exact_len = -1;
  let counter = AdaptiveCounter::from_meta(&meta);
  assert!(counter.sharded());
}

#[test]
fn threshold_and_conflict_promote_to_sixty_four_shards() {
  let mut counter = AdaptiveCounter::cold(ADAPTIVE_COUNTER_SPLIT_THRESHOLD);
  let plan = counter.apply(b"field", 1).unwrap();
  let CounterPlan::Promote { base, slot, delta } = plan else {
    panic!("expected promotion");
  };
  assert_eq!(base, ADAPTIVE_COUNTER_SPLIT_THRESHOLD);
  assert_eq!(slot, AdaptiveCounter::shard_of(b"field"));
  assert_eq!(delta, 1);
  assert_eq!(plan.mutation_cnt(), 2);
  assert!(counter.sharded());

  let next = counter.apply(b"other", 3).unwrap();
  assert_eq!(
    next,
    CounterPlan::Shard {
      slot: AdaptiveCounter::shard_of(b"other"),
      delta: 3
    }
  );
  assert_eq!(next.mutation_cnt(), 1);

  let mut cold = AdaptiveCounter::cold(7);
  assert!(cold.promote_on_conflict());
  assert!(cold.sharded());
  assert!(!cold.promote_on_conflict());
  assert_eq!(ADAPTIVE_COUNTER_SHARD_CNT, 64);
}

#[test]
fn shard_selection_is_stable_and_bounded() {
  let slot = AdaptiveCounter::shard_of(b"member:1");
  assert!(slot < ADAPTIVE_COUNTER_SHARD_CNT);
  assert_eq!(slot, AdaptiveCounter::shard_of(b"member:1"));
  assert!(AdaptiveCounter::shard_of(b"member:2") < ADAPTIVE_COUNTER_SHARD_CNT);
}

#[test]
fn plan_writes_only_the_target_shard_row() {
  let slot = AdaptiveCounter::shard_of(b"field");
  let plan = CounterPlan::Shard { slot, delta: -7 };
  let mut shard_li = [0_i64; 64];
  shard_li[usize::from(slot)] = 10;
  let mut mutation_li = Vec::new();
  AdaptiveCounter::cold(0).push_mutation_li(
    (tenant(), db(), 11),
    plan,
    &shard_li,
    &mut mutation_li,
  );
  assert_eq!(mutation_li.len(), 1);
  assert_eq!(
    mutation_li[0].key,
    counter_slot_key(tenant(), db(), 11, slot)
  );
  // The stored shard value is accumulated, not overwritten by the delta.
  assert_eq!(mutation_li[0].value, CounterDelta::encode(3));

  let promote = CounterPlan::Promote {
    base: 5,
    slot: 3,
    delta: 2,
  };
  let mut mutation_li = Vec::new();
  AdaptiveCounter::cold(0).push_mutation_li(
    (tenant(), db(), 11),
    promote,
    &shard_li,
    &mut mutation_li,
  );
  assert_eq!(mutation_li.len(), 2);
  // The inline total seeds shard zero, and the promoting delta lands on its
  // own shard.
  assert_eq!(mutation_li[0].key, counter_slot_key(tenant(), db(), 11, 0));
  assert_eq!(mutation_li[0].value, CounterDelta::encode(5));
  assert_eq!(mutation_li[1].key, counter_slot_key(tenant(), db(), 11, 3));
  assert_eq!(mutation_li[1].value, CounterDelta::encode(2));
}

#[test]
fn promotion_into_shard_zero_merges_the_seed_and_delta() {
  let mut shard_li = [0_i64; 64];
  shard_li[0] = 10;
  let mut mutation_li = Vec::new();
  AdaptiveCounter::cold(0).push_mutation_li(
    (tenant(), db(), 11),
    CounterPlan::Promote {
      base: 5,
      slot: 0,
      delta: 2,
    },
    &shard_li,
    &mut mutation_li,
  );
  assert_eq!(mutation_li.len(), 1);
  assert_eq!(mutation_li[0].key, counter_slot_key(tenant(), db(), 11, 0));
  assert_eq!(mutation_li[0].value, CounterDelta::encode(7));
}

#[test]
fn shard_snapshot_sums_to_the_container_total() {
  let mut shard_li = [0_i64; 64];
  shard_li[3] = 7;
  shard_li[17] = 5;
  assert_eq!(AdaptiveCounter::total(&shard_li), 12);
  shard_li[0] = -2;
  assert_eq!(AdaptiveCounter::total(&shard_li), 10);
}

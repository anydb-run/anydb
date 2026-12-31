//! Borrowed-key recency, LRU tail eviction, dropped-table invalidation and
//! heap-aware byte accounting for the plan cache.

use core::mem::size_of;
use std::rc::Rc;

use anydb_base::{OrgId, TableId};
use anydb_plan::{PlanCache, PlanIr, PlanNode, plan_cache::plan_ir_heap_bytes};

use crate::support::cache_key as key;

const PLAN_NODE_BYTES: usize = size_of::<PlanNode>();
const _: () = assert!(size_of::<PlanNode>() > 0);

/// A plan whose node buffer holds `node_cap` slots of heap memory.
fn plan(node_cap: usize) -> Rc<PlanIr> {
  let mut plan = PlanIr::new();
  plan.node_li = Vec::with_capacity(node_cap);
  Rc::new(plan)
}

#[test]
fn borrowed_hit_refreshes_recency() {
  let mut cache = PlanCache::new(2).expect("PlanCache::new");
  let p_a = plan(0);
  let p_c = plan(0);
  cache.insert(key("a"), Rc::clone(&p_a));
  cache.insert(key("b"), plan(0));

  assert!(Rc::ptr_eq(
    &cache.get_ref(key("a").as_ref()).expect("borrowed hit a"),
    &p_a
  ));
  // `b` is now the least recently used entry and must be evicted first.
  cache.insert(key("c"), Rc::clone(&p_c));
  assert!(Rc::ptr_eq(
    &cache.get(&key("a")).expect("a borrowed hit must survive"),
    &p_a
  ));
  assert!(
    cache.get(&key("b")).is_none(),
    "the untouched entry is evicted"
  );
  assert!(Rc::ptr_eq(&cache.get(&key("c")).expect("c hit"), &p_c));
}

#[test]
fn budget_eviction_drops_the_lru_tail() {
  // All keys share one length, so every entry charges exactly the same bytes.
  let mut probe =
    PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes).expect("new_bytes");
  probe.insert(key("aaa"), plan(0));
  let entry_bytes = probe.size_bytes();

  // A budget of exactly one entry keeps the cache at one resident plan.
  let mut cache =
    PlanCache::<PlanIr>::new_bytes(entry_bytes, plan_ir_heap_bytes).expect("new_bytes");
  let p_c = plan(0);
  cache.insert(key("bbb"), plan(0));
  cache.insert(key("ccc"), Rc::clone(&p_c));

  assert!(Rc::ptr_eq(
    &cache.get(&key("ccc")).expect("the fresh plan survives"),
    &p_c
  ));
  assert!(cache.get(&key("bbb")).is_none(), "the LRU tail is evicted");
  assert_eq!(cache.len(), 1);
  assert!(cache.size_bytes() <= cache.max_bytes());
}

#[test]
fn smooth_budget_eviction_only_drops_the_water_level_overflow() {
  // Four equal-sized entries under a three-entry quota must keep the three
  // newest entries instead of halving the cache to two.
  let mut probe =
    PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes).expect("new_bytes");
  probe.insert(key("aaaa"), plan(0));
  let entry_bytes = probe.size_bytes();

  let mut cache =
    PlanCache::<PlanIr>::new_bytes(entry_bytes * 3, plan_ir_heap_bytes).expect("new_bytes");
  let survivor_li = [("bbbb", plan(0)), ("cccc", plan(0)), ("dddd", plan(0))];
  cache.insert(key("aaaa"), plan(0));
  for (name, p) in &survivor_li {
    cache.insert(key(name), Rc::clone(p));
  }

  assert_eq!(cache.len(), 3);
  assert!(
    cache.get(&key("aaaa")).is_none(),
    "only the oldest entry overflows the budget"
  );
  for (name, p) in &survivor_li {
    assert!(Rc::ptr_eq(
      &cache
        .get(&key(name))
        .unwrap_or_else(|| panic!("{name} must survive")),
      p
    ));
  }
  assert!(cache.size_bytes() <= cache.max_bytes());
}

#[test]
fn oversized_plan_is_rejected_without_evicting_residents() {
  let mut small_probe =
    PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes).expect("new_bytes");
  small_probe.insert(key("small"), plan(0));
  let small_bytes = small_probe.size_bytes();

  let mut big_probe =
    PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes).expect("new_bytes");
  big_probe.insert(key("big"), plan(1024));
  assert!(big_probe.size_bytes() > small_bytes);

  let mut cache =
    PlanCache::<PlanIr>::new_bytes(small_bytes, plan_ir_heap_bytes).expect("new_bytes");
  let resident = plan(0);
  cache.insert(key("small"), Rc::clone(&resident));
  cache.insert(key("big"), plan(1024));

  assert_eq!(cache.len(), 1);
  assert!(Rc::ptr_eq(
    &cache.get(&key("small")).expect("resident plan survives"),
    &resident
  ));
  assert!(cache.get(&key("big")).is_none());
  assert!(cache.size_bytes() <= cache.max_bytes());
}

#[test]
fn versionless_borrowed_probe_locates_a_versioned_plan() {
  let table = TableId::new(11);
  let mut stored = key("versioned");
  stored.table_ver_li = [(table, 3_u64)].into_iter().collect();
  let mut cache = PlanCache::new(4).expect("PlanCache::new");
  let versioned_plan = plan(0);
  cache.insert(stored.clone(), Rc::clone(&versioned_plan));

  let probe = key("versioned");
  assert!(probe.table_ver_li.is_empty());
  assert!(Rc::ptr_eq(
    &cache
      .get_ref(probe.as_ref())
      .expect("lookup identity excludes table versions"),
    &versioned_plan
  ));

  cache.retain_table_versions(probe.org_id, probe.db_id, &[(table, 4)]);
  assert!(cache.get_ref(probe.as_ref()).is_none());
  assert!(cache.is_empty());
}

#[test]
fn retain_table_versions_leaves_other_databases_resident() {
  let table = TableId::new(11);
  let mut first = key("first");
  first.table_ver_li = [(table, 3_u64)].into_iter().collect();
  let mut second = key("second");
  second.org_id = OrgId::new(9);
  second.table_ver_li = [(table, 3_u64)].into_iter().collect();
  let mut cache = PlanCache::new(4).expect("PlanCache::new");
  let second_plan = plan(0);
  cache.insert(first.clone(), plan(0));
  cache.insert(second.clone(), Rc::clone(&second_plan));

  cache.retain_table_versions(key("x").org_id, key("x").db_id, &[(table, 4)]);
  assert!(cache.get_ref(first.as_ref()).is_none());
  assert!(Rc::ptr_eq(
    &cache
      .get_ref(second.as_ref())
      .expect("a sibling database plan must survive"),
    &second_plan
  ));
}

#[test]
fn retain_versions_invalidates_a_dropped_table() {
  let table = TableId::new(11);
  let mut reader = key("reader");
  reader.table_ver_li = [(table, 3_u64)].into_iter().collect();
  let mut other = key("other");
  other.table_ver_li = [(TableId::new(12), 1_u64)].into_iter().collect();

  let mut cache = PlanCache::new(4).expect("PlanCache::new");
  let reader_plan = plan(0);
  let plain_plan = plan(0);
  cache.insert(reader.clone(), Rc::clone(&reader_plan));
  cache.insert(other.clone(), plan(0));
  cache.insert(key("plain"), Rc::clone(&plain_plan));

  // Unchanged versions keep every plan.
  cache.retain_table_versions(
    reader.org_id,
    reader.db_id,
    &[(table, 3), (TableId::new(12), 1)],
  );
  assert_eq!(cache.len(), 3);

  // A version bump drops only the plan that recorded the table.
  cache.retain_table_versions(
    reader.org_id,
    reader.db_id,
    &[(table, 3), (TableId::new(12), 2)],
  );
  assert!(Rc::ptr_eq(
    &cache.get(&reader).expect("reader survives"),
    &reader_plan
  ));
  assert!(cache.get(&other).is_none());
  assert_eq!(cache.len(), 2);

  // A table missing from the current vector counts as dropped.
  let mut reborn = key("reborn");
  reborn.table_ver_li = [(TableId::new(12), 2_u64)].into_iter().collect();
  cache.insert(reborn.clone(), plan(0));
  cache.retain_table_versions(reader.org_id, reader.db_id, &[(table, 3_u64)]);
  assert!(Rc::ptr_eq(
    &cache.get(&reader).expect("reader still survives"),
    &reader_plan
  ));
  assert!(
    cache.get(&reborn).is_none(),
    "a dropped table drops its plans"
  );
  // A plan compiled without table versions stays untouched.
  assert!(Rc::ptr_eq(
    &cache.get(&key("plain")).expect("plain stays untouched"),
    &plain_plan
  ));
}

#[test]
fn size_bytes_covers_the_plan_heap() {
  let empty = {
    let mut cache = PlanCache::<PlanIr>::new_bytes(usize::MAX, |_| 0usize).expect("new_bytes");
    cache.insert(key("p"), plan(0));
    cache.size_bytes()
  };

  // An empty plan owns no heap, so both measurers agree on it.
  let inline = {
    let mut cache = PlanCache::<PlanIr>::new_bytes(usize::MAX, |_| 0usize).expect("new_bytes");
    cache.insert(key("p"), plan(0));
    cache.size_bytes()
  };
  let measured = {
    let mut cache =
      PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes).expect("new_bytes");
    cache.insert(key("p"), plan(0));
    cache.size_bytes()
  };
  assert_eq!(empty, inline);
  assert_eq!(measured, inline);

  // A plan with a reserved node buffer charges the buffer to the budget.
  let node_cap = 8usize;
  let mut inline = PlanCache::<PlanIr>::new_bytes(usize::MAX, |_| 0usize).expect("new_bytes");
  inline.insert(key("p"), plan(node_cap));
  let mut measured =
    PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes).expect("new_bytes");
  let cap_plan = plan(node_cap);
  let expected_heap = cap_plan.node_li.capacity() * PLAN_NODE_BYTES;
  measured.insert(key("p"), cap_plan);
  assert_eq!(
    inline.size_bytes(),
    empty,
    "the inline measurer ignores the heap"
  );
  assert_eq!(
    measured.size_bytes(),
    empty + expected_heap,
    "the measured budget covers the Rc plan heap"
  );
}

#[test]
fn retain_table_versions_scale_1000_tables_and_overwrite_bytes_accurate() {
  let mut cache =
    PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes).expect("new_bytes");
  let sample_key = key("q0");
  let base_org = sample_key.org_id;
  let base_db = sample_key.db_id;

  // Verify repeated insert updates existing plan bytes cleanly without drift.
  let p4 = plan(4);
  let p12 = plan(12);
  let p2 = plan(2);
  let step_up = p12.node_li.capacity() - p4.node_li.capacity();
  let step_down = p4.node_li.capacity() - p2.node_li.capacity();
  cache.insert(sample_key.clone(), p4);
  let b1 = cache.size_bytes();
  cache.insert(sample_key.clone(), p12);
  let b2 = cache.size_bytes();
  assert_eq!(cache.len(), 1);
  assert_eq!(b2, b1 + step_up * PLAN_NODE_BYTES);
  cache.insert(sample_key.clone(), p2);
  assert_eq!(cache.size_bytes(), b1 - step_down * PLAN_NODE_BYTES);

  // Scale check: C = 10_000 plans across M = 1_000 tables with T = 3 tables each.
  cache.clear();
  assert_eq!(cache.size_bytes(), 0);
  let current: Vec<(TableId, u64)> = (1..=1_000_u64)
    .map(|id| (TableId::new(id), if id <= 900 { 1 } else { 2 }))
    .collect();
  for i in 0..10_000_u64 {
    let mut k = key(&format!("select_{i}"));
    let t0 = TableId::new((i % 1000) + 1);
    let t1 = TableId::new(((i + 1) % 1000) + 1);
    let t2 = TableId::new(((i + 2) % 1000) + 1);
    k.table_ver_li = [(t0, 1), (t1, 1), (t2, 1)].into_iter().collect();
    cache.insert(k, plan(0));
  }
  assert_eq!(cache.len(), 10_000);
  cache.retain_table_versions(base_org, base_db, &current);

  // Plans touching any table in 901..=1000 (version bumped to 2) were invalidated; others remain.
  for i in 0..10_000_u64 {
    let k = key(&format!("select_{i}"));
    let touches_bumped = (0..3_u64).any(|d| ((i + d) % 1000) + 1 > 900);
    assert_eq!(cache.get(&k).is_some(), !touches_bumped);
  }
}

#[test]
fn overwrite_and_capacity_eviction_keep_size_bytes_exact() {
  let mut cache = PlanCache::<PlanIr>::new(2).expect("PlanCache::new");
  cache.insert(key("k0"), plan(0));
  cache.insert(key("k1"), plan(0));
  let base_two = cache.size_bytes();
  let k0_new = plan(0);
  let k2_plan = plan(0);
  cache.insert(key("k0"), Rc::clone(&k0_new));
  assert_eq!(cache.size_bytes(), base_two);

  // Adding a third key evicts `k1` cleanly without double-lookup drift.
  cache.insert(key("k2"), Rc::clone(&k2_plan));
  assert_eq!(cache.len(), 2);
  assert_eq!(cache.size_bytes(), base_two);
  assert!(cache.get(&key("k1")).is_none());
  assert!(Rc::ptr_eq(&cache.get(&key("k0")).expect("k0 hit"), &k0_new));
  assert!(Rc::ptr_eq(
    &cache.get(&key("k2")).expect("k2 hit"),
    &k2_plan
  ));
}

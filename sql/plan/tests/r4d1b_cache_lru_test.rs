//! Borrowed-key recency, LRU tail eviction, dropped-table invalidation and
//! heap-aware byte accounting for the plan cache.

use core::mem::size_of;
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, RoleId, TableId, TenantId};
use anydb_plan::{PlanCache, PlanIr, PlanKey, PlanNode, PlanScope, plan_cache::plan_ir_heap_bytes};

fn key(text: &str) -> PlanKey {
  PlanKey::new(
    PlanScope::new(
      EngineKind::Pg,
      1,
      TenantId::new(1),
      DatabaseId::new(2),
      RoleId::new(3),
      false,
    )
    .with_path("public"),
    Vec::new(),
    text,
  )
}

/// A plan whose node buffer holds `node_cap` slots of heap memory.
fn plan(node_cap: usize) -> Rc<PlanIr> {
  let mut plan = PlanIr::new();
  plan.node_li = Vec::with_capacity(node_cap);
  Rc::new(plan)
}

#[test]
fn borrowed_hit_refreshes_recency() {
  let mut cache = PlanCache::new(2);
  cache.insert(key("a"), plan(0));
  cache.insert(key("b"), plan(0));

  assert!(cache.get_ref(key("a").as_ref()).is_some());
  // `b` is now the least recently used entry and must be evicted first.
  cache.insert(key("c"), plan(0));
  assert!(
    cache.get(&key("a")).is_some(),
    "a borrowed hit must survive"
  );
  assert!(
    cache.get(&key("b")).is_none(),
    "the untouched entry is evicted"
  );
  assert!(cache.get(&key("c")).is_some());
}

#[test]
fn budget_eviction_drops_the_lru_tail() {
  // All keys share one length, so every entry charges exactly the same bytes.
  let mut probe = PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes);
  probe.insert(key("aaa"), plan(0));
  let entry_bytes = probe.size_bytes();

  // A budget of exactly one entry keeps the cache at one resident plan.
  let mut cache = PlanCache::<PlanIr>::new_bytes(entry_bytes, plan_ir_heap_bytes);
  cache.insert(key("bbb"), plan(0));
  cache.insert(key("ccc"), plan(0));

  assert!(cache.get(&key("ccc")).is_some(), "the fresh plan survives");
  assert!(cache.get(&key("bbb")).is_none(), "the LRU tail is evicted");
  assert_eq!(cache.len(), 1);
  assert!(cache.size_bytes() <= cache.max_bytes());
}

#[test]
fn retain_versions_invalidates_a_dropped_table() {
  let table = TableId::new(11);
  let mut reader = key("reader");
  reader.table_ver_li = [(table, 3_u64)].into_iter().collect();
  let mut other = key("other");
  other.table_ver_li = [(TableId::new(12), 1_u64)].into_iter().collect();

  let mut cache = PlanCache::new(4);
  cache.insert(reader.clone(), plan(0));
  cache.insert(other.clone(), plan(0));
  cache.insert(key("plain"), plan(0));

  // Unchanged versions keep every plan.
  cache.retain_versions(&[(table, 3), (TableId::new(12), 1)]);
  assert_eq!(cache.len(), 3);

  // A version bump drops only the plan that recorded the table.
  cache.retain_versions(&[(table, 3), (TableId::new(12), 2)]);
  assert!(cache.get(&reader).is_some());
  assert!(cache.get(&other).is_none());
  assert_eq!(cache.len(), 2);

  // A table missing from the current vector counts as dropped.
  let mut reborn = key("reborn");
  reborn.table_ver_li = [(TableId::new(12), 2_u64)].into_iter().collect();
  cache.insert(reborn.clone(), plan(0));
  cache.retain_versions(&[(table, 3_u64)]);
  assert!(cache.get(&reader).is_some());
  assert!(
    cache.get(&reborn).is_none(),
    "a dropped table drops its plans"
  );
  // A plan compiled without table versions stays untouched.
  assert!(cache.get(&key("plain")).is_some());
}

#[test]
fn size_bytes_covers_the_plan_heap() {
  let empty = {
    let mut cache = PlanCache::<PlanIr>::new_bytes(usize::MAX, |_| 0usize);
    cache.insert(key("p"), plan(0));
    cache.size_bytes()
  };

  // An empty plan owns no heap, so both measurers agree on it.
  let inline = {
    let mut cache = PlanCache::<PlanIr>::new_bytes(usize::MAX, |_| 0usize);
    cache.insert(key("p"), plan(0));
    cache.size_bytes()
  };
  let measured = {
    let mut cache = PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes);
    cache.insert(key("p"), plan(0));
    cache.size_bytes()
  };
  assert_eq!(empty, inline);
  assert_eq!(measured, inline);

  // A plan with a reserved node buffer charges the buffer to the budget.
  let node_cap = 8usize;
  let mut inline = PlanCache::<PlanIr>::new_bytes(usize::MAX, |_| 0usize);
  inline.insert(key("p"), plan(node_cap));
  let mut measured = PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes);
  measured.insert(key("p"), plan(node_cap));
  assert_eq!(
    inline.size_bytes(),
    empty,
    "the inline measurer ignores the heap"
  );
  assert_eq!(
    measured.size_bytes(),
    empty + node_cap * size_of::<PlanNode>(),
    "the measured budget covers the Rc plan heap"
  );
}

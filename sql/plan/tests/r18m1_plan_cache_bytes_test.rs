use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, RoleId, TableId};
use anydb_plan::plan_cache::{PlanKey, PlanScope, shared_plan_cache_bytes};
use anydb_spi_type::EngineId;

struct SizedPlan {
  payload: Vec<u8>,
}

fn plan_heap(plan: &SizedPlan) -> usize {
  plan.payload.capacity()
}

fn key_for(id: u64, table_id: TableId, version: u64) -> PlanKey {
  let scope = PlanScope::new(
    EngineId::PG,
    0,
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(1),
    false,
  );
  PlanKey::new(
    scope,
    Vec::new(),
    &format!("SELECT * FROM t_{id} WHERE x = $1"),
  )
  .with_table_ver_li([(table_id, version)])
}

#[test]
fn shared_plan_cache_bytes_enforces_budget_and_reclaims_half() {
  let max_bytes = 4_096;
  let cache = shared_plan_cache_bytes(max_bytes, plan_heap).expect("shared_plan_cache_bytes");
  let mut guard = cache.borrow_mut();

  for i in 0..20_u64 {
    let mut payload = Vec::with_capacity(512);
    payload.push(i as u8);
    guard.insert(
      key_for(i, TableId::new(i + 1), 1),
      Rc::new(SizedPlan { payload }),
    );
    assert!(guard.size_bytes() <= max_bytes);
  }
  assert!(guard.size_bytes() <= max_bytes);
  assert!(!guard.is_empty());

  // Reclaim on byte-bounded caches must trim to <= max_bytes / 2.
  guard.reclaim();
  assert!(guard.size_bytes() <= max_bytes / 2);

  // Selective table-version retention keeps byte accounting exact.
  let target = key_for(99, TableId::new(999), 1);
  let mut payload = Vec::with_capacity(256);
  payload.push(99);
  guard.insert(target, Rc::new(SizedPlan { payload }));
  let before = guard.size_bytes();
  guard.retain_table_versions(OrgId::new(1), DatabaseId::new(1), &[(TableId::new(999), 2)]);
  assert!(guard.size_bytes() < before);
}

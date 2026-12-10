//! Parameterized plan cache keys, CLOCK eviction and epoch invalidation.

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, RoleId, SqlType, TenantId};
use anydb_plan::{PlanCache, PlanId, PlanIr, PlanKey, PlanScope, shared_plan_cache};

fn key() -> PlanKey {
  PlanKey::new(
    PlanScope::new(
      EngineKind::Pg,
      7,
      TenantId::new(1),
      DatabaseId::new(2),
      RoleId::new(3),
      false,
    )
    .with_path("app,public")
    .with_time_zone("UTC"),
    vec![SqlType::Int8],
    "select * from t where id = $1",
  )
}

fn plan(tag: u64) -> Rc<PlanIr> {
  Rc::new(PlanIr::new().with_root(PlanId(tag as u32)))
}

#[test]
fn every_key_component_separates_an_entry() {
  let base = key();
  let variant_li = [
    PlanKey {
      engine: EngineKind::Oracle,
      ..base.clone()
    },
    PlanKey {
      epoch: base.epoch + 1,
      ..base.clone()
    },
    PlanKey {
      tenant_id: TenantId::new(9),
      ..base.clone()
    },
    PlanKey {
      db_id: DatabaseId::new(9),
      ..base.clone()
    },
    PlanKey {
      role_id: RoleId::new(9),
      ..base.clone()
    },
    PlanKey {
      bypass_rls: true,
      ..base.clone()
    },
    PlanKey {
      schema_path: "other".to_owned(),
      ..base.clone()
    },
    PlanKey {
      time_zone: "Asia/Shanghai".to_owned(),
      ..base.clone()
    },
    PlanKey {
      param_type_li: vec![SqlType::Text],
      ..base.clone()
    },
    PlanKey {
      normalized_sql: "select * from t where id = $2".to_owned(),
      ..base.clone()
    },
  ];
  let mut cache = PlanCache::new(16);
  cache.insert(base.clone(), plan(1));
  assert!(cache.get(&base).is_some());
  for (index, variant) in variant_li.iter().enumerate() {
    assert!(
      cache.get(variant).is_none(),
      "variant {index} must be a separate cache entry"
    );
  }
  assert_eq!(cache.len(), 1);
}

#[test]
fn clock_eviction_prefers_an_unreferenced_entry() {
  let mut cache = PlanCache::new(2);
  let mut first = key();
  let mut second = key();
  let mut third = key();
  first.normalized_sql = "one".to_owned();
  second.normalized_sql = "two".to_owned();
  third.normalized_sql = "three".to_owned();
  cache.insert(first.clone(), plan(1));
  cache.insert(second.clone(), plan(2));
  assert!(cache.get(&first).is_some());
  cache.insert(third.clone(), plan(3));

  assert_eq!(cache.len(), 2);
  assert!(
    cache.get(&second).is_none(),
    "unreferenced entry is evicted"
  );
  assert!(cache.get(&first).is_some());
  assert!(cache.get(&third).is_some());
  assert_eq!(cache.capacity(), 2);
}

#[test]
fn epoch_invalidation_drops_stale_plans() {
  let mut cache = PlanCache::new(8);
  let mut stale = key();
  stale.normalized_sql = "stale".to_owned();
  let mut fresh = key();
  fresh.epoch = 8;
  fresh.normalized_sql = "fresh".to_owned();
  cache.insert(stale.clone(), plan(1));
  cache.insert(fresh.clone(), plan(2));

  cache.retain_epoch(8);
  assert_eq!(cache.len(), 1);
  assert!(cache.get(&stale).is_none());
  assert!(cache.get(&fresh).is_some());
  cache.clear();
  assert!(cache.is_empty());
}

#[test]
fn full_cache_survives_repeated_miss_eviction() {
  let capacity = 4;
  let mut cache = PlanCache::new(capacity);
  let key_at = |index: usize| {
    let mut key = key();
    key.normalized_sql = format!("select {index}");
    key
  };
  for index in 0..capacity {
    cache.insert(key_at(index), plan(index as u64));
  }
  assert_eq!(cache.len(), capacity);

  let miss_cnt = capacity * 10;
  for index in capacity..capacity + miss_cnt {
    assert!(
      cache.get(&key_at(index)).is_none(),
      "a new key misses at capacity {capacity}"
    );
    cache.insert(key_at(index), plan(index as u64));
    assert_eq!(cache.len(), capacity);
  }

  for index in capacity + miss_cnt - capacity..capacity + miss_cnt {
    assert!(
      cache.get(&key_at(index)).is_some(),
      "the newest entries stay reachable"
    );
  }

  cache.retain_epoch(7);
  assert_eq!(cache.len(), capacity);
  assert!(cache.get(&key_at(capacity + miss_cnt - 1)).is_some());

  cache.retain_epoch(8);
  assert!(cache.is_empty());
  assert!(cache.get(&key_at(capacity + miss_cnt - 1)).is_none());
  assert_eq!(cache.len(), 0);
}

#[test]
fn builder_runs_once_and_shared_handle_reports_hits() {
  let cache = shared_plan_cache(4);
  let build_cnt = Cell::new(0);
  let build = |_: &PlanKey| {
    build_cnt.set(build_cnt.get() + 1);
    Some(plan(5))
  };
  let first = {
    let mut cache = cache.borrow_mut();
    cache.get_or_insert(key(), build).expect("first plan")
  };
  let second = {
    let mut cache = cache.borrow_mut();
    cache.get_or_insert(key(), build).expect("cached plan")
  };
  assert!(Rc::ptr_eq(&first, &second));
  assert_eq!(build_cnt.get(), 1);

  let cache_ref = cache.borrow();
  assert_eq!(cache_ref.hit_cnt(), 1);
  assert_eq!(cache_ref.miss_cnt(), 1);
  assert!((cache_ref.hit_rate() - 0.5).abs() < f64::EPSILON);
  // The plan is owned per core rather than shared across threads.
  assert!(Rc::strong_count(&first) >= 2);
}

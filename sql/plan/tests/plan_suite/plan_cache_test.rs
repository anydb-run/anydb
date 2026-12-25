//! Parameterized plan cache keys, CLOCK eviction and epoch invalidation.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, OwnedDatum, RoleId, SqlType, TableId, TierPolicy};
use anydb_expr::ExprNode;
use anydb_plan::{
  ParamInfo, PlanCache, PlanId, PlanIr, PlanKey, PlanNode, PlanScope, ScanNode, Slot,
  normalize_sql, normalize_sql_key,
  opt::{PushdownSplitter, ScanPushdown, SplitterCtx},
  plan_cache::plan_ir_heap_bytes,
  shared_plan_cache,
};
use anydb_spi_type::EngineId;
use anydb_sql_dialect::{MariaDbSqlMode, PgDialect};

use crate::support::expr;

fn key() -> PlanKey {
  PlanKey::new(
    PlanScope::new(
      EngineId::PG,
      7,
      OrgId::new(1),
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
      engine: EngineId::ORACLE,
      ..base.clone()
    },
    PlanKey {
      epoch: base.epoch + 1,
      ..base.clone()
    },
    PlanKey {
      org_id: OrgId::new(9),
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
      mode_bits: 1,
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
  let base_plan = plan(1);
  let mut cache = PlanCache::new(16).expect("PlanCache::new");
  cache.insert(base.clone(), Rc::clone(&base_plan));
  assert!(Rc::ptr_eq(
    &cache.get(&base).expect("base plan hit"),
    &base_plan
  ));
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
  let mut cache = PlanCache::new(2).expect("PlanCache::new");
  let mut first = key();
  let mut second = key();
  let mut third = key();
  first.normalized_sql = "one".to_owned();
  second.normalized_sql = "two".to_owned();
  third.normalized_sql = "three".to_owned();
  let first_plan = plan(1);
  let second_plan = plan(2);
  let third_plan = plan(3);
  cache.insert(first.clone(), Rc::clone(&first_plan));
  cache.insert(second.clone(), second_plan);
  assert!(Rc::ptr_eq(
    &cache.get(&first).expect("first plan hit"),
    &first_plan
  ));
  cache.insert(third.clone(), Rc::clone(&third_plan));

  assert_eq!(cache.len(), 2);
  assert!(
    cache.get(&second).is_none(),
    "unreferenced entry is evicted"
  );
  assert!(Rc::ptr_eq(
    &cache.get(&first).expect("first survives"),
    &first_plan
  ));
  assert!(Rc::ptr_eq(
    &cache.get(&third).expect("third inserted"),
    &third_plan
  ));
  assert_eq!(cache.capacity(), 2);
}

#[test]
fn sql_mode_bits_isolate_cached_plans() {
  let mut plain = key();
  plain.mode_bits = 0;
  let mut ansi = key();
  ansi.mode_bits = 0b1;
  let plain_plan = plan(1);
  let ansi_plan = plan(2);
  let mut cache = PlanCache::new(4).expect("PlanCache::new");
  cache.insert(plain.clone(), Rc::clone(&plain_plan));
  assert!(cache.get(&ansi).is_none());
  assert!(cache.get_ref(ansi.as_ref()).is_none());
  cache.insert(ansi.clone(), Rc::clone(&ansi_plan));
  assert_eq!(cache.len(), 2);
  // The borrowed probe hits the entry the owned key stored.
  assert!(Rc::ptr_eq(
    &cache.get_ref(plain.as_ref()).expect("plain borrowed hit"),
    &plain_plan
  ));
  assert!(Rc::ptr_eq(
    &cache.get_ref(ansi.as_ref()).expect("ansi borrowed hit"),
    &ansi_plan
  ));
}

#[test]
fn sql_mode_text_populates_the_plan_key_bits() {
  let scope = || {
    PlanScope::new(
      EngineId::PG,
      7,
      OrgId::new(1),
      DatabaseId::new(2),
      RoleId::new(3),
      false,
    )
  };
  assert_eq!(scope().with_sql_mode("").mode_bits, 0);
  assert_eq!(
    scope().with_sql_mode("ANSI_QUOTES").mode_bits,
    u64::from(MariaDbSqlMode::ANSI_QUOTES.bits())
  );
  assert_eq!(
    scope()
      .with_sql_mode("ANSI_QUOTES,PIPES_AS_CONCAT")
      .mode_bits,
    u64::from(
      MariaDbSqlMode::ANSI_QUOTES
        .union(MariaDbSqlMode::PIPES_AS_CONCAT)
        .bits()
    )
  );

  let mut plain = key();
  plain.mode_bits = scope().with_sql_mode("").mode_bits;
  let mut ansi = key();
  ansi.mode_bits = scope().with_sql_mode("ANSI_QUOTES").mode_bits;
  let mut cache = PlanCache::new(4).expect("PlanCache::new");
  cache.insert(plain, plan(1));
  assert!(cache.get(&ansi).is_none());
  cache.insert(ansi.clone(), plan(2));
  assert_eq!(cache.len(), 2);
}

#[test]
fn reclaim_trims_the_cache_to_half_capacity() {
  let mut cache = PlanCache::new(8).expect("PlanCache::new");
  for index in 0..6 {
    let mut key = key();
    key.normalized_sql = format!("select {index}");
    cache.insert(key, plan(index as u64));
  }
  cache.reclaim();
  assert_eq!(cache.len(), 4);
  assert_eq!(cache.capacity(), 8);
}

#[test]
fn full_cache_survives_repeated_miss_eviction() {
  let capacity = 4;
  let mut cache = PlanCache::new(capacity).expect("PlanCache::new");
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
    assert_eq!(
      cache.get(&key_at(index)).map(|plan| plan.root()),
      Some(PlanId(index as u32)),
      "the newest entries stay reachable"
    );
  }
}

#[test]
fn shared_handle_reports_hits_and_misses() {
  let cache = shared_plan_cache(4).expect("shared_plan_cache");
  let first = plan(5);
  {
    let mut cache = cache.borrow_mut();
    assert!(cache.get(&key()).is_none());
    cache.insert(key(), Rc::clone(&first));
  }
  let second = {
    let mut cache = cache.borrow_mut();
    cache.get(&key()).expect("cached plan")
  };
  assert!(Rc::ptr_eq(&first, &second));

  let cache_ref = cache.borrow();
  assert_eq!(cache_ref.hit_cnt(), 1);
  assert_eq!(cache_ref.miss_cnt(), 1);
  assert!((cache_ref.hit_rate() - 0.5).abs() < f64::EPSILON);
  // The plan is owned per core rather than shared across threads.
  assert!(Rc::strong_count(&first) >= 2);
}

#[test]
fn a_table_version_bump_only_invalidates_plans_reading_that_table() {
  let t1 = TableId::new(1);
  let t2 = TableId::new(2);
  let mut first = key();
  first.normalized_sql = "select * from t1".to_owned();
  let first = first.with_table_ver_li([(t1, 1)]);
  let mut second = key();
  second.normalized_sql = "select * from t2".to_owned();
  let second = second.with_table_ver_li([(t1, 1), (t2, 5)]);
  let first_plan = plan(1);
  let mut cache = PlanCache::new(8).expect("PlanCache::new");
  cache.insert(first.clone(), Rc::clone(&first_plan));
  cache.insert(second.clone(), plan(2));

  // Bumping only `t2` keeps the plan that read `t1` alone.
  cache.retain_table_versions(first.org_id, first.db_id, &[(t1, 1), (t2, 6)]);
  assert_eq!(cache.len(), 1);
  assert!(Rc::ptr_eq(
    &cache.get(&first).expect("first plan survives"),
    &first_plan
  ));
  assert!(cache.get(&second).is_none());

  // A bump of the remaining table's own version drops the last plan.
  cache.retain_table_versions(first.org_id, first.db_id, &[(t1, 2), (t2, 6)]);
  assert!(cache.is_empty());
}

#[test]
fn the_byte_quota_evicts_before_the_entry_cap() {
  let mut cache = PlanCache::new_bytes(4_000, plan_ir_heap_bytes).expect("PlanCache::new_bytes");
  for index in 0..64 {
    let mut key = key();
    key.normalized_sql = format!("select * from t where id = {index}");
    cache.insert(key, plan(index as u64));
  }
  assert!(
    cache.size_bytes() <= cache.max_bytes(),
    "size {} exceeds budget {}",
    cache.size_bytes(),
    cache.max_bytes()
  );
  assert!(cache.len() < 64, "byte pressure must evict entries");
}

#[test]
fn auto_parameterization_skips_order_and_group_positions() {
  let normalized =
    normalize_sql("select name from t where id = 42 and name = 'x' group by 1 order by 2 limit 5");
  assert_eq!(
    normalized.text,
    "select name from t where id = 42 and name = $1 group by 1 order by 2 limit 5"
  );
  assert_eq!(normalized.param_type_li, vec![SqlType::Text]);
}

#[test]
fn shared_key_parameterizes_numeric_value_contexts_and_protects_positions() {
  let normalized = normalize_sql_key(
    "select sum(w + 1), sum(w + 2), (1 - l_discount) * (1 + l_tax) from t where id = 7 and k in (-1, 10, 20) group by 1 order by 2 limit 10 offset 5",
  );
  assert_eq!(
    normalized.text,
    "select sum(w + 1), sum(w + 2), (1 - l_discount) * (1 + l_tax) from t where id = $1 and k in (-$2, $3, $4) group by 1 order by 2 limit 10 offset 5"
  );
  assert_eq!(normalized.param_type_li, vec![SqlType::Int8; 4]);
  assert_eq!(normalized.param_text_li, vec!["7", "1", "10", "20"]);

  let proj_const = normalize_sql_key("select 1, url from hits group by 1, url");
  assert_eq!(proj_const.text, "select 1, url from hits group by 1, url");
  assert!(proj_const.param_text_li.is_empty());

  let cast_lit = normalize_sql_key("select 1::smallint from t where id = 1 -- comment");
  assert_eq!(
    cast_lit.text,
    "select 1::smallint from t where id = $1 -- comment"
  );
  assert_eq!(cast_lit.param_text_li, vec!["1"]);

  let upd = normalize_sql_key("update t set score = 25 where id = 2");
  assert_eq!(upd.text, "update t set score = $1 where id = $2");
  assert_eq!(upd.param_text_li, vec!["25", "2"]);

  let with_type_mod = normalize_sql_key(
    "select cast(a as varchar(64)), b::numeric(10, 2) from t where x between 1 and 9 order by 1 desc, 2 asc limit 3",
  );
  assert_eq!(
    with_type_mod.text,
    "select cast(a as varchar(64)), b::numeric(10, 2) from t where x between $1 and $2 order by 1 desc, 2 asc limit 3"
  );
  assert_eq!(with_type_mod.param_type_li, vec![SqlType::Int8; 2]);
  assert_eq!(with_type_mod.param_text_li, vec!["1", "9"]);

  let mixed = normalize_sql_key("select name from t where id = 42 and name = 'alice' limit 5");
  assert_eq!(
    mixed.text,
    "select name from t where id = $1 and name = $2 limit 5"
  );
  assert_eq!(mixed.param_type_li, vec![SqlType::Int8, SqlType::Text]);
  assert_eq!(mixed.param_text_li, vec!["42", "alice"]);

  let mysql_limit = normalize_sql_key("select a from t where k = 7 limit 10, 20");
  assert_eq!(
    mysql_limit.text,
    "select a from t where k = $1 limit 10, 20"
  );
  assert_eq!(mysql_limit.param_text_li, vec!["7"]);

  let fetch = normalize_sql_key("select a from t where k = 7 fetch first 5 rows only");
  assert_eq!(
    fetch.text,
    "select a from t where k = $1 fetch first 5 rows only"
  );
  assert_eq!(fetch.param_text_li, vec!["7"]);
}

#[test]
fn splitter_pushes_down_parameterized_limit() {
  let mut plan = PlanIr::new();
  plan.param_li.push(ParamInfo {
    id: 0,
    name_id: None,
    sql_type: SqlType::Int8,
    nullable: false,
  });
  let slot_idx = plan.slot_li.len() as u32;
  plan.slot_li.push(Slot::Param(0));
  let limit_expr = expr(&mut plan, ExprNode::Param(slot_idx), SqlType::Int8).expect("limit expr");
  let scan = plan
    .push_node(PlanNode::Scan(Box::new(ScanNode {
      table_id: TableId::new(1),
      schema_sig: 1,
      col_li: 0..1,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    })))
    .expect("scan");
  let limit = plan
    .push_node(PlanNode::Limit {
      input: scan,
      limit: Some(limit_expr),
      offset: None,
      ties: None,
    })
    .expect("limit");
  let plan = plan.with_root(limit);
  let ctx = SplitterCtx {
    param_value_li: vec![OwnedDatum::Int8(10)],
    ..SplitterCtx::default()
  };
  let pushed = PushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx)
    .split(plan.root())
    .expect("split parameterized limit");
  assert!(
    pushed.has_exec(|exec| matches!(exec, ScanPushdown::Limit { limit: 10, .. })),
    "LIMIT $1 with bound parameter 10 must push down to TiKV"
  );
}

#[test]
fn auto_parameterization_keeps_quotes_and_comments_intact() {
  let normalized =
    normalize_sql("select 'it''s', 1.5 from t -- trailing 7\n where flag = true /* 9 */");
  assert_eq!(
    normalized.text,
    "select $1, 1.5 from t -- trailing 7\n where flag = true /* 9 */"
  );
  assert_eq!(normalized.param_type_li, vec![SqlType::Text]);
}

#[test]
fn an_already_parameterized_statement_is_unchanged() {
  let sql = "select * from t where id = $1 and n = 7";
  let normalized = normalize_sql(sql);
  assert_eq!(normalized.text, sql);
  assert!(normalized.param_type_li.is_empty());
}

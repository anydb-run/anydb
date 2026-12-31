//! Tests for r18m1/r17p9: idle-DB LRU eviction and auxiliary map caps.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{AnyDbConfig, EngineCtx};

mod support;

type TestEngine = EngineCtx<ScopedMemKvStore, MockTenantPlane>;
type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn make_engine() -> TestResult<TestEngine> {
  let cluster = MockKvCluster::new();
  let cfg = AnyDbConfig::default().validate()?;
  let keyspace = support::resolve_keyspace(&cluster, cfg.as_inner())?;
  let client = cluster.scoped(keyspace.clone());
  let plane = Rc::new(MockTenantPlane::new());
  Ok(EngineCtx::from_backend_with_keyspace_and_plane(
    client,
    keyspace,
    plane,
    cfg.as_inner(),
  )?)
}

#[test]
fn idle_db_lru_evicts_cold_dbs_and_respects_pins() -> TestResult {
  let engine = make_engine()?;
  let org = OrgId::new(1);
  let pinned_db = DatabaseId::new(1);
  engine.pin_db(org, pinned_db);

  // Touch 3,000 cold databases; idle LRU stays strictly capped at 1,024.
  for id in 2..=3_001_u64 {
    let _ = engine.touch_idle_db(org, DatabaseId::new(id));
  }
  let stats = engine.metadata_cache_stats();
  assert!(stats.idle_db_len <= 1_024);

  // Pinned database cannot be reclaimed while active.
  assert!(!engine.reclaim_idle_db(org, pinned_db));

  // Unpinning returns it to the idle queue; explicit trim releases down to 64.
  let _ = engine.unpin_db(org, pinned_db);
  let evicted = engine.evict_idle_dbs_to(64);
  assert!(evicted > 0);
  assert_eq!(engine.metadata_cache_stats().idle_db_len, 64);

  // Auxiliary usage map starts clean and trimming keeps it bounded.
  engine.trim_auxiliary_maps();
  assert_eq!(engine.metadata_cache_stats().usage_committed_len, 0);
  Ok(())
}

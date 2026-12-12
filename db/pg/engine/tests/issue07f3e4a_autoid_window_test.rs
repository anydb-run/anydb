//! Forward-only watermark advances and full-domain table invalidation.

mod support;

use std::rc::Rc;

use anydb_autoid::{AutoIdCfg, AutoIdKey, AutoIdKind, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::TimeoutBudget;
use anydb_kv_mock::MockTiKvClient;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;

type TestResult = Result<(), String>;

fn cache() -> Result<BoundedAutoIdCache<TiKvAutoIdStore<MockTiKvClient>>, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  BoundedAutoIdCache::new(
    TiKvAutoIdStore::new(engine.kv_backend()),
    AutoIdCfg::default(),
  )
  .map_err(|e| e.to_string())
}

#[test]
fn force_rebase_never_lowers_a_reserved_watermark() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cache = cache()?;
    let key = AutoIdKey::column(1, 1, 0, 41).map_err(|e| e.to_string())?;
    for _ in 0..32 {
      cache
        .alloc_one(key, AutoIdKind::Int8, 0)
        .await
        .map_err(|e| e.to_string())?;
    }
    let reserved = cache.slot_of(key).map_or(0, |slot| slot.end);
    assert!(reserved >= 32);
    let watermark = cache
      .force_rebase_budget(key, AutoIdKind::Int8, 1, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(
      watermark, reserved,
      "a forward-only advance must keep the reserved watermark"
    );
    assert!(cache.slot_of(key).is_none());
    let next = cache
      .alloc_one(key, AutoIdKind::Int8, 0)
      .await
      .map_err(|e| e.to_string())?;
    assert!(next > reserved);
    Ok(())
  })
}

#[test]
fn table_component_invalidates_embedded_table_window() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cache = cache()?;
    let logical = AutoIdKey::MAX_COLUMN_TABLE_ID + 1;
    let component =
      AutoIdKey::column_table_component(logical, 12_345).map_err(|e| e.to_string())?;
    assert_eq!(component, 12_345);
    let key = AutoIdKey::column(1, 1, component, 3).map_err(|e| e.to_string())?;
    assert_eq!(key.column_table_id(), component);

    for _ in 0..2 {
      cache
        .alloc_one(key, AutoIdKind::Int8, 0)
        .await
        .map_err(|e| e.to_string())?;
    }
    assert!(cache.slot_of(key).is_some());
    assert_eq!(
      cache.invalidate_table(1, 1, component),
      1,
      "the exact table component must find the embedded table window"
    );
    assert!(cache.slot_of(key).is_none());
    Ok(())
  })
}

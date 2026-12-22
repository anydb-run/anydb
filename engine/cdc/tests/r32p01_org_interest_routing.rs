//! Precise per-organization metadata invalidation routing.

use core::error;

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, Tso};
use anydb_cdc::{ChangeWatcher, InvalidationKey, WatchEvent};
use hio::IoResult;
use hio_trait::RemoteWake;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Clone, Copy, Default)]
struct TestWake;

impl RemoteWake for TestWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

fn table_key(org_id: u64, table_id: u64) -> InvalidationKey {
  InvalidationKey::Table {
    org_id: OrgId::new(org_id),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(table_id),
    new_epoch: 0,
  }
}

fn drain(workers: &[anydb_cdc::WatchWorker], core: usize) -> Vec<InvalidationKey> {
  let mut out_li = Vec::new();
  if let Some(worker) = workers.iter().find(|worker| worker.core() == core) {
    worker.drain(&mut out_li, usize::MAX);
  }
  out_li
    .into_iter()
    .filter_map(|event: WatchEvent| event.invalidation())
    .collect()
}

#[test]
fn cold_org_changes_are_dropped_and_active_orgs_route_precisely() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 4], 64)?;
  let (mut router, workers) = watcher.split()?;
  for core in 1..4 {
    router.watch_sys_meta(core, Vec::new())?;
  }
  router.enable_org_routing();
  router.set_org_interest(1, OrgId::new(1), true);
  router.set_org_interest(2, OrgId::new(2), true);

  for seq in 1..=10_000_u64 {
    let org_id = 3 + (seq % 24);
    let report = router.publish_invalidation(table_key(org_id, seq), Tso::new(seq))?;
    assert_eq!(report.queued_core_cnt, 0);
  }
  for core in 1..4 {
    assert!(
      drain(&workers, core).is_empty(),
      "core {core} must not receive cold-org invalidations"
    );
  }

  let key_a = table_key(1, 101);
  let report = router.publish_invalidation(key_a, Tso::new(20_001))?;
  assert_eq!(report.queued_core_cnt, 1);
  assert_eq!(drain(&workers, 1), vec![key_a]);
  assert!(drain(&workers, 2).is_empty());
  assert!(drain(&workers, 3).is_empty());

  let key_b = table_key(2, 202);
  let report = router.publish_invalidation(key_b, Tso::new(20_002))?;
  assert_eq!(report.queued_core_cnt, 1);
  assert_eq!(drain(&workers, 2), vec![key_b]);
  assert!(drain(&workers, 1).is_empty());
  assert!(drain(&workers, 3).is_empty());

  let report = router.publish_invalidation(InvalidationKey::All, Tso::new(20_003))?;
  assert_eq!(report.queued_core_cnt, 3);
  for core in 1..4 {
    assert_eq!(drain(&workers, core), vec![InvalidationKey::All]);
  }
  Ok(())
}

#[test]
fn org_interest_gate_precedes_snapshot_and_releases_after_eviction() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 8)?;
  let (mut router, workers) = watcher.split()?;
  router.watch_sys_meta(1, Vec::new())?;
  router.enable_org_routing();
  let org_id = OrgId::new(7);
  let key = table_key(7, 1);

  // Before registration the org is cold and its change is dropped.
  assert_eq!(
    router
      .publish_invalidation(key, Tso::new(1))?
      .queued_core_cnt,
    0
  );
  assert!(drain(&workers, 1).is_empty());

  // The worker registers before taking its snapshot timestamp; later changes
  // must be delivered so the in-flight snapshot can observe them.
  router.set_org_interest(1, org_id, true);
  assert_eq!(
    router
      .publish_invalidation(key, Tso::new(2))?
      .queued_core_cnt,
    1
  );
  assert_eq!(drain(&workers, 1), vec![key]);

  // After the last cache entry is evicted and registration is cleared, the
  // cold org returns to O(1) drop.
  router.set_org_interest(1, org_id, false);
  assert_eq!(
    router
      .publish_invalidation(key, Tso::new(3))?
      .queued_core_cnt,
    0
  );
  assert!(drain(&workers, 1).is_empty());
  Ok(())
}

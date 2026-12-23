//! Regression test for `r36p04`: `InvalidationKey::OrgRevoked` must never be
//! dropped by `org_interest` routing.

use core::error;

use anydb_base::{OrgId, Tso};
use anydb_cdc::{ChangeWatcher, InvalidationKey, WatchEvent};
use anydb_spi_type::EngineId;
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
fn org_revoked_bypasses_org_interest_filter_and_reaches_every_core() -> TestResult {
  let key = InvalidationKey::OrgRevoked {
    org_id: OrgId::new(42),
    engine: EngineId::PG,
  };
  assert_eq!(key.routing_org_id(), None);

  let watcher = ChangeWatcher::new(0, vec![TestWake; 3], 16)?;
  let (mut router, workers) = watcher.split()?;
  router.watch_sys_meta(1, Vec::new())?;
  router.watch_sys_meta(2, Vec::new())?;
  router.enable_org_routing();

  // Neither worker registered interest for org 42.
  let report = router.publish_invalidation(key, Tso::new(99))?;
  assert_eq!(report.queued_core_cnt, 2);
  assert_eq!(drain(&workers, 1), vec![key]);
  assert_eq!(drain(&workers, 2), vec![key]);
  Ok(())
}

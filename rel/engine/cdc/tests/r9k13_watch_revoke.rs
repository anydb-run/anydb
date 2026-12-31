//! Routing of per-engine org revocations through the watcher dirty mark.

use core::error;

use anydb_base::{OrgId, Tso};
use anydb_cdc::{ChangeWatcher, InvalidationKey};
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

fn org_revoke(org: OrgId, engine: EngineId) -> InvalidationKey {
  InvalidationKey::OrgRevoked {
    org_id: org,
    engine,
  }
}

#[test]
fn global_fence_preserves_each_engine_revocation_and_its_timestamp() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 2)?;
  let (mut router, workers) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;
  let worker = workers
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("worker")?;
  let org = OrgId::new(7);
  let valkey_revoke = org_revoke(org, EngineId::VALKEY);
  let pg_revoke = org_revoke(org, EngineId::PG);
  for (key, ts) in [
    (InvalidationKey::All, 1),
    (InvalidationKey::All, 2),
    (valkey_revoke, 6),
    (pg_revoke, 4),
    // A duplicate of the same engine keeps the newer timestamp only.
    (valkey_revoke, 3),
    (InvalidationKey::All, 9),
  ] {
    router.publish_invalidation(key, Tso::new(ts))?;
  }
  let mut events = Vec::new();
  worker.drain(&mut events, 2);
  events.clear();
  router.pump(2)?;
  worker.drain(&mut events, 2);
  router.pump(2)?;
  worker.drain(&mut events, 2);
  let got_li: Vec<(InvalidationKey, Tso)> = events
    .iter()
    .map(|event| {
      (
        event.invalidation().expect("invalidation"),
        event.resolved_ts,
      )
    })
    .collect();
  assert_eq!(
    got_li,
    vec![
      (valkey_revoke, Tso::new(6)),
      (pg_revoke, Tso::new(4)),
      (InvalidationKey::All, Tso::new(9)),
    ]
  );
  Ok(())
}

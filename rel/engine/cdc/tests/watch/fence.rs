//! Bounded database fence, saturated retry queue and revocation tests.

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, Tso};
use anydb_cdc::{ChangeWatcher, DEFAULT_PENDING_CAP, Error, InvalidationKey, WatchEvent};
use anydb_spi_type::EngineId;
use hio_mesh::MeshError;

use super::{TestResult, TestWake, database, drain_one, org};

#[test]
fn metadata_burst_folds_into_a_bounded_database_fence() -> TestResult {
  // One slow core owns a two-event ring, so almost every invalidation of the
  // burst has to be deferred.
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 2)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);

  for table_id in 1..=1_024_u64 {
    // A full ring reports a mesh error, but the invalidation is still folded
    // into the deferred mark instead of being dropped.
    let _ = router.publish_invalidation(
      InvalidationKey::Table {
        org_id,
        db_id,
        schema_id: SchemaId::new(2),
        table_id: TableId::new(table_id),
        new_epoch: 9,
      },
      Tso::new(table_id),
    );
  }

  let worker = worker_li
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("core 1 worker")?;
  let mut key_li = Vec::new();
  for _ in 0..512 {
    let mut out_li = Vec::new();
    worker.drain(&mut out_li, 2);
    key_li.extend(out_li.iter().filter_map(WatchEvent::invalidation));
    if !router.has_pending() {
      break;
    }
    let _ = router.pump(2);
  }

  assert!(!router.has_pending(), "the bounded mark must fully drain");
  assert!(
    key_li.len() <= 258,
    "a 1024-key burst must coalesce, delivered {} events",
    key_li.len()
  );
  assert!(
    key_li.contains(&InvalidationKey::Database { org_id, db_id }),
    "the burst must fold into a database-level fence"
  );
  assert!(
    !key_li.contains(&InvalidationKey::All),
    "one database bucket must not force a global cache drop"
  );
  Ok(())
}

#[test]
fn sys_meta_invalidation_succeeds_when_key_retry_queue_is_saturated() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 4], 1)?;
  let (mut router, worker_li) = watcher.split()?;
  router.watch_blocking_list(1, b"v/sat/l".to_vec())?;
  router.watch_sys_meta(2, b"sys/".to_vec())?;
  router.watch_sys_meta(3, b"sys/".to_vec())?;

  // Fill core 1's ring and saturate `pending_li` up to `DEFAULT_PENDING_CAP`.
  router.publish(b"v/sat/l", Tso::new(1))?;
  for seq in 0..DEFAULT_PENDING_CAP {
    let ts = u64::try_from(seq + 2).unwrap_or(u64::MAX);
    let err = router
      .publish(b"v/sat/l", Tso::new(ts))
      .expect_err("key push to full ring must queue into pending_li");
    assert!(matches!(err, Error::Mesh(MeshError::QueueFull { core: 1 })));
  }
  // One extra key publish now overflows `pending_li`.
  assert!(matches!(
    router.publish(b"v/sat/l", Tso::new(99_999)),
    Err(Error::Mesh(MeshError::QueueFull { core: 1 }))
  ));

  // Even while `pending_li` is completely saturated, `publish_invalidation`
  // bypasses `pending_li` and delivers immediately to healthy core 2.
  let report = router.publish_invalidation(org(), Tso::new(500))?;
  assert_eq!(report.matched_sub_cnt, 2);
  assert_eq!(report.queued_core_cnt, 2);
  let ev2 = drain_one(&worker_li, 2)?.ok_or("core 2 must receive org invalidation")?;
  assert_eq!(ev2.invalidation(), Some(org()));

  // Pre-fill core 3's ring (leaving core 3 full) so the next invalidation spills
  // to `sys_meta_dirty` for core 3 while still succeeding for core 2.
  let second = router.publish_invalidation(database(), Tso::new(501))?;
  assert_eq!(second.queued_core_cnt, 1);
  let ev2 = drain_one(&worker_li, 2)?.ok_or("core 2 must receive database invalidation")?;
  assert_eq!(ev2.invalidation(), Some(database()));

  // Core 3 receives both invalidations in order once drained and pumped,
  // even while `pending_li` remains saturated on core 1.
  let first_c3 = drain_one(&worker_li, 3)?.ok_or("core 3 first invalidation")?;
  assert_eq!(first_c3.invalidation(), Some(org()));
  let _ = router.pump(8);
  let second_c3 = drain_one(&worker_li, 3)?.ok_or("core 3 deferred invalidation")?;
  assert_eq!(second_c3.invalidation(), Some(database()));
  assert_eq!(second_c3.resolved_ts, Tso::new(501));
  Ok(())
}

#[test]
fn distinct_engine_revocations_are_preserved_across_global_fence() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 2)?;
  let (mut router, workers) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;
  let worker = workers
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("worker")?;
  let org_id = OrgId::new(7);
  let pg_revoke = InvalidationKey::OrgRevoked {
    org_id,
    engine: EngineId::PG,
  };
  let valkey_revoke = InvalidationKey::OrgRevoked {
    org_id,
    engine: EngineId::VALKEY,
  };
  for (key, ts) in [
    (InvalidationKey::All, 1),
    (InvalidationKey::All, 2),
    (pg_revoke, 4),
    (valkey_revoke, 3),
    (InvalidationKey::All, 5),
  ] {
    let _ = router.publish_invalidation(key, Tso::new(ts));
  }
  let mut events = Vec::new();
  for _ in 0..8 {
    let mut batch = Vec::new();
    worker.drain(&mut batch, 2);
    events.extend(batch);
    if !router.has_pending() {
      break;
    }
    let _ = router.pump(2);
  }
  assert_eq!(events.len(), 5);
  assert_eq!(events[2].invalidation(), Some(pg_revoke));
  assert_eq!(events[2].resolved_ts, Tso::new(4));
  assert_eq!(events[3].invalidation(), Some(valkey_revoke));
  assert_eq!(events[3].resolved_ts, Tso::new(3));
  assert_eq!(events[4].invalidation(), Some(InvalidationKey::All));
  assert_eq!(events[4].resolved_ts, Tso::new(5));
  Ok(())
}

#[test]
fn global_fence_preserves_the_latest_revocation_per_organization() -> TestResult {
  let watcher = ChangeWatcher::new(0, vec![TestWake; 2], 2)?;
  let (mut router, workers) = watcher.split()?;
  router.watch_sys_meta(1, b"sys/".to_vec())?;
  let worker = workers
    .iter()
    .find(|worker| worker.core() == 1)
    .ok_or("worker")?;
  let revoke = InvalidationKey::OrgRevoked {
    org_id: OrgId::new(7),
    engine: EngineId::VALKEY,
  };
  for (key, ts) in [
    (InvalidationKey::All, 1),
    (InvalidationKey::All, 2),
    (revoke, 4),
    (revoke, 3),
    (InvalidationKey::All, 5),
  ] {
    router.publish_invalidation(key, Tso::new(ts))?;
  }
  let mut events = Vec::new();
  worker.drain(&mut events, 2);
  events.clear();
  router.pump(2)?;
  worker.drain(&mut events, 2);
  assert_eq!(events.len(), 2);
  assert_eq!(events[0].invalidation(), Some(revoke));
  assert_eq!(events[0].resolved_ts, Tso::new(4));
  assert_eq!(events[1].invalidation(), Some(InvalidationKey::All));
  assert_eq!(events[1].resolved_ts, Tso::new(5));
  Ok(())
}

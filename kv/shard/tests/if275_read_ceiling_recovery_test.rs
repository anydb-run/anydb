//! IF275 regression tests for read guard receipt loss, cancellation, and recovery.

pub mod common;
#[path = "if275_read_ceiling_recovery_test/fence_state.rs"]
mod fence_state;
#[path = "if275_read_ceiling_recovery_test/replay_takeover.rs"]
mod replay_takeover;
#[path = "if275_read_ceiling_recovery_test/support.rs"]
mod support;

use core::{
  cell::Cell,
  error::Error,
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};
use std::{fs, rc::Rc};

use anydb_kv_shard::{CoverageRoster, READ_RESERVE_MS, ReaderRegReq, ShardErr, ShardLeaseClient};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::LeaseSpi;
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::{HlcTs, NodeId, ShardId};
use common::{FaultObjStore, GuardFault, make_mgr};
use support::{AutoPumpDriver, ceiling_of, floor_report, member, read_protection_reason};

#[hio::test]
async fn if275_in_flight_and_lost_guard_states_preserve_first_loss() -> Result<(), Box<dyn Error>> {
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store.clone());
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr(
    "if275-guard-state",
    NodeId(1),
    5_000,
    obj.clone(),
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing driver for node 1")?,
    },
  );

  // 1. Cancel a ceiling write while its receipt is pending.
  let shard = ShardId(2751);
  let key = ObjKey::parse("shard/2751/read.guard")?;
  let grant = client.acquire(shard).await?;
  let epoch = grant.epoch;
  let read = mgr.admit_read(shard, epoch, HlcTs::new(clock.get(), 1), clock.get())?;
  let durable_before = store.get(&key).await?;
  obj.arm_put_hang();
  {
    let mut pending = pin!(mgr.reserve_read(&read));
    poll_fn(|cx| {
      assert!(pending.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;
    assert!(mgr.read_guard_in_flight(shard, epoch));
    assert_eq!(mgr.unconfirmed_read_guard(shard, epoch), None);
  }
  obj.clear_faults();
  assert!(!mgr.read_guard_in_flight(shard, epoch));
  let loss = mgr
    .unconfirmed_read_guard(shard, epoch)
    .ok_or("cancelled ceiling write records first loss")?;
  assert!(loss.contains(&format!("shard={}", shard.0)), "{loss}");
  assert!(loss.contains(&format!("epoch={}", epoch.0)), "{loss}");
  assert!(loss.contains("phase=publish_ceiling"), "{loss}");
  assert!(
    loss.contains("cancelled while awaiting read guard receipt"),
    "{loss}"
  );
  assert_eq!(store.get(&key).await?, durable_before);
  let reason = read_protection_reason(
    mgr
      .reserve_read(&read)
      .await
      .err()
      .ok_or("expected unconfirmed ceiling error")?,
  )?;
  assert!(reason.contains("unconfirmed read ceiling"), "{reason}");
  assert!(reason.contains(&loss), "{reason}");
  assert_eq!(store.get(&key).await?, durable_before);
  let second_reason = read_protection_reason(
    mgr
      .reserve_read(&read)
      .await
      .err()
      .ok_or("expected second unconfirmed ceiling error")?,
  )?;
  assert!(second_reason.contains(&loss), "{second_reason}");
  assert_eq!(
    mgr.unconfirmed_read_guard(shard, epoch).as_deref(),
    Some(loss.as_str())
  );
  assert_eq!(store.get(&key).await?, durable_before);

  // 2. A lost reply on a ceiling write records the first loss and blocks blind rewrites.
  let lost_shard = ShardId(2752);
  let lost_key = ObjKey::parse("shard/2752/read.guard")?;
  let lost_grant = client.acquire(lost_shard).await?;
  let lost_epoch = lost_grant.epoch;
  let lost_ts = HlcTs::new(clock.get(), 2);
  let lost_read = mgr.admit_read(lost_shard, lost_epoch, lost_ts, clock.get())?;
  obj.guard_fault.set(Some(GuardFault::LostReply));
  let lost_err = mgr
    .reserve_read(&lost_read)
    .await
    .err()
    .ok_or("expected lost ceiling reply error")?;
  assert!(matches!(lost_err, ShardErr::ReadProtection { .. }));
  assert_eq!(obj.guard_fault.get(), None);
  let lost = mgr
    .unconfirmed_read_guard(lost_shard, lost_epoch)
    .ok_or("lost ceiling reply records first loss")?;
  assert!(lost.contains(&format!("shard={}", lost_shard.0)), "{lost}");
  assert!(lost.contains(&format!("epoch={}", lost_epoch.0)), "{lost}");
  assert!(lost.contains("phase=publish_ceiling"), "{lost}");
  assert!(lost.contains("lost guard reply"), "{lost}");
  assert_eq!(
    ceiling_of(&store.get(&lost_key).await?.data)?,
    HlcTs::new(lost_ts.physical_ms + READ_RESERVE_MS, 0)
  );
  let lost_written = store.get(&lost_key).await?;
  let lost_reason = read_protection_reason(
    mgr
      .reserve_read(&lost_read)
      .await
      .err()
      .ok_or("expected lost ceiling repeat error")?,
  )?;
  assert!(
    lost_reason.contains("unconfirmed read ceiling"),
    "{lost_reason}"
  );
  assert!(lost_reason.contains(&lost), "{lost_reason}");
  assert_eq!(store.get(&lost_key).await?, lost_written);
  assert_eq!(
    mgr
      .unconfirmed_read_guard(lost_shard, lost_epoch)
      .as_deref(),
    Some(lost.as_str())
  );

  // 3. Cancelling a floor advance records phase=publish_floor and blocks rewrites.
  let floor_shard = ShardId(2753);
  let floor_grant = client.acquire(floor_shard).await?;
  let floor_epoch = floor_grant.epoch;
  let m = member(1);
  mgr
    .set_coverage_roster(
      floor_shard,
      floor_epoch,
      CoverageRoster {
        coverage_ver: 1,
        member_li: vec![m],
      },
    )
    .await?;
  let reports = [floor_report(m, floor_epoch, 1, 500, clock.get())];
  obj.arm_put_hang();
  {
    let mut pending = pin!(mgr.advance_read_floor(floor_shard, floor_epoch, 1, &reports));
    poll_fn(|cx| {
      assert!(pending.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;
    assert!(mgr.read_guard_in_flight(floor_shard, floor_epoch));
    assert_eq!(mgr.unconfirmed_read_guard(floor_shard, floor_epoch), None);
  }
  obj.clear_faults();
  assert!(!mgr.read_guard_in_flight(floor_shard, floor_epoch));
  let floor_loss = mgr
    .unconfirmed_read_guard(floor_shard, floor_epoch)
    .ok_or("cancelled floor advance records first loss")?;
  assert!(
    floor_loss.contains(&format!("shard={}", floor_shard.0)),
    "{floor_loss}"
  );
  assert!(
    floor_loss.contains(&format!("epoch={}", floor_epoch.0)),
    "{floor_loss}"
  );
  assert!(floor_loss.contains("phase=publish_floor"), "{floor_loss}");
  assert!(
    floor_loss.contains("cancelled while awaiting read guard receipt"),
    "{floor_loss}"
  );
  let floor_reason = read_protection_reason(
    mgr
      .advance_read_floor(floor_shard, floor_epoch, 1, &reports)
      .await
      .err()
      .ok_or("expected cancelled floor advance error")?,
  )?;
  assert!(
    floor_reason.contains("unconfirmed read guard"),
    "{floor_reason}"
  );
  assert!(floor_reason.contains(&floor_loss), "{floor_reason}");
  assert_eq!(mgr.authorized_gc_floor(floor_shard, floor_epoch)?, None);
  assert_eq!(mgr.read_floor(floor_shard, floor_epoch)?, HlcTs::ZERO);
  let floor_reason2 = read_protection_reason(
    mgr
      .advance_read_floor(floor_shard, floor_epoch, 1, &reports)
      .await
      .err()
      .ok_or("expected second cancelled floor advance error")?,
  )?;
  assert!(floor_reason2.contains(&floor_loss), "{floor_reason2}");
  assert_eq!(
    mgr
      .unconfirmed_read_guard(floor_shard, floor_epoch)
      .as_deref(),
    Some(floor_loss.as_str())
  );

  // 4. A lost reply on a floor advance records phase=publish_floor and keeps first loss.
  let fail_shard = ShardId(2754);
  let fail_grant = client.acquire(fail_shard).await?;
  let fail_epoch = fail_grant.epoch;
  mgr
    .set_coverage_roster(
      fail_shard,
      fail_epoch,
      CoverageRoster {
        coverage_ver: 1,
        member_li: vec![m],
      },
    )
    .await?;
  let fail_reports = [floor_report(m, fail_epoch, 1, 600, clock.get())];
  obj.guard_fault.set(Some(GuardFault::LostReply));
  let fail_err = mgr
    .advance_read_floor(fail_shard, fail_epoch, 1, &fail_reports)
    .await
    .err()
    .ok_or("expected lost floor reply error")?;
  assert!(matches!(fail_err, ShardErr::ReadProtection { .. }));
  assert_eq!(obj.guard_fault.get(), None);
  let fail_loss = mgr
    .unconfirmed_read_guard(fail_shard, fail_epoch)
    .ok_or("lost floor reply records first loss")?;
  assert!(fail_loss.contains("phase=publish_floor"), "{fail_loss}");
  assert!(fail_loss.contains("lost guard reply"), "{fail_loss}");
  let fail_reason = read_protection_reason(
    mgr
      .advance_read_floor(fail_shard, fail_epoch, 1, &fail_reports)
      .await
      .err()
      .ok_or("expected lost floor repeat error")?,
  )?;
  assert!(
    fail_reason.contains("unconfirmed read guard"),
    "{fail_reason}"
  );
  assert!(fail_reason.contains(&fail_loss), "{fail_reason}");
  assert_eq!(mgr.authorized_gc_floor(fail_shard, fail_epoch)?, None);
  assert_eq!(
    mgr
      .unconfirmed_read_guard(fail_shard, fail_epoch)
      .as_deref(),
    Some(fail_loss.as_str())
  );

  let _ = fs::remove_dir_all(dir);
  Ok(())
}

#[hio::test]
async fn try_reserve_read_cached_hits_without_persistence() -> Result<(), Box<dyn Error>> {
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store.clone());
  let clock = Rc::new(Cell::new(1_000));
  let (dir, mgr) = make_mgr(
    "read-reserve-cached",
    NodeId(1),
    5_000,
    obj.clone(),
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing driver for node 1")?,
    },
  );

  let shard = ShardId(2755);
  let key = ObjKey::parse("shard/2755/read.guard")?;
  let grant = client.acquire(shard).await?;
  let epoch = grant.epoch;
  let initial_guard = store.get(&key).await?;

  // LATEST and ZERO reads are satisfied synchronously without persisting a ceiling.
  let latest = mgr.admit_read(shard, epoch, HlcTs::new(u64::MAX, u32::MAX), clock.get())?;
  assert!(mgr.try_reserve_read_cached(&latest)?);
  let zero = mgr.admit_read(shard, epoch, HlcTs::ZERO, clock.get())?;
  assert!(mgr.try_reserve_read_cached(&zero)?);
  assert_eq!(mgr.served_through(shard, epoch)?, HlcTs::ZERO);
  assert_eq!(store.get(&key).await?, initial_guard);

  // A fixed read above the empty ceiling misses the cache and leaves state unchanged.
  let ts1 = HlcTs::new(clock.get(), 5);
  let g1 = mgr.admit_read(shard, epoch, ts1, clock.get())?;
  assert!(!mgr.try_reserve_read_cached(&g1)?);
  assert_eq!(mgr.served_through(shard, epoch)?, HlcTs::ZERO);
  assert_eq!(store.get(&key).await?, initial_guard);

  // Async reserve_read persists [ts1, ts1 + READ_RESERVE_MS].
  mgr.reserve_read(&g1).await?;
  let ceiling = HlcTs::new(ts1.physical_ms + READ_RESERVE_MS, 0);
  let durable_after_g1 = store.get(&key).await?;
  assert_eq!(ceiling_of(&durable_after_g1.data)?, ceiling);
  assert_eq!(mgr.served_through(shard, epoch)?, ts1);

  // Subsequent reads within the reserved ceiling hit synchronously with zero object I/O.
  let ts2 = HlcTs::new(ts1.physical_ms + READ_RESERVE_MS - 1, 9);
  let g2 = mgr.admit_read(shard, epoch, ts2, clock.get())?;
  assert!(mgr.try_reserve_read_cached(&g2)?);
  assert_eq!(mgr.served_through(shard, epoch)?, ts2);

  let g_eq = mgr.admit_read(shard, epoch, ceiling, clock.get())?;
  assert!(mgr.try_reserve_read_cached(&g_eq)?);
  assert_eq!(mgr.served_through(shard, epoch)?, ceiling);

  // Earlier reads stay cached and never regress served_through.
  assert!(mgr.try_reserve_read_cached(&g1)?);
  assert_eq!(mgr.served_through(shard, epoch)?, ceiling);
  assert_eq!(store.get(&key).await?, durable_after_g1);

  // Reads beyond the reserved ceiling return Ok(false) until persisted via reserve_read.
  let beyond = HlcTs::new(ceiling.physical_ms, 1);
  let g_beyond = mgr.admit_read(shard, epoch, beyond, clock.get())?;
  assert!(!mgr.try_reserve_read_cached(&g_beyond)?);
  assert_eq!(mgr.served_through(shard, epoch)?, ceiling);
  assert_eq!(store.get(&key).await?, durable_after_g1);

  mgr.reserve_read(&g_beyond).await?;
  assert_eq!(mgr.served_through(shard, epoch)?, beyond);

  // Expired leases fail closed on the cached fast path as well.
  clock.set(grant.expire_ms.0);
  assert_eq!(
    mgr.try_reserve_read_cached(&g_beyond),
    Err(ShardErr::LeaseExpired(shard))
  );

  let _ = fs::remove_dir_all(dir);
  Ok(())
}

#[hio::test]
async fn in_flight_floor_publish_allows_readers_at_or_above_effective_floor()
-> Result<(), Box<dyn Error>> {
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store);
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr(
    "if275-inflight-floor-readers",
    NodeId(1),
    5_000,
    obj.clone(),
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing driver for node 1")?,
    },
  );
  let shard = ShardId(2756);
  let grant = client.acquire(shard).await?;
  let epoch = grant.epoch;
  let m = member(1);
  mgr
    .set_coverage_roster(
      shard,
      epoch,
      CoverageRoster {
        coverage_ver: 1,
        member_li: vec![m],
      },
    )
    .await?;

  let reader = mgr
    .register_reader(&ReaderRegReq {
      shard,
      epoch,
      member: m,
      reader_id: 1,
      read_ts: HlcTs::new(500, 0),
      ttl_ms: 2_000,
    })
    .await?;
  let mut stale = reader;
  stale.read_ts = HlcTs::new(100, 0);

  let reports = [floor_report(m, epoch, 1, 500, clock.get())];
  obj.arm_put_hang();
  {
    let mut pending = pin!(mgr.advance_read_floor(shard, epoch, 1, &reports));
    poll_fn(|cx| {
      assert!(pending.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;
    assert!(mgr.read_guard_in_flight(shard, epoch));
    mgr.validate_reader(&reader, clock.get())?;
    let guard = mgr.admit_registered_read(&reader, clock.get())?;
    drop(guard);
    assert!(matches!(
      mgr.validate_reader(&stale, clock.get()),
      Err(ShardErr::SnapshotTooOld { .. })
    ));
    assert!(matches!(
      mgr.admit_registered_read(&stale, clock.get()),
      Err(ShardErr::SnapshotTooOld { .. })
    ));
  }
  obj.clear_faults();
  assert!(!mgr.read_guard_in_flight(shard, epoch));
  for err in [
    mgr.validate_reader(&reader, clock.get()).err(),
    mgr.admit_registered_read(&reader, clock.get()).err(),
  ] {
    let reason = read_protection_reason(err.ok_or("expected lost floor error")?)?;
    assert!(reason.contains("unconfirmed read floor"), "{reason}");
  }

  let _ = fs::remove_dir_all(dir);
  Ok(())
}

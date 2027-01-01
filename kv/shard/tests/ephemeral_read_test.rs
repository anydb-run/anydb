//! Regression tests for bounded in-memory `try_reserve_ephemeral_read`
//! and durable fallback near lease expiry / across failover.

pub mod common;

use core::{
  cell::Cell,
  error::Error,
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};
use std::{fs, rc::Rc};

use anydb_kv_shard::{
  CoverageMember, CoverageRoster, MemberSafeReport, READ_RESERVE_MS, ShardErr, ShardLeaseClient,
};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverResult, LeaseSpi, ProposalTicket, Slot,
};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::{HlcTs, NodeId, ShardId};
use common::{FaultObjStore, GuardFault, make_mgr};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const MAX_DRIFT_MS: u64 = 500;

struct AutoPumpDriver {
  cluster: MemConsensusCluster,
  inner: MemConsensusDriver,
}

impl ConsensusDriver for AutoPumpDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let ticket = self.inner.propose(payload).await?;
    self.cluster.pump();
    Ok(ticket)
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.cluster.pump();
    self.inner.drain_events()
  }

  fn committed_slot(&self) -> Option<Slot> {
    self.inner.committed_slot()
  }

  async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
    self.inner.compact_through(through, state_byte).await
  }

  fn fence(&mut self) {
    self.inner.fence();
  }

  fn is_fenced(&self) -> bool {
    self.inner.is_fenced()
  }
}

#[hio::test]
async fn ephemeral_read_advances_served_without_persisting_read_guard() -> TestResult {
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store.clone());
  let clock = Rc::new(Cell::new(10_000_u64));
  let (dir, mgr) = make_mgr(
    "ephemeral-read-zero-put",
    NodeId(1),
    10_000,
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

  let shard = ShardId(2901);
  let key = ObjKey::parse("shard/2901/read.guard")?;
  let grant = client.acquire(shard).await?;
  let epoch = grant.epoch;
  let initial_guard = store.get(&key).await?;

  let m = CoverageMember {
    node_id: NodeId(1),
    core_id: 0,
    keyspace_id: 1,
  };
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

  // LATEST and ZERO reads never advance served_through or persist read.guard.
  {
    let latest = mgr.admit_read(shard, epoch, HlcTs::new(u64::MAX, u32::MAX), clock.get())?;
    assert!(mgr.try_reserve_ephemeral_read(&latest, MAX_DRIFT_MS)?);
    let zero = mgr.admit_read(shard, epoch, HlcTs::ZERO, clock.get())?;
    assert!(mgr.try_reserve_ephemeral_read(&zero, MAX_DRIFT_MS)?);
    assert_eq!(mgr.served_through(shard, epoch)?, HlcTs::ZERO);
    assert_eq!(store.get(&key).await?, initial_guard);
  }

  // Repeated ephemeral reads well past READ_RESERVE_MS keep read.guard untouched on ObjStore.
  let mut last_ts = HlcTs::ZERO;
  for step in 0..100_u64 {
    let now = 10_000 + step * 50;
    clock.set(now);
    let ts = HlcTs::new(now, 1);
    let guard = mgr.admit_read(shard, epoch, ts, now)?;
    assert!(mgr.try_reserve_ephemeral_read(&guard, MAX_DRIFT_MS)?);
    last_ts = ts;
  }
  assert_eq!(mgr.served_through(shard, epoch)?, last_ts);
  assert_eq!(store.get(&key).await?, initial_guard);

  // Older timestamps do not regress served_through.
  let older_ts = HlcTs::new(10_050, 0);
  let older_guard = mgr.admit_read(shard, epoch, older_ts, clock.get())?;
  assert!(mgr.try_reserve_ephemeral_read(&older_guard, MAX_DRIFT_MS)?);
  assert_eq!(mgr.served_through(shard, epoch)?, last_ts);

  // Active ephemeral guard pins local_pin_map so advance_read_floor clamps at older_ts.
  let report_ts = HlcTs::new(clock.get() + 100, 0);
  let reports = [MemberSafeReport {
    member: m,
    owner_epoch: epoch,
    coverage_ver: 1,
    oldest_active_ts: None,
    safe_upper_ts: report_ts,
    observed_at_ms: clock.get(),
    ttl_ms: 5_000,
  }];
  let clamped = mgr.advance_read_floor(shard, epoch, 1, &reports).await?;
  assert_eq!(clamped.floor, older_ts);

  // Dropping the active guard lets advance_read_floor advance to report_ts, and stale reads fail.
  drop(older_guard);
  let advanced = mgr.advance_read_floor(shard, epoch, 1, &reports).await?;
  assert_eq!(advanced.floor, report_ts);
  assert!(matches!(
    mgr.admit_read(shard, epoch, older_ts, clock.get()),
    Err(ShardErr::SnapshotTooOld { .. })
  ));

  // Durable reserve_read still persists a new ceiling above report_ts cleanly.
  let durable_ts = HlcTs::new(report_ts.physical_ms + READ_RESERVE_MS, 0);
  let durable_guard = mgr.admit_read(shard, epoch, durable_ts, clock.get())?;
  assert!(!mgr.try_reserve_read_cached(&durable_guard)?);
  mgr.reserve_read(&durable_guard).await?;
  assert_eq!(mgr.served_through(shard, epoch)?, durable_ts);

  let _ = fs::remove_dir_all(dir);
  Ok(())
}

#[hio::test]
async fn ephemeral_read_nonblocking_under_ceiling_and_fails_closed_on_loss_or_expiry() -> TestResult
{
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store.clone());
  let clock = Rc::new(Cell::new(1_000_u64));
  let (dir, mgr) = make_mgr(
    "ephemeral-read-bounds",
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

  // 1. Ephemeral read completes synchronously even when a durable ceiling put is in flight.
  let shard1 = ShardId(2902);
  let grant1 = client.acquire(shard1).await?;
  let ep1 = grant1.epoch;
  let g_durable = mgr.admit_read(shard1, ep1, HlcTs::new(clock.get(), 1), clock.get())?;
  obj.arm_put_hang();
  let g_eph = {
    let mut pending = pin!(mgr.reserve_read(&g_durable));
    poll_fn(|cx| {
      assert!(pending.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;

    let eph_ts = HlcTs::new(clock.get() + 50, 0);
    let g_eph = mgr.admit_read(shard1, ep1, eph_ts, clock.get())?;
    assert!(mgr.try_reserve_ephemeral_read(&g_eph, MAX_DRIFT_MS)?);
    assert_eq!(mgr.served_through(shard1, ep1)?, eph_ts);
    g_eph
  };

  // Cancelling the hung durable ceiling write poisons the epoch, and ephemeral reads fail closed.
  obj.clear_faults();
  assert!(matches!(
    mgr.try_reserve_ephemeral_read(&g_eph, MAX_DRIFT_MS),
    Err(ShardErr::ReadProtection { .. })
  ));

  // 2. Lost reply on durable ceiling also fails closed for subsequent ephemeral reads.
  let shard2 = ShardId(2903);
  let grant2 = client.acquire(shard2).await?;
  let ep2 = grant2.epoch;
  let g2 = mgr.admit_read(shard2, ep2, HlcTs::new(clock.get(), 2), clock.get())?;
  let g2_eph = mgr.admit_read(shard2, ep2, HlcTs::new(clock.get(), 3), clock.get())?;
  obj.guard_fault.set(Some(GuardFault::LostReply));
  assert!(matches!(
    mgr.reserve_read(&g2).await,
    Err(ShardErr::ReadProtection { .. })
  ));
  assert!(matches!(
    mgr.try_reserve_ephemeral_read(&g2_eph, MAX_DRIFT_MS),
    Err(ShardErr::ReadProtection { .. })
  ));

  // 3. Expired lease rejects ephemeral reads.
  let shard3 = ShardId(2904);
  let grant3 = client.acquire(shard3).await?;
  let g3 = mgr.admit_read(
    shard3,
    grant3.epoch,
    HlcTs::new(clock.get(), 1),
    clock.get(),
  )?;
  clock.set(grant3.expire_ms.0);
  assert_eq!(
    mgr.try_reserve_ephemeral_read(&g3, MAX_DRIFT_MS),
    Err(ShardErr::LeaseExpired(shard3))
  );

  // 4. Stale epoch returns Fenced.
  let shard4 = ShardId(2905);
  let grant4 = client.acquire(shard4).await?;
  let g4 = mgr.admit_read(
    shard4,
    grant4.epoch,
    HlcTs::new(clock.get(), 1),
    clock.get(),
  )?;
  let _ = mgr.drain_shard(shard4).await;
  assert!(matches!(
    mgr.try_reserve_ephemeral_read(&g4, MAX_DRIFT_MS),
    Err(ShardErr::ShardNotHeld(_)) | Err(ShardErr::Fenced { .. })
  ));
  let _ = fs::remove_dir_all(dir);
  Ok(())
}

#[hio::test]
async fn ephemeral_read_falls_back_near_expiry_and_inherits_across_takeover() -> TestResult {
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store.clone());
  let clock1 = Rc::new(Cell::new(20_000_u64));
  let (dir1, mgr1) = make_mgr(
    "ephemeral-takeover-n1",
    NodeId(1),
    5_000,
    obj.clone(),
    Rc::clone(&clock1),
  )
  .await;
  let clock2 = Rc::new(Cell::new(24_800_u64));
  let (dir2, mgr2) = make_mgr(
    "ephemeral-takeover-n2",
    NodeId(2),
    5_000,
    obj.clone(),
    Rc::clone(&clock2),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let driver = |id| -> Result<AutoPumpDriver, Box<dyn Error>> {
    Ok(AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(id))
        .ok_or_else(|| format!("missing driver for node {id}"))?,
    })
  };
  let mut c1 = ShardLeaseClient::new(Rc::clone(&mgr1), driver(1)?);
  let mut c2 = ShardLeaseClient::new(Rc::clone(&mgr2), driver(2)?);

  let shard = ShardId(2906);
  let key = ObjKey::parse("shard/2906/read.guard")?;
  let grant1 = c1.acquire(shard).await?;
  let initial_guard = store.get(&key).await?;
  let margin_ms = MAX_DRIFT_MS * 2 + 100;

  // 1. With remaining_ms = margin_ms + 300 (1400ms), a read at wall + 300ms exceeds
  // safe_wall_ceiling_ms (wall + 300ms) and must return Ok(false) without mutating state.
  let t_edge = grant1.expire_ms.0 - (margin_ms + 300);
  clock1.set(t_edge);
  let g_over_ceiling = mgr1.admit_read(shard, grant1.epoch, HlcTs::new(t_edge + 300, 0), t_edge)?;
  assert!(!mgr1.try_reserve_ephemeral_read(&g_over_ceiling, MAX_DRIFT_MS)?);
  assert_eq!(mgr1.served_through(shard, grant1.epoch)?, HlcTs::ZERO);
  assert_eq!(store.get(&key).await?, initial_guard);

  // Within the safe ceiling (wall + 250ms < wall + 300ms), ephemeral path succeeds.
  let g_within = mgr1.admit_read(shard, grant1.epoch, HlcTs::new(t_edge + 250, 0), t_edge)?;
  assert!(mgr1.try_reserve_ephemeral_read(&g_within, MAX_DRIFT_MS)?);
  assert_eq!(
    mgr1.served_through(shard, grant1.epoch)?,
    HlcTs::new(t_edge + 250, 0)
  );
  assert_eq!(store.get(&key).await?, initial_guard);

  // 2. Near lease expiry (remaining_ms = 100ms <= margin_ms), even a non-drifted read
  // returns Ok(false) and falls back to durable reserve_read before crash/takeover.
  let t_near = grant1.expire_ms.0 - 100;
  clock1.set(t_near);
  let drifted_ts = HlcTs::new(t_near + 500, 0);
  let g_near = mgr1.admit_read(shard, grant1.epoch, drifted_ts, t_near)?;
  assert!(!mgr1.try_reserve_ephemeral_read(&g_near, MAX_DRIFT_MS)?);
  mgr1.reserve_read(&g_near).await?;
  assert_eq!(mgr1.served_through(shard, grant1.epoch)?, drifted_ts);

  // Once durably covered by read.guard reserved, a read at <= reserved succeeds near expiry.
  let covered_ts = HlcTs::new(t_near + 450, 0);
  let g_covered = mgr1.admit_read(shard, grant1.epoch, covered_ts, t_near)?;
  assert!(mgr1.try_reserve_ephemeral_read(&g_covered, MAX_DRIFT_MS)?);

  // 3. Hand over to node 2 whose clock is still 500ms behind drifted_ts:
  // ReadWindow::inherit enforces served_through > drifted_ts.
  c1.revoke(grant1).await?;
  clock2.set(t_near);
  let grant2 = c2.acquire(shard).await?;
  assert!(grant2.epoch > grant1.epoch);
  assert!(mgr2.served_through(shard, grant2.epoch)? > drifted_ts);

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
  Ok(())
}

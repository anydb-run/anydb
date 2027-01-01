//! Regression tests for `GV5_01`: `try_reserve_ephemeral_read` must not mix a
//! stale per-tick cached monotonic clock with the fresh wall clock.

#[path = "common/dir.rs"]
mod common;

use core::error::Error;
use std::{fs, path::PathBuf, rc::Rc, thread::sleep as thread_sleep, time::Duration};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_shard::{HotCfg, ShardErr, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverResult, LeaseSpi, ProposalTicket, Slot,
};
use anydb_spi_type::{HlcTs, NodeId, ShardId};
use hio::{
  PlatDriver,
  buf::io_align,
  time::{reset_wall_clock, set_wall_clock_us, try_cached_now_ns, wall_clock_ms},
  try_current_driver, yield_now,
};
use hio_cache::RegionCfg;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const LEASE_TTL_MS: u64 = 800;
const MAX_DRIFT_MS: u64 = 200;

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

async fn make_live_clock_mgr(
  tag: &str,
  ttl_ms: u64,
  obj: MemObjStore,
) -> Result<(PathBuf, Rc<ShardMgr<MemObjStore, PlatDriver>>), Box<dyn Error>> {
  let dir = common::next_dir(tag);
  let driver = try_current_driver().ok_or("missing active hio driver")?;
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64)).await?;
  let cache = HybridCache::new(512 * 1024, disk);
  let mgr = Rc::new(ShardMgr::new(
    NodeId(1),
    ttl_ms,
    obj,
    cache,
    HotCfg::default(),
  )?);
  Ok((dir, mgr))
}

async fn sync_past_sample_turn() -> TestResult {
  // Align right after the 1/64 reclaim sample turn so subsequent timer-free
  // yields mark `time_stale` without refreshing `try_cached_now_ns()`.
  let base_ns = try_cached_now_ns().ok_or("missing cached clock")?;
  for _ in 0..128 {
    thread_sleep(Duration::from_micros(50));
    yield_now().await;
    let cur_ns = try_cached_now_ns().ok_or("missing cached clock")?;
    if cur_ns > base_ns {
      return Ok(());
    }
  }
  Err("cached monotonic clock did not refresh within sample stride".into())
}

#[hio::test]
async fn ephemeral_read_uses_fresh_monotonic_clock_not_stale_cache() -> TestResult {
  set_wall_clock_us(10_000_000_000);
  let obj = MemObjStore::new();
  let (dir, mgr) = make_live_clock_mgr("gv5-01-ephemeral-clock", LEASE_TTL_MS, obj).await?;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing consensus driver")?,
    },
  );

  // 1. Real remaining lifetime shrinks below margin_ms while cached_now_ms stays stale:
  //    ephemeral admission must return Ok(false) rather than inflating lease_wall_end_ms.
  let shard1 = ShardId(5101);
  sync_past_sample_turn().await?;
  let grant1 = client.acquire(shard1).await?;
  let cached_at_acq1_ms = try_cached_now_ns().ok_or("missing cached clock")? / 1_000_000;
  let wall_at_acq1_ms = wall_clock_ms();
  let read_ts1 = HlcTs::new(wall_at_acq1_ms + 400, 0);
  let guard1 = mgr.admit_read(shard1, grant1.epoch, read_ts1, cached_at_acq1_ms)?;

  thread_sleep(Duration::from_millis(350));
  yield_now().await;

  let cached_before_check1_ms = try_cached_now_ns().ok_or("missing cached clock")? / 1_000_000;
  assert!(
    cached_before_check1_ms < cached_at_acq1_ms + 100,
    "expected cached_now_ms to stay stale across timer-free yield (before={cached_before_check1_ms}, acq={cached_at_acq1_ms})"
  );
  assert_eq!(
    mgr.try_reserve_ephemeral_read(&guard1, MAX_DRIFT_MS),
    Ok(false)
  );
  assert_eq!(mgr.served_through(shard1, grant1.epoch)?, HlcTs::ZERO);

  // 2. Lease expires while cached_now_ms is still behind grant2.expire_ms:
  //    ephemeral admission must fail closed with ShardErr::LeaseExpired(shard2).
  let shard2 = ShardId(5102);
  sync_past_sample_turn().await?;
  let grant2 = client.acquire(shard2).await?;
  let cached_at_acq2_ms = try_cached_now_ns().ok_or("missing cached clock")? / 1_000_000;
  let wall_at_acq2_ms = wall_clock_ms();
  let guard2 = mgr.admit_read(
    shard2,
    grant2.epoch,
    HlcTs::new(wall_at_acq2_ms + 10, 0),
    cached_at_acq2_ms,
  )?;

  thread_sleep(Duration::from_millis(850));
  yield_now().await;

  let cached_before_check2_ms = try_cached_now_ns().ok_or("missing cached clock")? / 1_000_000;
  assert!(
    cached_before_check2_ms < grant2.expire_ms.0,
    "expected cached_now_ms ({cached_before_check2_ms}) to lag behind expire_ms ({})",
    grant2.expire_ms.0
  );
  assert_eq!(
    mgr.try_reserve_ephemeral_read(&guard2, MAX_DRIFT_MS),
    Err(ShardErr::LeaseExpired(shard2))
  );

  reset_wall_clock();
  let _ = fs::remove_dir_all(dir);
  Ok(())
}

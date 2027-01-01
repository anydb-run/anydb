//! Regression tests for SY1_34 bounding shared WAL segment cache across 100 shards per core.

use core::cell::Cell;
use std::{
  env,
  error::Error,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::WalOp;
use anydb_kv_lsm::DurabilityMode;
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverResult, LeaseSpi, ProposalTicket, Slot,
};
use anydb_spi_type::{NodeId, ShardId};
use hio::buf::io_align;
use hio_cache::RegionCfg;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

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

fn next_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-sy1-34-mgr-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

#[hio::test]
async fn sy1_34_100_shards_share_core_wal_cache_budget_without_linear_blowup() -> TestResult {
  let dir = next_dir("100shards");
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let obj = MemObjStore::new();
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64)).await?;
  let cache = HybridCache::new(512 * 1024, disk);
  let clock_ms = Rc::new(Cell::new(1_000));

  // Core DRAM budget = 1 MiB -> shared WAL segment cache cap = 1 MiB / 8 = 128 KiB (not 100 * 16 MiB).
  let core_dram_budget = 1024 * 1024;
  let mgr = Rc::new(
    ShardMgr::new(NodeId(1), 60_000, obj, cache, HotCfg::default())?
      .with_clock_ms(clock_ms)
      .with_wal_cache_budget(core_dram_budget),
  );
  assert_eq!(mgr.wal_cache_stats().max_bytes, 128 * 1024);

  let cluster = MemConsensusCluster::new(&[NodeId(1)]);
  let mut lease_cli = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing node 1 consensus driver")?,
    },
  )
  .with_quorum_timeout(Duration::from_millis(80));

  // Open 100 shards on this single core and persist + read > 400 KiB of incompressible sealed WAL segments.
  for sid in 1_u64..=100 {
    let payload: Vec<u8> = (0..4096_usize)
      .map(|j| {
        let mut x =
          (sid.wrapping_mul(0x9E37_79B9_7F4A_7C15)) ^ (j as u64).wrapping_mul(0xBF58_476D);
        x ^= x >> 17;
        x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
        (x >> 24) as u8
      })
      .collect();
    let shard = ShardId(sid);
    let _grant = lease_cli.acquire(shard).await?;
    let eng = mgr.engine(shard, 1_000)?;
    eng
      .write_batch(
        vec![WalOp::put(format!("s{sid}:k1").into_bytes(), payload)],
        Some(DurabilityMode::SyncWal),
      )
      .await?;
    let meta = eng.list_wal_window_meta().await?;
    for (first_seq, obj_key) in meta.sealed_seg_li.iter() {
      let _ = eng
        .read_wal_segment(*first_seq, obj_key)
        .await?
        .ok_or("missing sealed WAL segment")?;
    }
    assert_eq!(eng.wal_cache_stats().max_bytes, 128 * 1024);
  }

  let stats = mgr.wal_cache_stats();
  assert!(
    stats.used_bytes <= 128 * 1024,
    "shared WAL cache exceeded 128 KiB core cap: {} bytes",
    stats.used_bytes
  );
  assert!(
    stats.evict_cnt > 0,
    "expected shared WAL cache eviction across 100 shards, got 0"
  );

  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

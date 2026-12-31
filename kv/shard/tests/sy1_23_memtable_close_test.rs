//! Regression tests for SY1_23 configurable MemTable limits and closing stale LsmEngine on drain/revoke.

use core::cell::Cell;
use std::{
  env,
  error::Error,
  fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::{MIN_BLOCK_SIZE, WalOp};
use anydb_kv_lsm::{DEFAULT_MEMTABLE_MAX_BYTE, DurabilityMode, LsmErr};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, LeaseSpi, ProposalTicket, Slot,
};
use anydb_spi_type::{NodeId, ShardId};
use hio::{PlatDriver, buf::io_align};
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
  let dir = env::temp_dir().join(format!("anydb-sy1-23-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

async fn make_mgr(
  dir: &Path,
  node: NodeId,
  obj: MemObjStore,
  clock_ms: Rc<Cell<u64>>,
  custom_limits: Option<(usize, usize)>,
) -> TestResult<Rc<ShardMgr<MemObjStore, PlatDriver>>> {
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let disk = open_region_cache(driver, RegionCfg::new(dir, 2, 4 * io_align() as u64)).await?;
  let cache = HybridCache::new(512 * 1024, disk);
  let mut mgr = ShardMgr::new(node, 1_000, obj, cache, HotCfg::default())?.with_clock_ms(clock_ms);
  if let Some((mem_bytes, blk_bytes)) = custom_limits {
    mgr = mgr.with_lsm_limits(mem_bytes, blk_bytes);
  }
  Ok(Rc::new(mgr))
}

#[hio::test]
async fn sy1_23_default_memtable_threshold_and_with_lsm_limits() -> TestResult {
  let obj = MemObjStore::new();
  let clock_ms = Rc::new(Cell::new(100));
  let dir_def = next_dir("def");
  let mgr_def = make_mgr(&dir_def, NodeId(1), obj.clone(), Rc::clone(&clock_ms), None).await?;

  // Default threshold must match object-store-aligned 16 MiB, not hardcoded 256 KiB.
  assert_eq!(mgr_def.lsm_limits().0, DEFAULT_MEMTABLE_MAX_BYTE);
  assert_ne!(mgr_def.lsm_limits().0, 256 * 1024);

  let dir_cfg = next_dir("cfg");
  let custom_mem = 1024 * 1024;
  let mgr = make_mgr(
    &dir_cfg,
    NodeId(1),
    obj,
    clock_ms,
    Some((custom_mem, MIN_BLOCK_SIZE)),
  )
  .await?;
  assert_eq!(mgr.lsm_limits(), (custom_mem, MIN_BLOCK_SIZE));

  let cluster = MemConsensusCluster::new(&[NodeId(1)]);
  let mut cli = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing node 1 consensus driver")?,
    },
  )
  .with_quorum_timeout(Duration::from_millis(80));

  let shard = ShardId(23);
  let _grant = cli.acquire(shard).await?;
  let eng = mgr.engine(shard, 100)?;

  // Write > 320 KiB (above old 256 KiB cap, below configured 1 MiB cap): zero frozen MemTables or L0 SSTs.
  let val = vec![b'a'; 1024];
  for i in 0_u32..320 {
    eng
      .put(format!("k:{i:04}").into_bytes(), val.clone())
      .await?;
  }
  assert_eq!(eng.async_loss_window().frozen_layers, 0);
  assert!(eng.manifest_snapshot().sst_li.is_empty());

  // Pushing past 1 MiB freezes at least one immutable MemTable layer.
  for i in 320_u32..1_200 {
    eng
      .put(format!("k:{i:04}").into_bytes(), val.clone())
      .await?;
  }
  assert!(eng.async_loss_window().frozen_layers >= 1);

  mgr.drain_shard(shard).await?;
  let _ = fs::remove_dir_all(&dir_def);
  let _ = fs::remove_dir_all(&dir_cfg);
  Ok(())
}

#[hio::test]
async fn sy1_23_drain_revoke_and_stale_close_engine_and_clear_bg_wal_handle() -> TestResult {
  let obj = MemObjStore::new();
  let clock_ms = Rc::new(Cell::new(100));
  let dir1 = next_dir("n1");
  let dir2 = next_dir("n2");
  let mgr1 = make_mgr(&dir1, NodeId(1), obj.clone(), Rc::clone(&clock_ms), None).await?;
  let mgr2 = make_mgr(&dir2, NodeId(2), obj, Rc::clone(&clock_ms), None).await?;

  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut c1 = ShardLeaseClient::new(
    Rc::clone(&mgr1),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing node 1 consensus driver")?,
    },
  )
  .with_quorum_timeout(Duration::from_millis(80));
  let mut c2 = ShardLeaseClient::new(
    Rc::clone(&mgr2),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(2))
        .ok_or("missing node 2 consensus driver")?,
    },
  )
  .with_quorum_timeout(Duration::from_millis(80));

  // 1. `drain_shard` closes the engine and waits/clears `bg_wal_handle`.
  let s_drain = ShardId(24);
  let _g1 = c1.acquire(s_drain).await?;
  let stale_drain = mgr1.engine(s_drain, 100)?;
  let val = vec![b'x'; 2048];
  for i in 0_u32..40 {
    stale_drain
      .put(format!("d:{i:04}").into_bytes(), val.clone())
      .await?;
  }
  mgr1.drain_shard(s_drain).await?;
  assert!(stale_drain.is_closed());
  assert!(!stale_drain.has_bg_wal_handle());
  assert_eq!(
    stale_drain.put(b"after".to_vec(), b"v".to_vec()).await,
    Err(LsmErr::Closed)
  );
  assert_eq!(
    stale_drain
      .write_batch(
        vec![WalOp::put(b"after2".to_vec(), b"v".to_vec())],
        Some(DurabilityMode::SyncWal)
      )
      .await,
    Err(LsmErr::Closed)
  );

  // 2. `remove_held_if_revoked` marks the engine closed and aborts/clears `bg_wal_handle`.
  let s_rev = ShardId(25);
  let g_rev = c1.acquire(s_rev).await?;
  let stale_rev = mgr1.engine(s_rev, 100)?;
  for i in 0_u32..40 {
    stale_rev
      .put(format!("r:{i:04}").into_bytes(), val.clone())
      .await?;
  }
  mgr1.remove_held_if_revoked(s_rev, g_rev.epoch);
  assert!(stale_rev.is_closed());
  assert!(!stale_rev.has_bg_wal_handle());
  assert_eq!(
    stale_rev.put(b"after_rev".to_vec(), b"v".to_vec()).await,
    Err(LsmErr::Closed)
  );
  assert_eq!(
    stale_rev
      .write_batch(
        vec![WalOp::put(b"after_rev2".to_vec(), b"v".to_vec())],
        Some(DurabilityMode::SyncWal)
      )
      .await,
    Err(LsmErr::Closed)
  );

  // 3. Stale epoch eviction via `remove_held_if_stale` during `renew` closes the old handle immediately.
  let s_stale = ShardId(26);
  let g_old = c1.acquire(s_stale).await?;
  let stale_old = mgr1.engine(s_stale, 100)?;
  stale_old.put(b"before".to_vec(), b"1".to_vec()).await?;
  let _ = c2.authoritative_view(s_stale)?;
  clock_ms.set(1_500);
  let g_new = c2.acquire(s_stale).await?;
  assert!(g_new.epoch > g_old.epoch);
  let renew_res = c1.renew(g_old).await;
  assert!(matches!(
    renew_res,
    Err(DriverErr::StaleEpoch { .. } | DriverErr::LeaseExpired)
  ));
  assert!(stale_old.is_closed());
  assert!(!stale_old.has_bg_wal_handle());
  assert_eq!(
    stale_old.put(b"after_stale".to_vec(), b"v".to_vec()).await,
    Err(LsmErr::Closed)
  );
  assert_eq!(
    stale_old
      .write_batch(
        vec![WalOp::put(b"after_stale2".to_vec(), b"v".to_vec())],
        Some(DurabilityMode::SyncWal)
      )
      .await,
    Err(LsmErr::Closed)
  );

  let _ = fs::remove_dir_all(&dir1);
  let _ = fs::remove_dir_all(&dir2);
  Ok(())
}

//! ST1_15: live held-shard backup span collection across independent storage shards.

use core::{cell::Cell, error::Error};
use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_shard::{HotCfg, ShardErr, ShardLeaseClient, ShardMgr};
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

async fn make_mgr(
  tag: &str,
  node: NodeId,
  obj: MemObjStore,
  clock_ms: Rc<Cell<u64>>,
) -> TestResult<(PathBuf, Rc<ShardMgr<MemObjStore, hio::PlatDriver>>)> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-shard-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().ok_or("active hio driver")?;
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64)).await?;
  let cache = HybridCache::new(512 * 1024, disk);
  let mgr =
    Rc::new(ShardMgr::new(node, 1_000, obj, cache, HotCfg::default())?.with_clock_ms(clock_ms));
  Ok((dir, mgr))
}

#[hio::test]
async fn st1_15_shard_backup_span_li_covers_all_held_shards_in_order() -> TestResult {
  let obj = MemObjStore::new();
  let clock_ms = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr("st1_15", NodeId(1), obj, Rc::clone(&clock_ms)).await?;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut lease_client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing consensus driver")?,
    },
  )
  .with_quorum_timeout(Duration::from_millis(80));

  let shard_a = ShardId(7);
  let shard_b = ShardId(3);
  let grant_a = lease_client.acquire(shard_a).await?;
  let grant_b = lease_client.acquire(shard_b).await?;
  assert_eq!(grant_a.owner, NodeId(1));
  assert_eq!(grant_b.owner, NodeId(1));

  for (shard, key) in [(shard_a, b"a".as_slice()), (shard_b, b"b".as_slice())] {
    let engine = mgr.engine(shard, 200)?;
    engine.put(key.to_vec(), b"v".to_vec()).await?;
    let _ = engine.flush_wal().await?;
    let _ = engine.flush().await?;
  }

  // Unix wall-clock milliseconds (1.77e12) must not be compared against monotonic lease.expire_ms (~1080).
  const WALL_NOW_MS: u64 = 1_770_000_000_000;
  let single_span = mgr.backup_span_meta(shard_a, WALL_NOW_MS).await?;
  assert_eq!(single_span.shard_id, shard_a.0);
  assert_eq!(single_span.created_wall_ms, WALL_NOW_MS);

  let span_li = mgr.backup_span_li(WALL_NOW_MS).await?;
  assert_eq!(
    span_li.iter().map(|span| span.shard_id).collect::<Vec<_>>(),
    vec![3, 7]
  );
  for span in &span_li {
    assert_eq!(span.epoch, 1);
    assert!(!span.sst_obj_li.is_empty());
    assert_eq!(span.wal_flushed_seq, 1);
    assert_eq!(span.wal_retained_min_seq, 1);
    assert_eq!(span.wal_replay_start_seq, 2);
    assert_eq!(span.created_wall_ms, WALL_NOW_MS);
  }

  // A missing shard rejects the whole snapshot instead of returning a partial view.
  let err = mgr
    .backup_span_meta(ShardId(99), WALL_NOW_MS)
    .await
    .err()
    .ok_or("absent shard must fail closed")?;
  assert_eq!(err, ShardErr::ShardNotHeld(ShardId(99)));

  // A drained shard is removed from the live backup set.
  mgr.drain_shard(shard_a).await?;
  let after = mgr.backup_span_li(WALL_NOW_MS).await?;
  assert_eq!(
    after.iter().map(|span| span.shard_id).collect::<Vec<_>>(),
    vec![3]
  );

  // An expired monotonic lease rejects the whole snapshot even with a smaller wall clock argument.
  clock_ms.set(grant_b.expire_ms.0 + 1);
  let err = mgr
    .backup_span_li(50)
    .await
    .err()
    .ok_or("expired lease must fail closed")?;
  assert!(
    matches!(err, ShardErr::LeaseExpired(_)),
    "unexpected {err:?}"
  );

  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

//! Regression tests for LR2_29: LATEST public scan cursors must never cache
//! unconsumed rows across pages or substitute `limit = 0` validation for fresh reads.

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/net.rs"]
mod net;
#[path = "support/roster.rs"]
mod roster;
#[path = "support/shard.rs"]
mod shard;

use core::cell::Cell;
use std::{error::Error, fs, path::PathBuf, rc::Rc, time::Duration};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KvCoverageMember, KvLocalStore, KvRpcClient, KvRpcErr, KvTxnCommitReq,
  KvTxnPrepareItem, KvTxnPrepareReq, ShardKvStore,
};
use anydb_kv_shard::ShardLeaseClient;
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{KeyRange, KvPair, WriteCond, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::PlatDriver;
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use roster::install_test_roster;
use shard::make_shard_mgr;

const SHARD_CNT: u32 = 2;
const PAGE_LIMIT: usize = 2;
const READER_TTL_MS: u64 = 30_000;
const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);

type Store = ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>;

struct TestEnv {
  dir: PathBuf,
  now: Rc<Cell<u64>>,
  clock: Rc<HlcClock<SharedWallClock>>,
  epochs: [Epoch; 2],
  store: Store,
  client: Rc<KvRpcClient<PlatDriver, Store>>,
}

impl TestEnv {
  fn coord(&self) -> ClusterTxnCoord<PlatDriver, Store, SharedWallClock> {
    ClusterTxnCoord::new(
      Rc::clone(&self.client),
      Rc::clone(&self.clock),
      Rc::clone(&self.now),
    )
    .with_coverage_member(KvCoverageMember {
      node_id: 1,
      core_id: 0,
      keyspace_id: 0,
    })
  }
}

impl Drop for TestEnv {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

async fn setup_two_shard_env(tag: &str) -> Result<TestEnv, Box<dyn Error>> {
  let dir = next_test_dir(tag);
  let obj = MemObjStore::new();
  let now = Rc::new(Cell::new(10_000));
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1)]);
  let mgr = make_shard_mgr(&dir, 1, obj, Rc::clone(&now)).await;
  let mut lease = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing consensus driver")?,
      cluster,
    },
  );

  let mut epochs = [Epoch(0); 2];
  for (sid, slot) in epochs.iter_mut().enumerate() {
    let shard = ShardId(sid as u64);
    let grant = lease.acquire(shard).await?;
    install_test_roster(&mgr, shard, grant.epoch, &[1]).await;
    *slot = grant.epoch;
  }

  let mut topo = TopoView::default();
  let owner_id = NodeId(1);
  topo.join_member(
    owner_id,
    1,
    single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?,
    NodeRoleMask::DATA,
    DeadlineMs(1),
  )?;
  topo.activate_member(owner_id, 1, NodeRoleMask::DATA, DeadlineMs(2))?;
  for (sid, &epoch) in epochs.iter().enumerate() {
    let shard = ShardId(sid as u64);
    let owner = OwnerOverride {
      owner: owner_id,
      epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    };
    let ver = topo.ver();
    topo.set_prefix_override_at_ver(format!("p{sid}/").into_bytes(), shard, owner, ver)?;
  }

  let store = ShardKvStore::with_clock(mgr, Rc::clone(&clock), Rc::clone(&now));
  let client = Rc::new(KvRpcClient::new(
    ClusterRouter::new(owner_id, SHARD_CNT, topo)?,
    store.clone(),
    Duration::from_secs(2),
    2,
  ));
  assert_eq!(client.scan_targets(b"", b"", now.get())?.len(), 2);

  Ok(TestEnv {
    dir,
    now,
    clock,
    epochs,
    store,
    client,
  })
}

async fn seed_rows(env: &TestEnv) -> Result<(), Box<dyn Error>> {
  let now_ms = env.now.get();
  env
    .client
    .put(b"p0/a".to_vec(), b"va".to_vec(), now_ms)
    .await?;
  env
    .client
    .put(b"p0/b".to_vec(), b"vb".to_vec(), now_ms)
    .await?;
  env
    .client
    .put(b"p1/c".to_vec(), b"v1".to_vec(), now_ms)
    .await?;
  env
    .client
    .put(b"p1/d".to_vec(), b"v1".to_vec(), now_ms)
    .await?;
  Ok(())
}

async fn mutate_shard1_between_pages(env: &TestEnv) -> Result<(), Box<dyn Error>> {
  let now_ms = env.now.get();
  env
    .client
    .put(b"p1/c".to_vec(), b"v2".to_vec(), now_ms)
    .await?;
  env.client.delete(b"p1/d".to_vec(), now_ms).await?;
  env
    .client
    .put(b"p1/c0".to_vec(), b"new".to_vec(), now_ms)
    .await?;
  Ok(())
}

fn pairs(items: &[KvPair]) -> Vec<(&[u8], &[u8])> {
  items
    .iter()
    .map(|p| (p.key.as_slice(), p.val.as_slice()))
    .collect()
}

fn make_prepare_req(
  shard: ShardId,
  epoch: Epoch,
  txn_id: u64,
  start_ts: HlcTs,
  primary_key: &[u8],
  item: KvTxnPrepareItem,
) -> KvTxnPrepareReq {
  KvTxnPrepareReq {
    shard_id: shard.0,
    epoch: Some(epoch.0),
    txn_id,
    start_ms: start_ts.physical_ms,
    start_log: start_ts.logical,
    primary_key: primary_key.to_vec(),
    is_primary: primary_key == item.key.as_slice(),
    lock_ttl_ms: 60_000,
    item_li: vec![item],
  }
}

#[hio::test]
async fn lr2_29_latest_cursors_observe_concurrent_mutations_on_page_two()
-> Result<(), Box<dyn Error>> {
  for case in ["coord_scan", "coord_keys", "reader_scan", "reader_keys"] {
    let env = setup_two_shard_env(&format!("lr2-29-{case}")).await?;
    seed_rows(&env).await?;
    let coord = env.coord();
    let range = KeyRange::forward(Vec::new(), Vec::new(), PAGE_LIMIT);
    let key_only = case.ends_with("keys");
    let expected_page2: Vec<(&[u8], &[u8])> = if key_only {
      vec![(b"p1/c", b""), (b"p1/c0", b"")]
    } else {
      vec![(b"p1/c", b"v2"), (b"p1/c0", b"new")]
    };
    let expected_page1: Vec<(&[u8], &[u8])> = if key_only {
      vec![(b"p0/a", b""), (b"p0/b", b"")]
    } else {
      vec![(b"p0/a", b"va"), (b"p0/b", b"vb")]
    };

    if case.starts_with("coord_") {
      let mut cursor = if key_only {
        coord.scan_keys_cursor(range, LATEST, None)?
      } else {
        coord.scan_cursor(range, LATEST, None)?
      };
      let (p1, more1) = cursor.next_page().await?;
      assert!(more1, "{case}: page 1 should have more");
      assert_eq!(pairs(&p1), expected_page1, "{case}: page 1 mismatch");
      mutate_shard1_between_pages(&env).await?;
      let (p2, more2) = cursor.next_page().await?;
      assert_eq!(pairs(&p2), expected_page2, "{case}: page 2 mismatch");
      assert!(!more2, "{case}: page 2 should exhaust after deleting p1/d");
    } else {
      let mut reader = coord.open_reader(LATEST, READER_TTL_MS)?;
      {
        let mut cursor = if key_only {
          reader.scan_keys_cursor(range, None)?
        } else {
          reader.scan_cursor(range, None)?
        };
        let (p1, more1) = cursor.next_page().await?;
        assert!(more1, "{case}: page 1 should have more");
        assert_eq!(pairs(&p1), expected_page1, "{case}: page 1 mismatch");
        mutate_shard1_between_pages(&env).await?;
        let (p2, more2) = cursor.next_page().await?;
        assert_eq!(pairs(&p2), expected_page2, "{case}: page 2 mismatch");
        assert!(!more2, "{case}: page 2 should exhaust after deleting p1/d");
      }
      reader.release().await?;
    }
  }
  Ok(())
}

#[hio::test]
async fn lr2_29_latest_cursor_detects_pending_2pc_intent_on_page_two() -> Result<(), Box<dyn Error>>
{
  let env = setup_two_shard_env("lr2-29-pending-intent").await?;
  seed_rows(&env).await?;
  let coord = env.coord();
  let mut cursor = coord.scan_cursor(
    KeyRange::forward(Vec::new(), Vec::new(), PAGE_LIMIT),
    LATEST,
    None,
  )?;
  let (p1, more1) = cursor.next_page().await?;
  assert!(more1);
  assert_eq!(
    pairs(&p1).as_slice(),
    &[
      (b"p0/a".as_slice(), b"va".as_slice()),
      (b"p0/b".as_slice(), b"vb".as_slice()),
    ]
  );

  // Write an unexpired pending primary intent on p1/c in shard 1 before page 2.
  let start_ts = env.clock.now()?;
  let req = make_prepare_req(
    ShardId(1),
    env.epochs[1],
    101,
    start_ts,
    b"p1/c",
    KvTxnPrepareItem::from_parts(
      b"p1/c".to_vec(),
      WriteOp::Put(b"v_pending".to_vec()),
      WriteCond::None,
      0,
      start_ts,
    ),
  );
  env
    .store
    .txn_prepare(ShardId(1), Some(env.epochs[1]), req)
    .await?;

  assert_eq!(cursor.next_page().await.unwrap_err(), KvRpcErr::KeyLocked);
  Ok(())
}

#[hio::test]
async fn lr2_29_latest_cursor_resolves_committed_2pc_intent_on_page_two()
-> Result<(), Box<dyn Error>> {
  let env = setup_two_shard_env("lr2-29-committed-intent").await?;
  seed_rows(&env).await?;
  let coord = env.coord();
  let mut cursor = coord.scan_cursor(
    KeyRange::forward(Vec::new(), Vec::new(), PAGE_LIMIT),
    LATEST,
    None,
  )?;
  let (p1, more1) = cursor.next_page().await?;
  assert!(more1);
  assert_eq!(
    pairs(&p1).as_slice(),
    &[
      (b"p0/a".as_slice(), b"va".as_slice()),
      (b"p0/b".as_slice(), b"vb".as_slice()),
    ]
  );

  // Prepare primary on shard 0 (sorting before page 1) and secondary intent on shard 1 for p1/c.
  let start_ts = env.clock.now()?;
  let primary_key = b"p0/0_pri";
  let pri_req = make_prepare_req(
    ShardId(0),
    env.epochs[0],
    202,
    start_ts,
    primary_key,
    KvTxnPrepareItem::from_parts(
      primary_key.to_vec(),
      WriteOp::Put(b"pri".to_vec()),
      WriteCond::None,
      0,
      start_ts,
    ),
  );
  let sec_req = make_prepare_req(
    ShardId(1),
    env.epochs[1],
    202,
    start_ts,
    primary_key,
    KvTxnPrepareItem::from_parts(
      b"p1/c".to_vec(),
      WriteOp::Put(b"v_committed".to_vec()),
      WriteCond::None,
      0,
      start_ts,
    ),
  );
  env
    .store
    .txn_prepare(ShardId(0), Some(env.epochs[0]), pri_req)
    .await?;
  env
    .store
    .txn_prepare(ShardId(1), Some(env.epochs[1]), sec_req)
    .await?;
  let commit_ts = env.clock.now()?;
  env
    .store
    .txn_commit(
      ShardId(0),
      Some(env.epochs[0]),
      KvTxnCommitReq {
        shard_id: 0,
        epoch: Some(env.epochs[0].0),
        txn_id: 202,
        start_ms: start_ts.physical_ms,
        start_log: start_ts.logical,
        commit_ms: commit_ts.physical_ms,
        commit_log: commit_ts.logical,
      },
    )
    .await?;

  let (p2, more2) = cursor.next_page().await?;
  assert!(!more2);
  assert_eq!(
    pairs(&p2).as_slice(),
    &[
      (b"p1/c".as_slice(), b"v_committed".as_slice()),
      (b"p1/d".as_slice(), b"v1".as_slice()),
    ]
  );
  Ok(())
}

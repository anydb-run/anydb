//! Regression tests for `ST1_14`: `ShardKvStore::txn_get` preserves `UserKeyPrefix` point
//! filter hints on both intent+latest and historical-version lookups without missing co-located
//! 2PC intents.

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/lease_get.rs"]
mod lease_get;
#[path = "support/roster.rs"]
mod roster;
#[path = "support/shard.rs"]
mod shard;

use core::{cell::Cell, error::Error, future::Future};
use std::{fs, path::PathBuf, rc::Rc};

use anydb_kv_format::{FilterKeyDomain, WalOp};
use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvLocalStore, KvRpcErr, KvTxnCommitReq, KvTxnGetReq, KvTxnPrepareItem,
  KvTxnPrepareReq, KvTxnScanReq, ShardKvStore, TXN_GET_LOCKED, TXN_GET_OK,
};
use anydb_kv_shard::ShardLeaseClient;
use anydb_kv_txn::{
  decode_intent_key, decode_intent_record, decode_mvcc_key, decode_mvcc_val, encode_user_end,
  encode_user_prefix,
};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::LeaseSpi;
use anydb_spi_kv::{WriteCond, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hlc_clock::{HlcClock, HlcTs};
use lease_get::leased_txn_get;
use roster::install_test_roster;
use shard::make_shard_mgr;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
const SHARD: ShardId = ShardId(0);

struct TxnGetProbe<'a> {
  key: &'a [u8],
  read_ms: u64,
  exp_state: u8,
  exp_found: bool,
  exp_val: &'a [u8],
}

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Clone)]
struct CountingObj {
  inner: MemObjStore,
  range_reads: Rc<Cell<usize>>,
  non_tail_reads: Rc<Cell<usize>>,
}

impl CountingObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      range_reads: Rc::new(Cell::new(0)),
      non_tail_reads: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.range_reads.set(0);
    self.non_tail_reads.set(0);
  }
}

impl ObjStreamStore for CountingObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for CountingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_reads.set(self.range_reads.get() + 1);
    let obj_len = self.inner.head(key).await?.size_byte;
    if range.off.saturating_add(u64::from(range.len)) < obj_len {
      self.non_tail_reads.set(self.non_tail_reads.get() + 1);
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

fn prepare_req(epoch: Epoch, txn_id: u64, start: HlcTs, key: &[u8], val: &[u8]) -> KvTxnPrepareReq {
  KvTxnPrepareReq {
    shard_id: SHARD.0,
    epoch: Some(epoch.0),
    txn_id,
    start_ms: start.physical_ms,
    start_log: start.logical,
    primary_key: key.to_vec(),
    is_primary: true,
    lock_ttl_ms: 5_000,
    item_li: vec![KvTxnPrepareItem::from_parts(
      key.to_vec(),
      WriteOp::Put(val.to_vec()),
      WriteCond::None,
      0,
      start,
    )],
  }
}

fn mvcc_filler(user_key: &[u8], ts: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&(!ts).to_be_bytes());
  out.extend_from_slice(&(!0_u32).to_be_bytes());
  out.push(0x01);
  out
}

async fn flush_padded_sst(
  engine: &anydb_kv_lsm::LsmEngine<CountingObj, hio::PlatDriver>,
  sst_tag: u32,
) -> TestResult {
  let mut ops = Vec::with_capacity(202);
  ops.push(WalOp::put(mvcc_filler(b"0_anchor", 1), b"lo".to_vec()));
  for j in 0..200_u32 {
    let uk = format!("pad_{sst_tag:02}_{j:03}");
    ops.push(WalOp::put(
      mvcc_filler(uk.as_bytes(), 100 + u64::from(j)),
      b"pad".to_vec(),
    ));
  }
  ops.push(WalOp::put(mvcc_filler(b"z_anchor", 1), b"hi".to_vec()));
  engine.write_batch(ops, None).await?;
  let _ = engine.flush().await?;
  Ok(())
}

async fn scan_baseline(
  engine: &anydb_kv_lsm::LsmEngine<CountingObj, hio::PlatDriver>,
  key: &[u8],
  read_ts: HlcTs,
) -> TestResult<(u8, bool, Vec<u8>)> {
  let rows = engine
    .scan(&encode_user_prefix(key), &encode_user_end(key), false, 64)
    .await?;
  for (raw_k, raw_v) in rows {
    if decode_intent_key(&raw_k).as_deref() == Some(key) {
      let intent = decode_intent_record(&raw_v)?;
      if intent.start_ts <= read_ts {
        return Ok((TXN_GET_LOCKED, false, Vec::new()));
      }
      continue;
    }
    if let Some((uk, ver_ts)) = decode_mvcc_key(&raw_k)
      && uk == key
      && ver_ts <= read_ts
    {
      return match decode_mvcc_val(&raw_v) {
        Some(Some(val)) => Ok((TXN_GET_OK, true, val.to_vec())),
        Some(None) => Ok((TXN_GET_OK, false, Vec::new())),
        None => Err("corrupt mvcc val".into()),
      };
    }
  }
  Ok((TXN_GET_OK, false, Vec::new()))
}

struct CommitEntry<'a> {
  txn_id: u64,
  start_ms: u64,
  commit_ms: u64,
  key: &'a [u8],
  val: &'a [u8],
}

async fn commit_one(
  store: &ShardKvStore<CountingObj, hio::PlatDriver, SharedWallClock>,
  epoch: Epoch,
  entry: CommitEntry<'_>,
) -> TestResult {
  let CommitEntry {
    txn_id,
    start_ms,
    commit_ms,
    key,
    val,
  } = entry;
  let start = HlcTs::new(start_ms, 0);
  store
    .txn_prepare(
      SHARD,
      Some(epoch),
      prepare_req(epoch, txn_id, start, key, val),
    )
    .await?;
  store
    .txn_commit(
      SHARD,
      Some(epoch),
      KvTxnCommitReq {
        shard_id: SHARD.0,
        epoch: Some(epoch.0),
        txn_id,
        start_ms,
        start_log: 0,
        commit_ms,
        commit_log: 0,
      },
    )
    .await?;
  Ok(())
}

#[hio::test]
async fn st1_14_txn_get_preserves_point_hints_and_matches_unfiltered_scan() -> TestResult {
  let dir = TempDir(next_test_dir("st1-14-txn-get"));
  let now = Rc::new(Cell::new(10_000));
  let obj = CountingObj::new();
  let mgr = make_shard_mgr(&dir.0, 1, obj.clone(), Rc::clone(&now)).await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut lease = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).ok_or("missing node 1")?,
    },
  );
  let grant = lease.acquire(SHARD).await?;
  install_test_roster(&mgr, SHARD, grant.epoch, &[1]).await;
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&clock), Rc::clone(&now));
  let engine = mgr.engine_live(SHARD)?;
  assert_eq!(engine.key_domain(), FilterKeyDomain::UserKeyPrefix);

  commit_one(
    &store,
    grant.epoch,
    CommitEntry {
      txn_id: 1,
      start_ms: 10_050,
      commit_ms: 10_100,
      key: b"a",
      val: b"va_100",
    },
  )
  .await?;
  flush_padded_sst(&engine, 1).await?;

  commit_one(
    &store,
    grant.epoch,
    CommitEntry {
      txn_id: 2,
      start_ms: 10_250,
      commit_ms: 10_300,
      key: b"a",
      val: b"va_300",
    },
  )
  .await?;
  flush_padded_sst(&engine, 2).await?;

  commit_one(
    &store,
    grant.epoch,
    CommitEntry {
      txn_id: 3,
      start_ms: 10_150,
      commit_ms: 10_200,
      key: b"a\0",
      val: b"va0_200",
    },
  )
  .await?;
  commit_one(
    &store,
    grant.epoch,
    CommitEntry {
      txn_id: 4,
      start_ms: 10_170,
      commit_ms: 10_220,
      key: b"ab",
      val: b"vab_220",
    },
  )
  .await?;
  flush_padded_sst(&engine, 3).await?;

  store
    .txn_prepare(
      SHARD,
      Some(grant.epoch),
      prepare_req(grant.epoch, 5, HlcTs::new(10_350, 0), b"a", b"va_pending"),
    )
    .await?;
  store
    .txn_prepare(
      SHARD,
      Some(grant.epoch),
      prepare_req(
        grant.epoch,
        6,
        HlcTs::new(10_400, 0),
        b"a\0",
        b"va0_pending",
      ),
    )
    .await?;
  flush_padded_sst(&engine, 4).await?;

  for sst_tag in 5..=8 {
    flush_padded_sst(&engine, sst_tag).await?;
  }

  let probe_li: &[TxnGetProbe<'_>] = &[
    // Skip intent@10_350 and newer mvcc@10_300, falling back via get_latest_by_prefix to va_100.
    TxnGetProbe {
      key: b"a",
      read_ms: 10_150,
      exp_state: TXN_GET_OK,
      exp_found: true,
      exp_val: b"va_100",
    },
    // Intent@10_350 <= read_ts blocks read even with same-prefix keys across 8 overlapping SSTs.
    TxnGetProbe {
      key: b"a",
      read_ms: 10_360,
      exp_state: TXN_GET_LOCKED,
      exp_found: false,
      exp_val: b"",
    },
    // Prefix neighbor b"a\0" is isolated: skips intent@10_400 at 10_250 and locks at 10_450.
    TxnGetProbe {
      key: b"a\0",
      read_ms: 10_250,
      exp_state: TXN_GET_OK,
      exp_found: true,
      exp_val: b"va0_200",
    },
    TxnGetProbe {
      key: b"a\0",
      read_ms: 10_450,
      exp_state: TXN_GET_LOCKED,
      exp_found: false,
      exp_val: b"",
    },
    // Prefix neighbor b"ab" resolves independently.
    TxnGetProbe {
      key: b"ab",
      read_ms: 10_450,
      exp_state: TXN_GET_OK,
      exp_found: true,
      exp_val: b"vab_220",
    },
  ];

  for probe in probe_li {
    let resp = leased_txn_get(
      &store,
      SHARD,
      grant.epoch,
      probe.key,
      HlcTs::new(probe.read_ms, 0),
    )
    .await?;
    assert_eq!(
      (resp.state, resp.found, resp.val.as_slice()),
      (probe.exp_state, probe.exp_found, probe.exp_val)
    );
    let baseline = scan_baseline(&engine, probe.key, HlcTs::new(probe.read_ms, 0)).await?;
    assert_eq!((resp.state, resp.found, resp.val), baseline);
  }

  // Unleased historical reads fail closed because no reader lease protects the snapshot.
  assert_eq!(
    store
      .txn_get(
        SHARD,
        Some(grant.epoch),
        KvTxnGetReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: SHARD.0,
          epoch: Some(grant.epoch.0),
          key: b"a".to_vec(),
          read_ms: 10_150,
          read_log: 0,
        },
      )
      .await,
    Err(KvRpcErr::SnapshotTooOld)
  );
  assert_eq!(
    store
      .txn_scan(
        SHARD,
        Some(grant.epoch),
        KvTxnScanReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: SHARD.0,
          epoch: Some(grant.epoch.0),
          start: b"a".to_vec(),
          end: b"b".to_vec(),
          reverse: false,
          key_only: false,
          limit: 4,
          read_ms: 10_150,
          read_log: 0,
        },
      )
      .await,
    Err(KvRpcErr::SnapshotTooOld)
  );

  // Absent point lookup across all 8 overlapping SSTs must prune at the point filter without
  // issuing non-tail data/index reads, and zero backend reads after tail warmup.
  let miss_ts = HlcTs::new(10_450, 0);
  obj.reset();
  let miss1 = leased_txn_get(&store, SHARD, grant.epoch, b"a_missing", miss_ts).await?;
  assert_eq!((miss1.state, miss1.found), (TXN_GET_OK, false));
  assert_eq!(obj.non_tail_reads.get(), 0);

  obj.reset();
  let miss2 = leased_txn_get(&store, SHARD, grant.epoch, b"a_missing", miss_ts).await?;
  assert_eq!((miss2.state, miss2.found), (TXN_GET_OK, false));
  assert_eq!(obj.range_reads.get(), 0);
  Ok(())
}

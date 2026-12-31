//! Prefix-related user keys must remain disjoint across snapshots, pages and epoch changes.

#[path = "support/t04_env.rs"]
mod t04_env;

use std::{error::Error, fs};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::{DEFAULT_BLOCK_SIZE, EntryKind, FilterKeyDomain, SstBuilder, SstMeta};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::{
  LsmKvStore, PrepareItem, PrepareReq, encode_user_end, encode_user_prefix,
  participant_commit_with_gate, participant_prepare_with_gate, scan_shard_mvcc_page,
};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KeyRange, KvErr, KvStore, KvTxn, WriteCond, WriteOp};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::Epoch;
use hio::buf::io_align;
use hio_cache::RegionCfg;
use hlc_clock::{HlcClock, HlcTs};
use t04_env::{next_dir, open_lsm};

type Store = LsmKvStore<MemObjStore, MockWallClock, hio::PlatDriver>;
type TestResult = Result<(), Box<dyn Error>>;
const KEY: [&[u8]; 3] = [b"a", b"a\0", b"a\x01"];

async fn check_snapshot(store: &Store, ts: HlcTs, first: u8) -> TestResult {
  let shard = store.shard(0).ok_or("missing shard")?;
  let val = [first, 2, 3];
  for (key, v) in KEY.into_iter().zip(val) {
    assert_eq!(store.get(key, Some(ts), None).await?, Some(vec![v]));
  }
  for reverse in [false, true] {
    let mut range = KeyRange::forward(b"a", b"a\x02", 1);
    range.reverse = reverse;
    for n in 0..KEY.len() {
      let i = if reverse { KEY.len() - 1 - n } else { n };
      let row = store.scan(&range, Some(ts), None).await?;
      assert_eq!(row.len(), 1);
      assert_eq!(row[0].key, KEY[i]);
      assert_eq!(row[0].val, [val[i]]);
      let (page, more) =
        scan_shard_mvcc_page(shard, &range.start, &range.end, ts, reverse, 1).await?;
      assert_eq!(page, [(KEY[i].to_vec(), vec![val[i]])]);
      assert_eq!(more, n + 1 < KEY.len());
      if reverse {
        range.end = KEY[i].to_vec();
      } else {
        range.start = KEY[i].to_vec();
        range.start.push(0);
      }
    }
    assert!(store.scan(&range, Some(ts), None).await?.is_empty());
  }
  Ok(())
}

#[hio::test]
async fn ur7_01_prefix_condition_snapshot_and_reopen() -> TestResult {
  let dir = next_dir("ur7-01");
  let obj = MemObjStore::new();
  let engine = open_lsm(&dir, 0, 1, obj.clone()).await;
  let clock = HlcClock::new(MockWallClock::new(10_000), 500)?;
  let store = LsmKvStore::new(clock, vec![engine.clone()], 1)?;
  let fence = [store.shard_fence(KEY[0])?];
  let mut snapshot = HlcTs::ZERO;
  for (key, v) in KEY.into_iter().zip([1, 2, 3]) {
    let mut txn = store.begin(None).await?;
    txn.put_cond(key.to_vec(), vec![v], WriteCond::IfAbsent)?;
    snapshot = txn.commit(&fence, None).await?.commit_ts;
  }
  check_snapshot(&store, snapshot, 1).await?;

  let mut dup = store.begin(None).await?;
  dup.put_cond(KEY[0].to_vec(), vec![0], WriteCond::IfAbsent)?;
  assert_eq!(dup.commit(&fence, None).await, Err(KvErr::AlreadyExists));
  let mut stale = store.begin(None).await?;
  let mut latest = snapshot;
  // Overfill the internal 16-row window before the version visible to the old snapshot.
  for v in 4..=24 {
    let mut txn = store.begin(None).await?;
    txn.put_cond(KEY[0].to_vec(), vec![v], WriteCond::IfPresent)?;
    latest = txn.commit(&fence, None).await?.commit_ts;
  }
  assert_eq!(stale.get(KEY[0], None).await?, Some(vec![1]));
  stale.put(KEY[0].to_vec(), vec![0])?;
  assert_eq!(stale.commit(&fence, None).await, Err(KvErr::Conflict));
  let versions = engine
    .scan(
      &encode_user_prefix(KEY[0]),
      &encode_user_end(KEY[0]),
      false,
      64,
    )
    .await?;
  assert_eq!(versions.len(), 22, "failed writes must not create versions");
  check_snapshot(&store, snapshot, 1).await?;
  check_snapshot(&store, latest, 24).await?;
  engine.flush().await?;
  check_snapshot(&store, snapshot, 1).await?;

  // Compaction under `UserKeyPrefix` preserves all versions across `a`, `a\0`, `a\x01`.
  let hot = engine
    .manifest_snapshot()
    .sst_li
    .last()
    .cloned()
    .ok_or("missing flushed sst")?;
  let rows = engine.scan(b"", b"", false, 128).await?;
  let mut builder = SstBuilder::new(DEFAULT_BLOCK_SIZE)
    .with_key_domain(engine.key_domain())
    .with_level(2)?;
  for (raw_k, raw_v) in &rows {
    builder.push(raw_k, EntryKind::Put, raw_v)?;
  }
  let built = builder.finish()?;
  let cold = SstMeta::new(
    hot.sst_id + 1,
    2,
    built.min_key,
    built.max_key,
    built.bytes.len() as u64,
    built.entry_cnt,
    engine.key_domain(),
  );
  obj
    .put(
      &ObjKey::parse(&cold.sst_obj_key(0))?,
      &built.bytes,
      PutCond::fence("shard:0", Epoch(1)),
    )
    .await?;
  engine.publish_compaction(&[hot.sst_id], vec![cold]).await?;
  check_snapshot(&store, snapshot, 1).await?;
  check_snapshot(&store, latest, 24).await?;

  engine.close().await?;
  drop(store);
  let reopened = open_lsm(&dir, 0, 2, obj).await;
  assert_eq!(reopened.key_domain(), FilterKeyDomain::UserKeyPrefix);
  let clock = HlcClock::new(MockWallClock::new(10_100), 500)?;
  let p_clock = HlcClock::new(MockWallClock::new(10_200), 500)?;
  let store = LsmKvStore::new(clock, vec![reopened.clone()], 2)?;
  check_snapshot(&store, snapshot, 1).await?;
  check_snapshot(&store, latest, 24).await?;

  // Local single-commit and 2PC prewrite reject `IfAbsent` and stale `start_ts` after compaction/reopen.
  let sc_start = p_clock.now()?;
  let sc_commit = p_clock.now()?;
  let single_dup = PrepareReq::single_commit_with_gate(
    &reopened,
    &p_clock,
    sc_start,
    sc_commit,
    vec![PrepareItem {
      key: KEY[0].to_vec(),
      op: WriteOp::Put(vec![0]),
      cond: WriteCond::IfAbsent,
      txn_source: 0,
      conflict_ts: latest,
    }],
    store.key_gates(),
  )
  .await;
  assert_eq!(single_dup, Err(KvErr::AlreadyExists));

  let mk_prep = |txn_id, start_ts, cond, val| PrepareReq {
    txn_id,
    start_ts,
    primary_key: KEY[0].to_vec(),
    is_primary: true,
    lock_ttl_ms: 5_000,
    item_li: vec![PrepareItem {
      key: KEY[0].to_vec(),
      op: WriteOp::Put(vec![val]),
      cond,
      txn_source: 0,
      conflict_ts: start_ts,
    }],
  };
  assert_eq!(
    participant_prepare_with_gate(
      &reopened,
      &p_clock,
      mk_prep(801, p_clock.now()?, WriteCond::IfAbsent, 0),
      store.key_gates()
    )
    .await,
    Err(KvErr::AlreadyExists)
  );
  assert_eq!(
    participant_prepare_with_gate(
      &reopened,
      &p_clock,
      mk_prep(802, snapshot, WriteCond::None, 0),
      store.key_gates()
    )
    .await,
    Err(KvErr::Conflict)
  );
  let prep_ts = p_clock.now()?;
  participant_prepare_with_gate(
    &reopened,
    &p_clock,
    mk_prep(803, prep_ts, WriteCond::IfPresent, 25),
    store.key_gates(),
  )
  .await?;
  let final_ts = participant_commit_with_gate(
    &reopened,
    &p_clock,
    803,
    prep_ts,
    p_clock.now()?,
    store.key_gates(),
  )
  .await?
  .commit_ts;
  check_snapshot(&store, snapshot, 1).await?;
  check_snapshot(&store, final_ts, 25).await?;

  reopened.close().await?;
  fs::remove_dir_all(dir)?;
  Ok(())
}

#[hio::test]
async fn ur7_01_reject_mixed_physical_order_at_assembly() -> TestResult {
  let dir = next_dir("ur7-01-mixed");
  let obj = MemObjStore::new();
  let mvcc = open_lsm(&dir, 0, 1, obj.clone()).await;
  let driver = hio::try_current_driver().ok_or("missing hio driver")?;
  let disk = open_region_cache(
    driver,
    RegionCfg::new(
      dir.join("plain"),
      2,
      (4 * io_align() as u64).max(256 * 1024),
    ),
  )
  .await?;
  let cache = HybridCache::new(512 * 1024, disk);
  let plain = LsmEngine::open(LsmCfg::new(1, Epoch(1)), obj, cache).await?;
  let clock = HlcClock::new(MockWallClock::new(10_000), 500)?;
  assert!(matches!(
    LsmKvStore::new(clock, vec![mvcc, plain], 1),
    Err(KvErr::Internal(_))
  ));
  fs::remove_dir_all(dir)?;
  Ok(())
}

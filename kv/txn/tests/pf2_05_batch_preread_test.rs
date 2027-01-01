#[path = "support/t04_env.rs"]
mod t04_env;

use core::{cell::RefCell, error::Error, future::Future};
use std::{fs, io, rc::Rc};

use anydb_kv_txn::{
  KeyGateMgr, NamespaceUsageDelta, PrepareItem, PrepareReq, SingleCommitSpec, TxnDecision,
  UnlockGateReq, participant_abort_with_gate, participant_commit_with_gate_metered,
  participant_prepare_with_gate, participant_unlock_with_gate_metered,
};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KeyVersion, KvErr, WriteCond, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use hlc_clock::{HlcClock, HlcTs};
use t04_env::{next_dir, open_lsm};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type CheckedLog = Vec<(Vec<u8>, WriteOp, Option<Vec<u8>>)>;

#[derive(Default)]
struct FaultState {
  fail_sst_range_read: bool,
  sst_range_reads: usize,
}

#[derive(Clone)]
struct FaultObjStore {
  inner: MemObjStore,
  state: Rc<RefCell<FaultState>>,
}

impl FaultObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      state: Rc::new(RefCell::new(FaultState::default())),
    }
  }

  fn set_fail_sst_range_read(&self, fail: bool) {
    self.state.borrow_mut().fail_sst_range_read = fail;
  }

  fn sst_range_reads(&self) -> usize {
    self.state.borrow().sst_range_reads
  }
}

impl ObjStreamStore for FaultObjStore {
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

impl ObjStore for FaultObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if key.as_str().contains("/sst/") {
      let mut st = self.state.borrow_mut();
      st.sst_range_reads += 1;
      if st.fail_sst_range_read {
        return Err(ObjErr::Io(Box::new(io::Error::other(
          "injected sst range_read error",
        ))));
      }
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(
    &self,
    scope: &str,
    epoch: anydb_spi_type::Epoch,
  ) -> ObjResult<anydb_spi_type::Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn put_item(key: &[u8], val: &[u8], cond: WriteCond, conflict_ts: HlcTs) -> PrepareItem {
  PrepareItem {
    key: key.to_vec(),
    op: WriteOp::Put(val.to_vec()),
    cond,
    txn_source: 0,
    conflict_ts,
  }
}

fn del_item(key: &[u8], cond: WriteCond, conflict_ts: HlcTs) -> PrepareItem {
  PrepareItem {
    key: key.to_vec(),
    op: WriteOp::Delete,
    cond,
    txn_source: 0,
    conflict_ts,
  }
}

fn prep_req(
  txn_id: u64,
  start_ts: HlcTs,
  primary_key: &[u8],
  is_primary: bool,
  item_li: Vec<PrepareItem>,
) -> PrepareReq {
  PrepareReq {
    txn_id,
    start_ts,
    primary_key: primary_key.to_vec(),
    is_primary,
    lock_ttl_ms: 5_000,
    item_li,
  }
}

async fn seed_mixed_versions<O: ObjStore + ObjStreamStore + Clone + 'static>(
  eng: &anydb_kv_lsm::LsmEngine<O, hio::PlatDriver>,
  clock: &HlcClock<MockWallClock>,
  gates: &KeyGateMgr,
) -> TestResult<(HlcTs, HlcTs)> {
  let s1 = clock.now()?;
  let c1 = clock.now()?;
  PrepareReq::single_commit_with_gate(
    eng,
    clock,
    s1,
    c1,
    vec![
      put_item(b"a", b"a_v1", WriteCond::None, s1),
      put_item(b"a\0", b"az_v1", WriteCond::None, s1),
      put_item(b"a\x01", b"ax_v1", WriteCond::None, s1),
      put_item(b"t:live", b"tl_v1", WriteCond::None, s1),
      put_item(b"t:tomb", b"tt_v1", WriteCond::None, s1),
      put_item(b"o:keep", b"ok_v1", WriteCond::None, s1),
      put_item(b"z:raw", b"zr_v1", WriteCond::None, s1),
    ],
    gates,
  )
  .await?;
  let s2 = clock.now()?;
  let c2 = clock.now()?;
  PrepareReq::single_commit_with_gate(
    eng,
    clock,
    s2,
    c2,
    vec![
      put_item(b"a", b"a_v2", WriteCond::None, s2),
      del_item(b"a\0", WriteCond::None, s2),
      del_item(b"t:tomb", WriteCond::None, s2),
    ],
    gates,
  )
  .await?;
  eng.flush().await?;

  let s3 = clock.now()?;
  let c3 = clock.now()?;
  PrepareReq::single_commit_with_gate(
    eng,
    clock,
    s3,
    c3,
    vec![
      put_item(b"a\x01", b"ax_v2", WriteCond::None, s3),
      put_item(b"t:live", b"tl_v2", WriteCond::None, s3),
      put_item(b"m:mem", b"mm_v1", WriteCond::None, s3),
    ],
    gates,
  )
  .await?;
  Ok((c2, c3))
}

async fn run_single_commits_observed(
  eng: &anydb_kv_lsm::LsmEngine<MemObjStore, hio::PlatDriver>,
  clock: &HlcClock<MockWallClock>,
  gates: &KeyGateMgr,
  items: Vec<PrepareItem>,
  log: &mut CheckedLog,
) -> KvErr {
  for it in items {
    let s = match clock.now() {
      Ok(ts) => ts,
      Err(err) => return KvErr::Internal(err.to_string().into()),
    };
    let c = match clock.now() {
      Ok(ts) => ts,
      Err(err) => return KvErr::Internal(err.to_string().into()),
    };
    let res = PrepareReq::single_commit_with_guard_and_observer(
      eng,
      clock,
      gates,
      SingleCommitSpec {
        start_ts: s,
        commit_ts: c,
        item_li: vec![it],
      },
      |_| Ok(()),
      |k, op, prev| {
        log.push((k.to_vec(), op.clone(), prev.map(<[u8]>::to_vec)));
      },
    )
    .await;
    if let Err(err) = res {
      return err;
    }
  }
  KvErr::Internal(Box::from("expected error"))
}

#[hio::test]
async fn pf2_05_single_commit_batch_preread_parity() -> TestResult {
  let dir = next_dir("pf2-05-single-commit");
  let obj_s = MemObjStore::new();
  let obj_b = MemObjStore::new();
  let eng_s = open_lsm(&dir.join("s"), 0, 1, obj_s).await;
  let eng_b = open_lsm(&dir.join("b"), 0, 1, obj_b).await;
  let clk_s = HlcClock::new(MockWallClock::new(10_000), 500)?;
  let clk_b = HlcClock::new(MockWallClock::new(10_000), 500)?;
  let gate_s = KeyGateMgr::new();
  let gate_b = KeyGateMgr::new();

  let (c2_s, c3_s) = seed_mixed_versions(&eng_s, &clk_s, &gate_s).await?;
  let (c2_b, c3_b) = seed_mixed_versions(&eng_b, &clk_b, &gate_b).await?;
  assert_eq!((c2_s, c3_s), (c2_b, c3_b));

  // Pre-seed a foreign intent on `t:locked` in both engines.
  let lock_ts = clk_s.now()?;
  assert_eq!(clk_b.now()?, lock_ts);
  let lock_req = |ts| {
    prep_req(
      901,
      ts,
      b"t:locked",
      true,
      vec![put_item(b"t:locked", b"locked", WriteCond::None, ts)],
    )
  };
  participant_prepare_with_gate(&eng_s, &clk_s, lock_req(lock_ts), &gate_s).await?;
  participant_prepare_with_gate(&eng_b, &clk_b, lock_req(lock_ts), &gate_b).await?;

  // 1. Multi-key commit covering empty key, prefix keys, tombstone, SST overwrite, MemTable overwrite,
  //    and absent keys in unsorted input order; compare observed prior values with single-key commits.
  let now_ts = clk_s.now()?;
  assert_eq!(clk_b.now()?, now_ts);
  let batch_items = vec![
    put_item(
      b"t:live",
      b"tl_v3",
      WriteCond::IfVersion(KeyVersion::from_hlc(c3_b)),
      now_ts,
    ),
    put_item(b"", b"empty_v1", WriteCond::IfAbsent, now_ts),
    put_item(b"a\0", b"az_v2", WriteCond::IfAbsent, now_ts),
    del_item(b"t:tomb", WriteCond::None, now_ts),
    del_item(b"o:keep", WriteCond::IfPresent, now_ts),
    put_item(b"a\x01", b"ax_v3", WriteCond::IfPresent, now_ts),
    put_item(b"z:absent", b"za_v1", WriteCond::IfAbsent, now_ts),
  ];

  // Single-key path runs items in sorted key order to match single_commit observer ordering.
  let mut sorted_items = batch_items.clone();
  sorted_items.sort_by(|a, b| a.key.cmp(&b.key));
  let mut single_log: CheckedLog = Vec::new();
  for it in sorted_items {
    let s = clk_s.now()?;
    let c = clk_s.now()?;
    PrepareReq::single_commit_with_guard_and_observer(
      &eng_s,
      &clk_s,
      &gate_s,
      SingleCommitSpec {
        start_ts: s,
        commit_ts: c,
        item_li: vec![it],
      },
      |_| Ok(()),
      |k, op, prev| {
        single_log.push((k.to_vec(), op.clone(), prev.map(<[u8]>::to_vec)));
      },
    )
    .await?;
  }

  let mut batch_log: CheckedLog = Vec::new();
  let b_start = clk_b.now()?;
  let b_commit = clk_b.now()?;
  PrepareReq::single_commit_with_guard_and_observer(
    &eng_b,
    &clk_b,
    &gate_b,
    SingleCommitSpec {
      start_ts: b_start,
      commit_ts: b_commit,
      item_li: batch_items,
    },
    |_| Ok(()),
    |k, op, prev| {
      batch_log.push((k.to_vec(), op.clone(), prev.map(<[u8]>::to_vec)));
    },
  )
  .await?;
  assert_eq!(batch_log, single_log);

  // 2. Verify error parity on IfAbsent, IfPresent, IfVersion, stale conflict_ts, and KeyLocked.
  let sync_ts = || -> TestResult<HlcTs> {
    let ts = clk_s.now()?.max(clk_b.now()?);
    let _ = clk_s.observe(ts)?;
    let _ = clk_b.observe(ts)?;
    Ok(ts)
  };
  let ts1 = sync_ts()?;
  let ts2 = sync_ts()?;
  let ts3 = sync_ts()?;
  let ts4 = sync_ts()?;
  let ts5 = sync_ts()?;
  let err_cases: Vec<(bool, Vec<PrepareItem>, KvErr)> = vec![
    (
      false,
      vec![
        put_item(b"", b"x", WriteCond::IfAbsent, ts1),
        put_item(b"z:new", b"y", WriteCond::None, ts1),
      ],
      KvErr::AlreadyExists,
    ),
    (
      true,
      vec![
        put_item(b"a", b"x", WriteCond::None, ts2),
        put_item(b"t:tomb", b"y", WriteCond::IfPresent, ts2),
      ],
      KvErr::KeyNotFound,
    ),
    (
      true,
      vec![
        put_item(b"a", b"x", WriteCond::None, ts3),
        put_item(
          b"a\x01",
          b"y",
          WriteCond::IfVersion(KeyVersion::from_hlc(c2_b)),
          ts3,
        ),
      ],
      KvErr::VersionMismatch,
    ),
    (
      false,
      vec![
        put_item(b"z:new2", b"x", WriteCond::None, ts4),
        put_item(b"m:mem", b"y", WriteCond::None, c2_b),
      ],
      KvErr::Conflict,
    ),
    (
      true,
      vec![
        put_item(b"a", b"x", WriteCond::None, ts5),
        put_item(b"t:locked", b"y", WriteCond::None, ts5),
      ],
      KvErr::KeyLocked,
    ),
  ];

  for (sync_before_case, mut case_items, expected_err) in err_cases {
    if sync_before_case {
      let fresh = sync_ts()?;
      for it in &mut case_items {
        it.conflict_ts = fresh;
      }
    }
    let mut s_err_log = Vec::new();
    let s_err =
      run_single_commits_observed(&eng_s, &clk_s, &gate_s, case_items.clone(), &mut s_err_log)
        .await;
    let b_s = clk_b.now()?;
    let b_c = clk_b.now()?;
    let b_res = PrepareReq::single_commit_with_guard_and_observer(
      &eng_b,
      &clk_b,
      &gate_b,
      SingleCommitSpec {
        start_ts: b_s,
        commit_ts: b_c,
        item_li: case_items,
      },
      |_| Ok(()),
      |_, _, _| {},
    )
    .await;
    assert_eq!(s_err, expected_err);
    assert_eq!(b_res, Err(expected_err));
  }

  participant_abort_with_gate(&eng_s, 901, lock_ts, b"t:locked", &gate_s).await?;
  participant_abort_with_gate(&eng_b, 901, lock_ts, b"t:locked", &gate_b).await?;
  eng_s.close().await?;
  eng_b.close().await?;
  fs::remove_dir_all(dir)?;
  Ok(())
}

#[hio::test]
async fn pf2_05_participant_prepare_and_resolve_metered_batch_parity() -> TestResult {
  let dir = next_dir("pf2-05-participant-resolve");
  let obj_s = MemObjStore::new();
  let obj_b = MemObjStore::new();
  let eng_s = open_lsm(&dir.join("s"), 0, 1, obj_s).await;
  let eng_b = open_lsm(&dir.join("b"), 0, 1, obj_b).await;
  let clk_s = HlcClock::new(MockWallClock::new(20_000), 500)?;
  let clk_b = HlcClock::new(MockWallClock::new(20_000), 500)?;
  let gate_s = KeyGateMgr::new();
  let gate_b = KeyGateMgr::new();

  let (c2_s, _) = seed_mixed_versions(&eng_s, &clk_s, &gate_s).await?;
  let (c2_b, _) = seed_mixed_versions(&eng_b, &clk_b, &gate_b).await?;
  assert_eq!(c2_s, c2_b);

  // Prepare multi-key batch on eng_b vs serial single-key prepares on eng_s, then commit metered.
  let prep_ts = clk_s.now()?;
  assert_eq!(clk_b.now()?, prep_ts);
  let items = vec![
    put_item(b"t:live", b"tl_v3_long", WriteCond::IfPresent, prep_ts),
    put_item(b"t:tomb", b"tt_revived", WriteCond::IfAbsent, prep_ts),
    del_item(b"m:mem", WriteCond::IfPresent, prep_ts),
    del_item(b"o:keep", WriteCond::None, prep_ts),
    put_item(b"o:new", b"on_v1", WriteCond::IfAbsent, prep_ts),
    put_item(b"z:raw", b"zr_v2", WriteCond::IfPresent, prep_ts),
    put_item(b"", b"e", WriteCond::IfAbsent, prep_ts),
  ];

  let mut single_delta = NamespaceUsageDelta::default();
  let single_commit_ts = clk_s.now()?;
  for (idx, it) in items.iter().enumerate() {
    let tid = 100 + idx as u64;
    let pk = if it.key.is_empty() {
      b"t:live".as_slice()
    } else {
      it.key.as_slice()
    };
    participant_prepare_with_gate(
      &eng_s,
      &clk_s,
      prep_req(tid, prep_ts, pk, true, vec![it.clone()]),
      &gate_s,
    )
    .await?;
    let (_, d) =
      participant_commit_with_gate_metered(&eng_s, &clk_s, tid, prep_ts, single_commit_ts, &gate_s)
        .await?;
    single_delta.add_assign(d);
  }

  participant_prepare_with_gate(
    &eng_b,
    &clk_b,
    prep_req(200, prep_ts, b"t:live", true, items.clone()),
    &gate_b,
  )
  .await?;
  participant_prepare_with_gate(
    &eng_b,
    &clk_b,
    prep_req(200, prep_ts, b"t:live", true, items),
    &gate_b,
  )
  .await?;
  let foreign_ts = clk_b.now()?;
  assert_eq!(
    participant_prepare_with_gate(
      &eng_b,
      &clk_b,
      prep_req(
        201,
        foreign_ts,
        b"a",
        true,
        vec![
          put_item(b"a", b"x", WriteCond::None, foreign_ts),
          put_item(b"m:mem", b"y", WriteCond::None, foreign_ts),
        ],
      ),
      &gate_b,
    )
    .await,
    Err(KvErr::KeyLocked)
  );

  let batch_commit_ts = clk_b.now()?;
  let (_, batch_delta) =
    participant_commit_with_gate_metered(&eng_b, &clk_b, 200, prep_ts, batch_commit_ts, &gate_b)
      .await?;
  assert_eq!(batch_delta, single_delta);

  // Also test participant_unlock_with_gate_metered across multi-key mixed namespaces + extra key,
  // and single-metered-key + unmetered-key mixed unlock.
  let u_ts = clk_b.now()?;
  participant_prepare_with_gate(
    &eng_b,
    &clk_b,
    prep_req(
      300,
      u_ts,
      b"t:live",
      false,
      vec![
        del_item(b"t:live", WriteCond::None, u_ts),
        put_item(b"m:mem", b"rev", WriteCond::None, u_ts),
        del_item(b"z:raw", WriteCond::None, u_ts),
      ],
    ),
    &gate_b,
  )
  .await?;
  let u_commit = clk_b.now()?;
  let unlock_keys = [
    b"m:mem".to_vec(),
    b"o:absent_extra".to_vec(),
    b"t:live".to_vec(),
    b"z:raw".to_vec(),
  ];
  let u_delta = participant_unlock_with_gate_metered(
    &eng_b,
    &clk_b,
    UnlockGateReq {
      txn_id: 300,
      start_ts: u_ts,
      key_li: &unlock_keys,
      decision_hint: Some(TxnDecision::Committed {
        commit_ts: u_commit,
      }),
    },
    &gate_b,
  )
  .await?;
  assert_eq!(
    u_delta,
    NamespaceUsageDelta {
      data_bytes: -((b"t:live".len() + b"tl_v3_long".len()) as i64),
      catalog_meta_bytes: (b"m:mem".len() + b"rev".len()) as i64,
      obj_meta_bytes: 0,
      write_rows: 0,
    }
  );

  let m1_ts = clk_b.now()?;
  participant_prepare_with_gate(
    &eng_b,
    &clk_b,
    prep_req(
      301,
      m1_ts,
      b"t:single",
      true,
      vec![
        put_item(b"t:single", b"sv", WriteCond::None, m1_ts),
        put_item(b"z:single", b"zv", WriteCond::None, m1_ts),
      ],
    ),
    &gate_b,
  )
  .await?;
  let m1_commit = clk_b.now()?;
  let (_, m1_delta) =
    participant_commit_with_gate_metered(&eng_b, &clk_b, 301, m1_ts, m1_commit, &gate_b).await?;
  assert_eq!(
    m1_delta,
    NamespaceUsageDelta {
      data_bytes: (b"t:single".len() + b"sv".len()) as i64,
      catalog_meta_bytes: 0,
      obj_meta_bytes: 0,
      write_rows: 1,
    }
  );

  eng_s.close().await?;
  eng_b.close().await?;
  fs::remove_dir_all(dir)?;
  Ok(())
}

#[hio::test]
async fn pf2_05_batch_preread_no_fallback_on_engine_error() -> TestResult {
  let dir = next_dir("pf2-05-err");
  let obj = FaultObjStore::new();
  let clock = HlcClock::new(MockWallClock::new(30_000), 500)?;
  let gates = KeyGateMgr::new();

  let eng1 = open_lsm(&dir, 0, 1, obj.clone()).await;
  let (..) = seed_mixed_versions(&eng1, &clock, &gates).await?;
  eng1.flush().await?;
  eng1.close().await?;

  // Reopen with cold cache so batch_scan_latest_by_prefix must hit SST range_read.
  let eng = open_lsm(&dir, 0, 2, obj.clone()).await;
  obj.set_fail_sst_range_read(true);
  let before_reads = obj.sst_range_reads();

  let s1 = clock.now()?;
  let c1 = clock.now()?;
  let sc_res = PrepareReq::single_commit_with_gate(
    &eng,
    &clock,
    s1,
    c1,
    vec![
      put_item(b"t:live", b"x", WriteCond::IfPresent, s1),
      put_item(b"o:keep", b"y", WriteCond::IfPresent, s1),
    ],
    &gates,
  )
  .await;
  assert!(matches!(sc_res, Err(KvErr::Internal(_))));
  assert!(obj.sst_range_reads() > before_reads);

  let p_ts = clock.now()?;
  let prep_res = participant_prepare_with_gate(
    &eng,
    &clock,
    prep_req(
      400,
      p_ts,
      b"t:live",
      true,
      vec![
        put_item(b"t:live", b"x", WriteCond::None, p_ts),
        put_item(b"o:keep", b"y", WriteCond::None, p_ts),
      ],
    ),
    &gates,
  )
  .await;
  assert!(matches!(prep_res, Err(KvErr::Internal(_))));

  obj.set_fail_sst_range_read(false);
  let p2_ts = clock.now()?;
  participant_prepare_with_gate(
    &eng,
    &clock,
    prep_req(
      401,
      p2_ts,
      b"t:live",
      true,
      vec![
        put_item(b"t:live", b"x", WriteCond::None, p2_ts),
        put_item(b"o:keep", b"y", WriteCond::None, p2_ts),
      ],
    ),
    &gates,
  )
  .await?;
  eng.flush().await?;
  eng.close().await?;

  let eng3 = open_lsm(&dir, 0, 3, obj.clone()).await;
  obj.set_fail_sst_range_read(true);
  let c2 = clock.now()?;
  let commit_res =
    participant_commit_with_gate_metered(&eng3, &clock, 401, p2_ts, c2, &gates).await;
  assert!(matches!(commit_res, Err(KvErr::Internal(_))));

  obj.set_fail_sst_range_read(false);
  let (_, delta) =
    participant_commit_with_gate_metered(&eng3, &clock, 401, p2_ts, c2, &gates).await?;
  assert_eq!(delta.write_rows, 0);

  eng3.close().await?;
  fs::remove_dir_all(dir)?;
  Ok(())
}

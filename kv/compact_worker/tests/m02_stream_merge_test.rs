#[path = "support/sst_decode.rs"]
mod sst_decode;

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  rc::Rc,
};

use anydb_kv_compact_sched::{CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta};
use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{CompactionWorker, WorkerCfg, WorkerOutcome, sst_obj_key};
use anydb_kv_format::{
  CompressionKind, DataBlock, EntryKind, FOOTER_LEN, FilterKeyDomain, MIN_BLOCK_SIZE, SstBuilder,
  SstFilterRef, SstFooter, SstIndexRef,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, CompactionManifestFence, SstId};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::Runtime;
use ihash::hash64;
use sst_decode::decode_sst;

#[derive(Clone, Default)]
struct StreamTrackObj {
  inner: MemObjStore,
  sst_get_cnt: Rc<Cell<usize>>,
  max_range_len: Rc<Cell<u32>>,
  range_reads: Rc<RefCell<usize>>,
}

impl StreamTrackObj {
  fn reset_counters(&self) {
    self.sst_get_cnt.set(0);
    self.max_range_len.set(0);
    self.range_reads.replace(0);
  }
}

impl ObjStore for StreamTrackObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().contains("/sst/") {
      self.sst_get_cnt.set(self.sst_get_cnt.get() + 1);
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if key.as_str().contains("/sst/") {
      *self.range_reads.borrow_mut() += 1;
      let prev = self.max_range_len.get();
      if range.len > prev {
        self.max_range_len.set(range.len);
      }
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn m02_eight_way_streaming_kv_format_merge_and_canonical_paths() {
  assert_eq!(
    sst_obj_key("7", SstId(12)).unwrap().as_str(),
    "shard/7/sst/00000000000000000012"
  );
  assert_eq!(
    sst_obj_key("shard/7", SstId(12)).unwrap().as_str(),
    "shard/7/sst/00000000000000000012"
  );

  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(async {
    let obj = StreamTrackObj::default();
    let scope = "shard/7";

    // Build 8 real anydb_kv_format SSTs (> 64 KiB each so worker uses block range_read streaming).
    let mut oracle: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    let mut input_ids = Vec::with_capacity(8);
    let pad = vec![b'p'; 200];

    for way in 1..=8_u64 {
      let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
        .with_level(0)
        .unwrap()
        .with_compression(CompressionKind::Raw);
      for i in 0..360_u32 {
        let key = format!("k:{i:04}").into_bytes();
        let (kind, val) = if (i + way as u32).is_multiple_of(11) {
          oracle.insert(key.clone(), None);
          (EntryKind::Delete, Vec::new())
        } else {
          let mut v = format!("w{way}-k{i:04}-").into_bytes();
          v.extend_from_slice(&pad);
          oracle.insert(key.clone(), Some(v.clone()));
          (EntryKind::Put, v)
        };
        builder.push(&key, kind, &val).unwrap();
      }
      let built = builder.finish().unwrap();
      assert!(
        built.bytes.len() > 64 * 1024,
        "test input SST {} must exceed 64 KiB to test streaming block reads (was {})",
        way,
        built.bytes.len()
      );
      let id = SstId(way);
      input_ids.push(id);
      obj
        .put(
          &sst_obj_key(scope, id).unwrap(),
          &built.bytes,
          PutCond::if_absent(),
        )
        .await
        .unwrap();
    }

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };

    // Pass 1: Non-bottommost level (target_level = 1 < bottommost_level = 6) preserves tombstones.
    let job_mid = store
      .plan_jobs(ShardId::new(7), input_ids.clone(), 1, fence, 100)
      .await
      .unwrap();
    assert_eq!(job_mid.input_sst_li.len(), 8);

    let mut worker_mid = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-m02-mid".into(),
        bottommost_level: 6,
        next_output_sst_id: 100,
      },
    );
    obj.reset_counters();
    let WorkerOutcome::Compacted {
      output_sst_id: mid_out_id,
      entry_cnt: mid_cnt,
      ..
    } = worker_mid.run_once(200).await.unwrap()
    else {
      panic!("expected non-bottommost compaction");
    };
    assert_eq!(mid_out_id, SstId(100));
    assert_eq!(
      obj.sst_get_cnt.get(),
      0,
      "streaming merge of > 64 KiB SSTs must not call whole-object get()"
    );
    assert!(*obj.range_reads.borrow() >= 8);
    assert!(obj.max_range_len.get() <= 64 * 1024);
    assert_eq!(mid_cnt, oracle.len());

    let mid_raw = obj
      .inner
      .get(&sst_obj_key(scope, mid_out_id).unwrap())
      .await
      .unwrap();
    let mid_decoded = decode_sst(&mid_raw.data).unwrap();
    assert_eq!(mid_decoded.len(), oracle.len());
    for (entry, (exp_k, exp_v)) in mid_decoded.iter().zip(oracle.iter()) {
      assert_eq!(&entry.key, exp_k);
      assert_eq!(&entry.value, exp_v);
    }

    // Verify independent anydb_kv_format decode matches decode_sst row-for-row.
    let footer = SstFooter::decode(&mid_raw.data[mid_raw.data.len() - FOOTER_LEN..]).unwrap();
    assert_eq!(footer.entry_cnt as usize, oracle.len());
    let filter_bytes = &mid_raw.data
      [footer.filter_off as usize..footer.filter_off as usize + footer.filter_len as usize];
    let filter = SstFilterRef::decode(filter_bytes).unwrap();
    assert!(filter.may_contain(b"k:0042"));

    let index_bytes = &mid_raw.data
      [footer.index_off as usize..footer.index_off as usize + footer.index_len as usize];
    let index = SstIndexRef::decode_checked(index_bytes).unwrap();
    let mut kv_fmt_rows = Vec::new();
    let mut idx_cur = index.cursor();
    while idx_cur.valid() {
      let (_, handle) = idx_cur.entry().unwrap();
      let blk_slice = &mid_raw.data[handle.off as usize..handle.off as usize + handle.len as usize];
      let blk = DataBlock::decode(blk_slice).unwrap();
      for row in blk.entry_li().unwrap() {
        let v = match row.kind {
          EntryKind::Put => Some(row.val),
          EntryKind::Delete => None,
        };
        kv_fmt_rows.push((row.key, v));
      }
      if !idx_cur.advance() {
        break;
      }
    }
    assert_eq!(
      kv_fmt_rows,
      oracle
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect::<Vec<_>>()
    );

    // Pass 2: Bottommost level (target_level = 6 >= bottommost_level = 6) with explicit
    // `can_drop_tombstones: true` drops tombstones.
    let job_bot = store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(7),
        input_sst_li: vec![mid_out_id],
        target_level: 6,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: true,
        input_level_li: vec![(1, mid_out_id)],
        now_ms: 300,
      })
      .await
      .unwrap();
    let mut worker_bot = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-m02-bot".into(),
        bottommost_level: 6,
        next_output_sst_id: 200,
      },
    );
    let WorkerOutcome::Compacted {
      job_id,
      output_sst_id: bot_out_id,
      entry_cnt: bot_cnt,
    } = worker_bot.run_once(400).await.unwrap()
    else {
      panic!("expected bottommost compaction");
    };
    assert_eq!(job_id, job_bot.id);
    let live_expected: Vec<_> = oracle
      .into_iter()
      .filter_map(|(k, v)| v.map(|val| (k, val)))
      .collect();
    assert_eq!(bot_cnt, live_expected.len());

    let bot_raw = obj
      .inner
      .get(&sst_obj_key(scope, bot_out_id).unwrap())
      .await
      .unwrap();
    let bot_decoded = decode_sst(&bot_raw.data).unwrap();
    let bot_pairs: Vec<_> = bot_decoded
      .into_iter()
      .map(|e| (e.key, e.value.expect("bottommost must drop tombstones")))
      .collect();
    assert_eq!(bot_pairs, live_expected);
  });
}

#[test]
fn sf14_merge_tie_breaks_by_logical_rank_not_physical_sst_id() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(async {
    let scope = "shard/70";
    let obj = StreamTrackObj::default();
    let older_high_id = SstId(900);
    let newer_low_id = SstId(5);

    let mut older_b = SstBuilder::new(MIN_BLOCK_SIZE).with_level(1).unwrap();
    older_b
      .push(b"k:keep-old", EntryKind::Put, b"only-in-900")
      .unwrap();
    older_b
      .push(b"k:shared", EntryKind::Put, b"stale-from-high-id")
      .unwrap();
    let older_sst = older_b.finish().unwrap().bytes;

    let mut newer_b = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0).unwrap();
    newer_b
      .push(b"k:shared", EntryKind::Put, b"fresh-from-low-id")
      .unwrap();
    let newer_sst = newer_b.finish().unwrap().bytes;

    obj
      .inner
      .put(
        &sst_obj_key(scope, older_high_id).unwrap(),
        &older_sst,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .inner
      .put(
        &sst_obj_key(scope, newer_low_id).unwrap(),
        &newer_sst,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    let _job = store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(70),
        input_sst_li: vec![older_high_id, newer_low_id],
        target_level: 1,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(1, older_high_id), (0, newer_low_id)],
        now_ms: 100,
      })
      .await
      .unwrap();

    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-sf14-rank".into(),
        bottommost_level: 6,
        next_output_sst_id: 950,
      },
    );
    let WorkerOutcome::Compacted { output_sst_id, .. } = worker.run_once(200).await.unwrap() else {
      panic!("expected compaction");
    };
    let out_raw = obj
      .inner
      .get(&sst_obj_key(scope, output_sst_id).unwrap())
      .await
      .unwrap();
    let decoded = decode_sst(&out_raw.data).unwrap();
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].key, b"k:keep-old");
    assert_eq!(decoded[0].value.as_deref(), Some(&b"only-in-900"[..]));
    assert_eq!(decoded[1].key, b"k:shared");
    assert_eq!(
      decoded[1].value.as_deref(),
      Some(&b"fresh-from-low-id"[..]),
      "merge must prefer higher logical rank (newer_low_id) over physical sst_id"
    );
  });
}

#[test]
fn rv55_01_compaction_preserves_mvcc_key_domain_and_pruning() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(async {
    let scope = "shard/71";
    let obj = StreamTrackObj::default();

    let encode_mvcc = |uk: &[u8], ts: u64| -> Vec<u8> {
      let mut out = Vec::with_capacity(uk.len() + 12);
      out.extend_from_slice(uk);
      out.extend_from_slice(&(!ts).to_be_bytes());
      out.extend_from_slice(&(!0_u32).to_be_bytes());
      out
    };
    let encode_end = |uk: &[u8]| -> Vec<u8> {
      let mut out = Vec::with_capacity(uk.len() + 12);
      out.extend_from_slice(uk);
      out.extend_from_slice(&[0xff; 12]);
      out
    };

    // Build two L0 MVCC SSTs (>128 keys total so filter isn't omitted) using FilterKeyDomain::UserKeyPrefix.
    let mut b1 = SstBuilder::new(MIN_BLOCK_SIZE)
      .with_level(0)
      .unwrap()
      .with_key_domain(FilterKeyDomain::UserKeyPrefix);
    let mut b2 = SstBuilder::new(MIN_BLOCK_SIZE)
      .with_level(0)
      .unwrap()
      .with_key_domain(FilterKeyDomain::UserKeyPrefix);
    for i in 0..160_u32 {
      let uk = format!("mvcc/u/{:04}", i * 2);
      b1.push(&encode_mvcc(uk.as_bytes(), 100), EntryKind::Put, b"v100")
        .unwrap();
      let uk2 = format!("mvcc/u/{:04}", i * 2 + 1);
      b2.push(&encode_mvcc(uk2.as_bytes(), 200), EntryKind::Put, b"v200")
        .unwrap();
    }
    let sst1 = b1.finish().unwrap().bytes;
    let sst2 = b2.finish().unwrap().bytes;

    obj
      .inner
      .put(
        &sst_obj_key(scope, SstId(1)).unwrap(),
        &sst1,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .inner
      .put(
        &sst_obj_key(scope, SstId(2)).unwrap(),
        &sst2,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    let _job = store
      .plan_jobs(ShardId::new(71), vec![SstId(1), SstId(2)], 1, fence, 100)
      .await
      .unwrap();

    // Even without explicit TierCompactCfg override, worker must inherit UserKeyPrefix onto L1 output.
    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-rv55-01".into(),
        bottommost_level: 6,
        next_output_sst_id: 10,
      },
    );
    let WorkerOutcome::Compacted { output_sst_id, .. } = worker.run_once(200).await.unwrap() else {
      panic!("expected L1 compaction output");
    };

    let l1_raw = obj
      .inner
      .get(&sst_obj_key(scope, output_sst_id).unwrap())
      .await
      .unwrap()
      .data;
    let footer = SstFooter::decode(&l1_raw[l1_raw.len() - FOOTER_LEN..]).unwrap();
    let filter = SstFilterRef::decode(
      &l1_raw[footer.filter_off as usize..footer.filter_off as usize + footer.filter_len as usize],
    )
    .unwrap();
    assert_eq!(filter.key_domain(), FilterKeyDomain::UserKeyPrefix);

    // Every compacted user_key must return positive on prefix probe; absent keys achieve >=99% pruning.
    for i in [0_u32, 1, 77, 159, 319] {
      let uk = format!("mvcc/u/{i:04}");
      let end = encode_end(uk.as_bytes());
      assert!(
        filter.may_contain_prefix_hash(uk.as_bytes(), &end, hash64(uk.as_bytes())),
        "L1 compacted filter dropped existing MVCC user_key {uk}"
      );
    }
    let mut fp = 0_usize;
    for j in 0..1000_u32 {
      let uk = format!("mvcc/absent/{j:04}");
      let end = encode_end(uk.as_bytes());
      if filter.may_contain_prefix_hash(uk.as_bytes(), &end, hash64(uk.as_bytes())) {
        fp += 1;
      }
    }
    assert!(
      fp <= 10,
      "L1 MVCC negative false positives exceeded 1%: {fp}/1000"
    );
  });
}

#[test]
fn rl7_02_high_tombstone_l1_overlap_closure_and_tombstone_drop() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(async {
    let scope = "shard/72";
    let obj = StreamTrackObj::default();

    // Counterexample 1: older L1 sst_B(id=5, k=v_old) overlaps newer L1 sst_A(id=10, k=Delete, 50% tombstones).
    let mut b_old = SstBuilder::new(MIN_BLOCK_SIZE).with_level(1).unwrap();
    b_old.push(b"k", EntryKind::Put, b"v_old").unwrap();
    b_old.push(b"k_keep", EntryKind::Put, b"alive").unwrap();
    let bytes_old = b_old.finish().unwrap().bytes;

    let mut b_del = SstBuilder::new(MIN_BLOCK_SIZE).with_level(1).unwrap();
    b_del.push(b"k", EntryKind::Delete, &[]).unwrap();
    b_del.push(b"k_other", EntryKind::Put, b"v_other").unwrap();
    let bytes_del = b_del.finish().unwrap().bytes;

    obj
      .inner
      .put(
        &sst_obj_key(scope, SstId(5)).unwrap(),
        &bytes_old,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .inner
      .put(
        &sst_obj_key(scope, SstId(10)).unwrap(),
        &bytes_del,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let sched = CompactionScheduler::new(
      store.clone(),
      SchedPolicy {
        l0_trigger_cnt: 4,
        level_base_byte: 1_000_000,
        level_ratio: 10,
        tombstone_pct: 30,
        max_level: 2,
      },
    );
    let snap = LevelSnapshot {
      sst_li: vec![
        SstMeta {
          id: SstId(10),
          level: 1,
          size_byte: bytes_del.len() as u64,
          entry_cnt: 2,
          tombstone_cnt: 1,
          min_key: b"k".to_vec(),
          max_key: b"k_other".to_vec(),
        },
        SstMeta {
          id: SstId(5),
          level: 1,
          size_byte: bytes_old.len() as u64,
          entry_cnt: 2,
          tombstone_cnt: 0,
          min_key: b"k".to_vec(),
          max_key: b"k_keep".to_vec(),
        },
      ],
    };
    let job = sched.maybe_schedule(&snap, 100).await.unwrap().unwrap();
    assert_eq!(job.target_level, 2);
    assert_eq!(job.input_sst_li, vec![SstId(5), SstId(10)]);

    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-rl7-02-c1".into(),
        bottommost_level: 2,
        next_output_sst_id: 200,
      },
    );
    let WorkerOutcome::Compacted { output_sst_id, .. } = worker.run_once(200).await.unwrap() else {
      panic!("expected L1->L2 compaction");
    };
    let out_raw = obj
      .inner
      .get(&sst_obj_key(scope, output_sst_id).unwrap())
      .await
      .unwrap();
    let decoded = decode_sst(&out_raw.data).unwrap();
    assert!(
      !decoded.iter().any(|e| e.key == b"k"),
      "deleted key `k` must neither survive as tombstone at bottommost nor resurrect v_old"
    );
    assert_eq!(decoded.len(), 2);
  });
}

#[test]
fn rl7_02_protects_bottommost_tombstone_until_deeper_overlap_is_merged() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(async {
    let scope = "shard/73";
    let obj = StreamTrackObj::default();

    let mut l1_b = SstBuilder::new(MIN_BLOCK_SIZE).with_level(1).unwrap();
    l1_b.push(b"k", EntryKind::Delete, &[]).unwrap();
    l1_b.push(b"k_live", EntryKind::Put, b"v_live").unwrap();
    let l1_bytes = l1_b.finish().unwrap().bytes;

    let mut l2_b = SstBuilder::new(MIN_BLOCK_SIZE).with_level(2).unwrap();
    l2_b.push(b"k", EntryKind::Put, b"v_old").unwrap();
    let l2_bytes = l2_b.finish().unwrap().bytes;

    obj
      .inner
      .put(
        &sst_obj_key(scope, SstId(10)).unwrap(),
        &l1_bytes,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .inner
      .put(
        &sst_obj_key(scope, SstId(2)).unwrap(),
        &l2_bytes,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    // Case A: plan_jobs without `can_drop_tombstones: true` even when target_level == bottommost_level (2)
    // must conservatively preserve the Delete tombstone so older L2 v_old cannot resurrect.
    let store_a = CompactionsStore::new(obj.clone(), "shard/73-a").with_manifest_fence(1, 100);
    obj
      .inner
      .put(
        &sst_obj_key("shard/73-a", SstId(10)).unwrap(),
        &l1_bytes,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    store_a
      .plan_jobs(ShardId::new(73), vec![SstId(10)], 2, fence, 100)
      .await
      .unwrap();
    let mut worker_a = CompactionWorker::new(
      store_a,
      WorkerCfg {
        worker_id: "w-rl7-02-c2a".into(),
        bottommost_level: 2,
        next_output_sst_id: 20,
      },
    );
    let WorkerOutcome::Compacted {
      output_sst_id: out_a,
      ..
    } = worker_a.run_once(150).await.unwrap()
    else {
      panic!("expected compaction");
    };
    let dec_a = decode_sst(
      &obj
        .inner
        .get(&sst_obj_key("shard/73-a", out_a).unwrap())
        .await
        .unwrap()
        .data,
    )
    .unwrap();
    assert_eq!(dec_a[0].key, b"k");
    assert_eq!(
      dec_a[0].value, None,
      "missing can_drop_tombstones proof must retain tombstone conservatively"
    );

    // Case B: Scheduler includes overlapping L2 sst_D(id=2) with L1(id=10) and sets can_drop_tombstones = true
    // -> tombstone is safely dropped after canceling out older v_old.
    let store_b = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let sched_b = CompactionScheduler::new(
      store_b.clone(),
      SchedPolicy {
        l0_trigger_cnt: 4,
        level_base_byte: 1_000_000,
        level_ratio: 10,
        tombstone_pct: 30,
        max_level: 2,
      },
    );
    let snap = LevelSnapshot {
      sst_li: vec![
        SstMeta {
          id: SstId(10),
          level: 1,
          size_byte: l1_bytes.len() as u64,
          entry_cnt: 2,
          tombstone_cnt: 1,
          min_key: b"k".to_vec(),
          max_key: b"k_live".to_vec(),
        },
        SstMeta {
          id: SstId(2),
          level: 2,
          size_byte: l2_bytes.len() as u64,
          entry_cnt: 1,
          tombstone_cnt: 0,
          min_key: b"k".to_vec(),
          max_key: b"k".to_vec(),
        },
      ],
    };
    let job_b = sched_b.maybe_schedule(&snap, 200).await.unwrap().unwrap();
    assert_eq!(job_b.input_sst_li, vec![SstId(2), SstId(10)]);
    let mut worker_b = CompactionWorker::new(
      store_b,
      WorkerCfg {
        worker_id: "w-rl7-02-c2b".into(),
        bottommost_level: 2,
        next_output_sst_id: 30,
      },
    );
    let WorkerOutcome::Compacted {
      output_sst_id: out_b,
      ..
    } = worker_b.run_once(250).await.unwrap()
    else {
      panic!("expected compaction");
    };
    let dec_b = decode_sst(
      &obj
        .inner
        .get(&sst_obj_key(scope, out_b).unwrap())
        .await
        .unwrap()
        .data,
    )
    .unwrap();
    assert_eq!(dec_b.len(), 1);
    assert_eq!(dec_b[0].key, b"k_live");
  });
}

#[test]
fn rl7_02_out_of_order_inputs_merge_by_authoritative_level_and_id() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(async {
    let scope = "shard/74";
    let obj = StreamTrackObj::default();

    let mut b_new = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0).unwrap();
    b_new.push(b"k", EntryKind::Put, b"v_new").unwrap();
    let bytes_new = b_new.finish().unwrap().bytes;

    let mut b_old = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0).unwrap();
    b_old.push(b"k", EntryKind::Put, b"v_old").unwrap();
    let bytes_old = b_old.finish().unwrap().bytes;

    obj
      .inner
      .put(
        &sst_obj_key(scope, SstId(10)).unwrap(),
        &bytes_new,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .inner
      .put(
        &sst_obj_key(scope, SstId(5)).unwrap(),
        &bytes_old,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    // Intentionally pass out-of-order `[SstId(10), SstId(5)]`!
    // Authoritative `(level DESC, sst_id ASC)` must rank `SstId(10)` above `SstId(5)` -> outputs `v_new`.
    store
      .plan_jobs(ShardId::new(74), vec![SstId(10), SstId(5)], 1, fence, 100)
      .await
      .unwrap();

    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-rl7-02-c3".into(),
        bottommost_level: 6,
        next_output_sst_id: 50,
      },
    );
    let WorkerOutcome::Compacted { output_sst_id, .. } = worker.run_once(200).await.unwrap() else {
      panic!("expected compaction");
    };
    let decoded = decode_sst(
      &obj
        .inner
        .get(&sst_obj_key(scope, output_sst_id).unwrap())
        .await
        .unwrap()
        .data,
    )
    .unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].key, b"k");
    assert_eq!(decoded[0].value.as_deref(), Some(&b"v_new"[..]));
  });
}

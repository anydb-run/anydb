use core::future::Future;
#[path = "support/sst_decode.rs"]
mod sst_decode;

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  rc::Rc,
};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{CompactionWorker, WorkerCfg, WorkerOutcome, sst_obj_key};
use anydb_kv_format::{
  CodecKind, DataBlock, EntryKind, FOOTER_LEN, FilterKeyDomain, MIN_BLOCK_SIZE, SstBuilder,
  SstFilterRef, SstFooter, SstIndexRef,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactionManifestFence, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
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

impl ObjStreamStore for StreamTrackObj {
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

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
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
  rt.block_on(Box::pin(async {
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
        .with_compression(CodecKind::Raw);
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
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(7),
        input_sst_li: input_ids.clone(),
        target_level: 1,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: input_ids.iter().map(|&id| (0, id)).collect(),
        now_ms: 100,
      })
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
  }));
}

#[test]
fn sf14_merge_tie_breaks_by_logical_rank_not_physical_sst_id() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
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
  }));
}

#[test]
fn rv55_01_compaction_preserves_mvcc_key_domain_and_pruning() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let scope = "shard/71";
    let obj = StreamTrackObj::default();

    let encode_mvcc = |uk: &[u8], ts: u64| -> Vec<u8> {
      let mut out = Vec::with_capacity(uk.len() + 13);
      out.extend_from_slice(uk);
      out.extend_from_slice(&(!ts).to_be_bytes());
      out.extend_from_slice(&(!0_u32).to_be_bytes());
      out.push(0x01);
      out
    };
    let encode_end = |uk: &[u8]| -> Vec<u8> {
      let mut out = Vec::with_capacity(uk.len() + 13);
      out.extend_from_slice(uk);
      out.extend_from_slice(&[0xff; 13]);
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
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(71),
        input_sst_li: vec![SstId(1), SstId(2)],
        target_level: 1,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1)), (0, SstId(2))],
        now_ms: 100,
      })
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
  }));
}

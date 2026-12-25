use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  rc::Rc,
};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  CompactionWorker, WorkerCfg, WorkerOutcome, decode_sst, sst_obj_key,
};
use anydb_kv_format::{
  CompressionKind, DataBlock, EntryKind, FOOTER_LEN, MIN_BLOCK_SIZE, SstBuilder, SstFilterRef,
  SstFooter, SstIndexRef,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, CompactionManifestFence, SstId};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::Runtime;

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
    for bi in 0..index.len() {
      let idx_entry = index.get(bi).unwrap();
      let blk_slice = &mid_raw.data[idx_entry.handle.off as usize
        ..idx_entry.handle.off as usize + idx_entry.handle.len as usize];
      let blk = DataBlock::decode(blk_slice).unwrap();
      for row in blk.entry_li().unwrap() {
        let v = match row.kind {
          EntryKind::Put => Some(row.val),
          EntryKind::Delete => None,
        };
        kv_fmt_rows.push((row.key, v));
      }
    }
    assert_eq!(
      kv_fmt_rows,
      oracle
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect::<Vec<_>>()
    );

    // Pass 2: Bottommost level (target_level = 6 >= bottommost_level = 6) drops tombstones.
    let job_bot = store
      .plan_jobs(ShardId::new(7), vec![mid_out_id], 6, fence, 300)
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

//! Regression tests for `OS5_26`: eliminating `head` + `get` double RTT on small SSTs,
//! bounded coalesced sequential prefetch on 4 MiB (256 x 16 KiB) SSTs, and avoiding isolated
//! 8-byte `range_read` requests when `Filter > 64 KiB` escapes the 64 KiB tail window.

#[path = "support/sst_decode.rs"]
mod sst_decode;

use core::{
  cell::{Cell, RefCell},
  fmt::Display,
  future::Future,
};
use std::{collections::BTreeMap, rc::Rc};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{
  CompactStreamCfg, CompactionWorker, SpaceEntryKind, SpaceKey, SpaceKeyClassifier, TierCompactCfg,
  WorkerCfg, WorkerOutcome, sst_obj_key, stream_compact_with_tier_and_usage,
};
use anydb_kv_format::{
  CodecKind, EntryKind, FILTER_HEADER_LEN, FOOTER_LEN, FilterKeyDomain, FilterPolicy, Manifest,
  SstBuilder, SstFilterRef, SstFooter, SstIndex, SstMeta, encode_manifest,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactionManifestFence, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::Runtime;
use sst_decode::decode_sst;

#[derive(Clone, Default)]
struct TrackedObj {
  inner: MemObjStore,
  sst_head_cnt: Rc<Cell<usize>>,
  sst_get_cnt: Rc<Cell<usize>>,
  sst_range_cnt: Rc<Cell<usize>>,
  sst_range_lens: Rc<RefCell<Vec<u32>>>,
}

impl TrackedObj {
  fn reset(&self) {
    self.sst_head_cnt.set(0);
    self.sst_get_cnt.set(0);
    self.sst_range_cnt.set(0);
    self.sst_range_lens.borrow_mut().clear();
  }
}

impl ObjStore for TrackedObj {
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
      self.sst_range_cnt.set(self.sst_range_cnt.get() + 1);
      self.sst_range_lens.borrow_mut().push(range.len);
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    if key.as_str().contains("/sst/") {
      self.sst_head_cnt.set(self.sst_head_cnt.get() + 1);
    }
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

impl ObjStreamStore for TrackedObj {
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

struct NoopClassifier;

impl SpaceKeyClassifier for NoopClassifier {
  fn classify(&self, _key: &[u8], _val: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)> {
    None
  }
}

type KvPair = (Vec<u8>, Vec<u8>);

fn test_fail<T>(msg: impl Display) -> Result<T, String> {
  Err(msg.to_string())
}

fn run_test<T>(f: impl AsyncFnOnce(TrackedObj) -> Result<T, String>) -> T {
  let res: Result<T, String> = (|| {
    let rt = Runtime::new().map_err(|e| format!("create runtime: {e}"))?;
    let obj = TrackedObj::default();
    rt.block_on(Box::pin(f(obj)))
  })();
  match res {
    Ok(val) => val,
    Err(err) => panic!("test failed: {err}"),
  }
}

async fn upload_large_sst(
  obj: &TrackedObj,
  key: ObjKey,
  bytes: Vec<u8>,
) -> Result<ObjMeta, String> {
  let chunk_size = 256 * 1024;
  let chunks: Vec<Vec<u8>> = bytes.chunks(chunk_size).map(<[u8]>::to_vec).collect();
  let mut idx = 0_usize;
  let init = StreamPutInit::new(key, PutCond::if_absent());
  obj
    .put_stream(init, || {
      let next = chunks.get(idx).cloned();
      idx += 1;
      async move { Ok(next) }
    })
    .await
    .map_err(|e| format!("put_stream: {e}"))
}

async fn publish_manifest(
  obj: &TrackedObj,
  shard_id: u64,
  sst_li: Vec<SstMeta>,
) -> Result<(), String> {
  let mkey = ObjKey::parse(&format!("shard/{shard_id}/manifest"))
    .map_err(|e| format!("manifest key: {e}"))?;
  let next_sst_id = sst_li.iter().map(|s| s.sst_id).max().unwrap_or(0) + 1;
  let manifest = Manifest {
    shard_id,
    epoch: 1,
    edit_seq: 0,
    next_sst_id,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li,
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let encoded = encode_manifest(&manifest).map_err(|e| format!("encode manifest: {e}"))?;
  obj
    .put(&mkey, &encoded, PutCond::overwrite())
    .await
    .map_err(|e| format!("put manifest: {e}"))?;
  Ok(())
}

struct SmallSstStats {
  head_cnt: usize,
  get_cnt: usize,
  range_cnt: usize,
  entry_cnt: usize,
  decoded_cnt: usize,
  sst_bytes: usize,
}

#[test]
fn os5_26_small_sst_32k_opens_with_zero_head_and_single_get() {
  let stats = run_test(async |obj| {
    let shard_id = 1_u64;
    let scope = "shard/1";
    let mut builder = SstBuilder::new(4096)
      .with_level(0)
      .map_err(|e| format!("builder: {e}"))?
      .with_compression(CodecKind::Raw);
    let mut expected = BTreeMap::new();
    for i in 0_u32..120 {
      let k = format!("small-{i:04}").into_bytes();
      let v = vec![0x42_u8; 240];
      expected.insert(k.clone(), v.clone());
      builder
        .push(&k, EntryKind::Put, &v)
        .map_err(|e| format!("push: {e}"))?;
    }
    let built = builder.finish().map_err(|e| format!("finish: {e}"))?;
    let sst_bytes = built.bytes.len();
    if !(24 * 1024..=64 * 1024).contains(&sst_bytes) {
      return test_fail(format!("unexpected small SST size {sst_bytes}"));
    }
    let sst_key = sst_obj_key(scope, SstId(1)).map_err(|e| format!("sst key: {e}"))?;
    obj
      .put(&sst_key, &built.bytes, PutCond::if_absent())
      .await
      .map_err(|e| format!("put sst: {e}"))?;
    publish_manifest(
      &obj,
      shard_id,
      vec![SstMeta::new(
        1,
        0,
        built.min_key,
        built.max_key,
        sst_bytes as u64,
        built.entry_cnt,
        FilterKeyDomain::FullKey,
      )],
    )
    .await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(shard_id),
        input_sst_li: vec![SstId(1)],
        target_level: 1,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1))],
        now_ms: 100,
      })
      .await
      .map_err(|e| format!("plan: {e}"))?;

    obj.reset();
    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-os5-26-small".into(),
        bottommost_level: 6,
        next_output_sst_id: 10,
      },
    );
    let WorkerOutcome::Compacted {
      output_sst_id,
      entry_cnt,
      ..
    } = worker
      .run_once(200)
      .await
      .map_err(|e| format!("run_once: {e}"))?
    else {
      return test_fail("expected Compacted outcome");
    };
    if obj.sst_head_cnt.get() != 0 || obj.sst_get_cnt.get() != 1 || obj.sst_range_cnt.get() != 0 {
      return test_fail(format!(
        "expected head==0, get==1, range==0; got head={} get={} range={}",
        obj.sst_head_cnt.get(),
        obj.sst_get_cnt.get(),
        obj.sst_range_cnt.get()
      ));
    }
    if entry_cnt != expected.len() {
      return test_fail("entry_cnt mismatch");
    }
    let out_raw = obj
      .inner
      .get(&sst_obj_key(scope, output_sst_id).map_err(|e| format!("out key: {e}"))?)
      .await
      .map_err(|e| format!("get out: {e}"))?;
    let rows = decode_sst(&out_raw.data).map_err(|e| format!("decode out: {e}"))?;
    if rows.len() != expected.len() {
      return test_fail("decoded row count mismatch");
    }
    for (row, (ek, ev)) in rows.iter().zip(expected.iter()) {
      if &row.key != ek || row.value.as_deref() != Some(ev.as_slice()) {
        return test_fail("decoded row content mismatch");
      }
    }
    Ok(SmallSstStats {
      head_cnt: obj.sst_head_cnt.get(),
      get_cnt: obj.sst_get_cnt.get(),
      range_cnt: obj.sst_range_cnt.get(),
      entry_cnt,
      decoded_cnt: rows.len(),
      sst_bytes,
    })
  });
  assert_eq!(stats.head_cnt, 0);
  assert_eq!(stats.get_cnt, 1);
  assert_eq!(stats.range_cnt, 0);
  assert_eq!(stats.entry_cnt, 120);
  assert_eq!(stats.decoded_cnt, 120);
  assert!((24 * 1024..=64 * 1024).contains(&stats.sst_bytes));
}

struct LargeSstStats {
  head_cnt: usize,
  get_cnt: usize,
  range_cnt: usize,
  entry_cnt: usize,
  decoded_cnt: usize,
  block_cnt: usize,
  sst_bytes: usize,
}

#[test]
fn os5_26_large_4mib_256_blocks_coalesced_range_reads_le_8() {
  let stats = run_test(async |obj| {
    let shard_id = 2_u64;
    let scope = "shard/2";
    let mut builder = SstBuilder::new(16 * 1024)
      .with_level(0)
      .map_err(|e| format!("builder: {e}"))?
      .with_compression(CodecKind::Raw);
    let mut expected: Vec<KvPair> = Vec::with_capacity(256);
    for i in 0_u32..256 {
      let k = format!("big-{i:04}").into_bytes();
      let v = vec![0x30_u8.wrapping_add((i & 0x3f) as u8); 16 * 1024];
      expected.push((k.clone(), v.clone()));
      builder
        .push(&k, EntryKind::Put, &v)
        .map_err(|e| format!("push {i}: {e}"))?;
    }
    let built = builder.finish().map_err(|e| format!("finish: {e}"))?;
    let block_cnt = built.block_cnt;
    let sst_bytes = built.bytes.len();
    if block_cnt < 256 || sst_bytes < 4 * 1024 * 1024 {
      return test_fail(format!(
        "expected >= 256 blocks and >= 4 MiB SST, got blocks={block_cnt} bytes={sst_bytes}",
      ));
    }
    let sst_key = sst_obj_key(scope, SstId(1)).map_err(|e| format!("sst key: {e}"))?;
    upload_large_sst(&obj, sst_key, built.bytes.clone()).await?;
    publish_manifest(
      &obj,
      shard_id,
      vec![SstMeta::new(
        1,
        0,
        built.min_key,
        built.max_key,
        sst_bytes as u64,
        built.entry_cnt,
        FilterKeyDomain::FullKey,
      )],
    )
    .await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    let job = store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(shard_id),
        input_sst_li: vec![SstId(1)],
        target_level: 1,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1))],
        now_ms: 100,
      })
      .await
      .map_err(|e| format!("plan: {e}"))?;

    obj.reset();
    let tier_cfg = TierCompactCfg::default();
    let (out_bytes, report) = stream_compact_with_tier_and_usage(
      &store,
      &job,
      CompactStreamCfg {
        worker_id: "w-os5-26-4m",
        bottommost_level: 6,
        tier_cfg: Some(&tier_cfg),
        key_range: None,
      },
      &NoopClassifier,
      |_| {},
    )
    .await
    .map_err(|e| format!("compact: {e}"))?
    .ok_or_else(|| String::from("expected compacted output"))?;

    if obj.sst_head_cnt.get() != 0 || obj.sst_get_cnt.get() != 0 {
      return test_fail(format!(
        "expected head==0 and get==0 for 4 MiB SST with manifest, got head={} get={}",
        obj.sst_head_cnt.get(),
        obj.sst_get_cnt.get()
      ));
    }
    if obj.sst_range_cnt.get() > 8 {
      return test_fail(format!(
        "expected range_read <= 8 for 4 MiB SST, got {}",
        obj.sst_range_cnt.get()
      ));
    }
    if report.entry_cnt != expected.len() {
      return test_fail("compacted entry_cnt mismatch");
    }
    let decoded = decode_sst(&out_bytes).map_err(|e| format!("decode out: {e}"))?;
    if decoded.len() != expected.len() {
      return test_fail("decoded row count mismatch");
    }
    for (row, (ek, ev)) in decoded.iter().zip(expected.iter()) {
      if &row.key != ek || row.value.as_deref() != Some(ev.as_slice()) {
        return test_fail("4 MiB compacted entry order/value mismatch");
      }
    }
    Ok(LargeSstStats {
      head_cnt: obj.sst_head_cnt.get(),
      get_cnt: obj.sst_get_cnt.get(),
      range_cnt: obj.sst_range_cnt.get(),
      entry_cnt: report.entry_cnt,
      decoded_cnt: decoded.len(),
      block_cnt,
      sst_bytes,
    })
  });
  assert_eq!(stats.head_cnt, 0);
  assert_eq!(stats.get_cnt, 0);
  assert!(stats.range_cnt > 0 && stats.range_cnt <= 8);
  assert_eq!(stats.entry_cnt, 256);
  assert_eq!(stats.decoded_cnt, 256);
  assert!(stats.block_cnt >= 256);
  assert!(stats.sst_bytes >= 4 * 1024 * 1024);
}

struct LargeFilterStats {
  head_cnt: usize,
  get_cnt: usize,
  range_lens: Vec<u32>,
  entry_cnt: usize,
  out_domain: FilterKeyDomain,
  filter_len: u32,
}

#[test]
fn os5_26_large_filter_outside_tail_window_never_issues_8b_range_read() {
  let stats = run_test(async |obj| {
    let shard_id = 3_u64;
    let scope = "shard/3";
    // 64 bits/key over 9,500 keys pushes the AFLT filter frame past 64 KiB so filter_off
    // falls outside the 64 KiB tail window while index_off remains inside it.
    let mut builder = SstBuilder::new(16 * 1024)
      .with_filter_policy(FilterPolicy::FastLocalBloom { bits_per_key: 64 })
      .map_err(|e| format!("filter policy: {e}"))?
      .with_compression(CodecKind::Raw)
      .with_key_domain(FilterKeyDomain::UserKeyPrefix);
    let mut expected: Vec<KvPair> = Vec::with_capacity(9500);
    for i in 0_u32..9500 {
      let mut key = format!("mvcc/{i:05}").into_bytes();
      key.extend_from_slice(&(!100_u64).to_be_bytes());
      key.extend_from_slice(&(!0_u32).to_be_bytes());
      key.push(0x01);
      let val = vec![0x77_u8; 8];
      expected.push((key.clone(), val.clone()));
      builder
        .push(&key, EntryKind::Put, &val)
        .map_err(|e| format!("push {i}: {e}"))?;
    }
    let built = builder.finish().map_err(|e| format!("finish: {e}"))?;
    let filter_len = built.footer.filter_len;
    if filter_len <= 64 * 1024 {
      return test_fail(format!("expected filter_len > 64 KiB, got {filter_len}"));
    }

    let sst_key = sst_obj_key(scope, SstId(1)).map_err(|e| format!("sst key: {e}"))?;
    obj
      .put(&sst_key, &built.bytes, PutCond::if_absent())
      .await
      .map_err(|e| format!("put sst 1: {e}"))?;

    // Build a second > 64 KiB-filter SST whose index also escapes the 64 KiB tail window by
    // expanding the final separator key past 64 KiB, forcing coalesced filter_hdr + index reads.
    let idx_start = built.footer.index_off as usize;
    let idx_end = idx_start + built.footer.index_len as usize;
    let mut pad_idx = SstIndex::decode_checked(&built.bytes[idx_start..idx_end])
      .map_err(|e| format!("decode idx: {e}"))?;
    if let Some(last) = pad_idx.entry_li.last_mut() {
      last.sep_key = vec![b'z'; 70_000];
    }
    let pad_idx_bytes = pad_idx
      .encode_checked()
      .map_err(|e| format!("encode idx: {e}"))?;
    let mut padded = Vec::with_capacity(idx_start + pad_idx_bytes.len() + FOOTER_LEN);
    padded.extend_from_slice(&built.bytes[..idx_start]);
    padded.extend_from_slice(&pad_idx_bytes);
    let mut pad_footer = built.footer;
    pad_footer.index_len =
      u32::try_from(pad_idx_bytes.len()).map_err(|e| format!("idx len: {e}"))?;
    padded.extend_from_slice(&pad_footer.encode());
    let sst_key2 = sst_obj_key(scope, SstId(2)).map_err(|e| format!("sst key 2: {e}"))?;
    obj
      .put(&sst_key2, &padded, PutCond::if_absent())
      .await
      .map_err(|e| format!("put sst 2: {e}"))?;

    publish_manifest(
      &obj,
      shard_id,
      vec![
        SstMeta::new(
          1,
          0,
          built.min_key.clone(),
          built.max_key.clone(),
          built.bytes.len() as u64,
          built.entry_cnt,
          FilterKeyDomain::UserKeyPrefix,
        ),
        SstMeta::new(
          2,
          1,
          built.min_key,
          built.max_key,
          padded.len() as u64,
          built.entry_cnt,
          FilterKeyDomain::UserKeyPrefix,
        ),
      ],
    )
    .await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    let job = store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(shard_id),
        input_sst_li: vec![SstId(1), SstId(2)],
        target_level: 1,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1)), (1, SstId(2))],
        now_ms: 100,
      })
      .await
      .map_err(|e| format!("plan: {e}"))?;

    obj.reset();
    let tier_cfg = TierCompactCfg::default();
    let (out_bytes, report) = stream_compact_with_tier_and_usage(
      &store,
      &job,
      CompactStreamCfg {
        worker_id: "w-os5-26-filter",
        bottommost_level: 6,
        tier_cfg: Some(&tier_cfg),
        key_range: None,
      },
      &NoopClassifier,
      |_| {},
    )
    .await
    .map_err(|e| format!("compact: {e}"))?
    .ok_or_else(|| String::from("expected compacted output"))?;

    if obj.sst_head_cnt.get() != 0 || obj.sst_get_cnt.get() != 0 {
      return test_fail("expected head==0 and get==0 for large-filter SSTs");
    }
    let lens = obj.sst_range_lens.borrow().clone();
    if lens.contains(&(FILTER_HEADER_LEN as u32)) {
      return test_fail(format!(
        "unexpected isolated {FILTER_HEADER_LEN}-byte range_read in {lens:?}"
      ));
    }
    if report.entry_cnt != expected.len() {
      return test_fail("deduplicated entry count mismatch");
    }
    let out_footer =
      SstFooter::decode(&out_bytes[out_bytes.len() - FOOTER_LEN..]).map_err(|e| format!("{e}"))?;
    let out_filter = SstFilterRef::decode(
      &out_bytes[out_footer.filter_off as usize
        ..out_footer.filter_off as usize + out_footer.filter_len as usize],
    )
    .map_err(|e| format!("decode out filter: {e}"))?;
    if out_filter.key_domain() != FilterKeyDomain::UserKeyPrefix {
      return test_fail("expected inherited UserKeyPrefix key domain");
    }
    Ok(LargeFilterStats {
      head_cnt: obj.sst_head_cnt.get(),
      get_cnt: obj.sst_get_cnt.get(),
      range_lens: lens,
      entry_cnt: report.entry_cnt,
      out_domain: out_filter.key_domain(),
      filter_len,
    })
  });
  assert_eq!(stats.head_cnt, 0);
  assert_eq!(stats.get_cnt, 0);
  assert!(!stats.range_lens.is_empty());
  assert!(!stats.range_lens.contains(&(FILTER_HEADER_LEN as u32)));
  assert_eq!(stats.entry_cnt, 9500);
  assert_eq!(stats.out_domain, FilterKeyDomain::UserKeyPrefix);
  assert!(stats.filter_len > 64 * 1024);
}

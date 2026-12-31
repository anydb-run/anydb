//! Regression tests for `OS5_21` (zombie-writer fenced delete + durable open epoch)
//! and `SF04` (`ObjReadSession` single-resolution cold point lookup in `LsmEngine`).

#[path = "session/store.rs"]
mod store;

use core::{
  error::Error,
  future::{Future, ready},
};
use std::{cell::Cell, rc::Rc};

use anydb_kv_format::{
  BlockBuilder, BuiltSst, CodecKind as FormatCodecKind, EntryKind, FilterKeyDomain, ManifestLimits,
  ManifestLoadErr, SST_TAIL_PREFETCH_BYTES, SstBuilder, SstMeta, load_manifest_with_edits,
  manifest_edit_key, manifest_edit_prefix, shard_manifest_key,
};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr, wal_key_str};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjReadSession, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq,
  StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
use store::SessionTrackObj;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

impl SessionTrackObj {
  fn reset_read_counts(&self) {
    self.open_session_cnt.set(0);
    self.session_range_cnt.set(0);
    self.raw_range_cnt.set(0);
    self.full_get_cnt.set(0);
    self.session_reads.borrow_mut().clear();
  }
}

/// Verifies every logged session range read returned the exact requested byte count
/// inside the object and returns `(read_count, total_returned_bytes)`.
fn assert_session_read_breakdown(obj: &SessionTrackObj, size_byte: u64) -> (usize, usize) {
  let reads = obj.session_reads.borrow();
  assert_eq!(
    reads.len(),
    obj.session_range_cnt.get(),
    "one breakdown entry per session range read"
  );
  let mut bytes_sum = 0_usize;
  for (idx, (range, got)) in reads.iter().enumerate() {
    assert_eq!(
      *got, range.len as usize,
      "session frame {idx} returned bytes must equal the requested range length"
    );
    let end = range.off.checked_add(u64::from(range.len));
    assert!(
      end.is_some_and(|end| end <= size_byte),
      "session frame {idx} range {range:?} exceeds object size {size_byte}"
    );
    bytes_sum += *got;
  }
  (reads.len(), bytes_sum)
}

async fn load_raw_manifest_epoch(obj: &MemObjStore, shard_id: u64) -> TestResult<u64> {
  let m_key = ObjKey::parse(&shard_manifest_key(shard_id))?;
  let prefix = manifest_edit_prefix(shard_id);
  let loaded = load_manifest_with_edits(
    shard_id,
    ManifestLimits::default(),
    || async {
      match obj.get(&m_key).await {
        Ok(raw) => Ok(Some((raw.meta.version, raw.data))),
        Err(ObjErr::NotFound) => Ok(None),
        Err(e) => Err(e),
      }
    },
    |after_seq| {
      let pfx = prefix.clone();
      async move {
        let mut cursor =
          (after_seq > 0).then(|| ListCursor::new(manifest_edit_key(shard_id, after_seq)));
        let mut edits = Vec::new();
        loop {
          let page = obj
            .list_page(&ListPageReq {
              prefix: pfx.clone().into_boxed_str(),
              start_after: cursor.take(),
              limit: 64,
            })
            .await?;
          for item in page.item_li {
            if let Ok(seq) = anydb_kv_format::parse_manifest_edit_seq(&pfx, item.key.as_str()) {
              edits.push((seq, item.key));
            }
          }
          if !page.truncated {
            break;
          }
          cursor = page.next_cursor;
        }
        Ok(edits)
      }
    },
    |key| {
      let key = key.clone();
      async move {
        match obj.get(&key).await {
          Ok(raw) => Ok(Some(raw.data)),
          Err(ObjErr::NotFound) => Ok(None),
          Err(e) => Err(e),
        }
      }
    },
  )
  .await
  .map_err(|e| match e {
    ManifestLoadErr::Format(f) => format!("format error: {f}"),
    ManifestLoadErr::Storage(s) => format!("storage error: {s}"),
  })?
  .ok_or("expected persisted manifest or edit after open")?;
  Ok(loaded.manifest.epoch)
}

#[hio::test]
async fn os5_21_open_persists_epoch_durably_without_writes_and_blocks_zombie_deletes() -> TestResult
{
  let obj = SessionTrackObj::default();
  let shard_id = 71_u64;

  // 1. Fresh open with zero puts/flushes persists epoch=1 to object storage immediately.
  let mut cfg1 = LsmCfg::new(shard_id, Epoch(1));
  cfg1.durability = DurabilityMode::SyncWal;
  cfg1.manifest_checkpoint_interval = 2;
  let eng1 = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    cfg1,
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;
  assert_eq!(load_raw_manifest_epoch(&obj.inner, shard_id).await?, 1);

  // Produce sealed WAL segment + checkpointed Manifest with pruneable obsolete edits.
  eng1.put(b"k1".to_vec(), b"v1".to_vec()).await?;
  let _ = eng1.flush().await?;
  eng1.put(b"k2".to_vec(), b"v2".to_vec()).await?;
  let _ = eng1.flush().await?;
  eng1.put(b"k3".to_vec(), b"v3".to_vec()).await?;
  let _ = eng1.flush().await?;
  eng1.advance_low_watermark(4).await?;

  let wal1_key = ObjKey::parse(&wal_key_str(shard_id, 1))?;
  assert!(obj.inner.head(&wal1_key).await.is_ok());
  let edit1_key = ObjKey::parse(&manifest_edit_key(shard_id, 1))?;
  assert!(obj.inner.head(&edit1_key).await.is_ok());

  // 2. Node B opens with Epoch(2) and zero writes: persisted Manifest epoch becomes 2 immediately.
  let mut cfg2 = LsmCfg::new(shard_id, Epoch(2));
  cfg2.manifest_checkpoint_interval = 2;
  let _eng2 = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    cfg2,
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;
  assert_eq!(load_raw_manifest_epoch(&obj.inner, shard_id).await?, 2);

  // 3. Resumed zombie writer A (epoch=1) must fail with LsmErr::Fenced on WAL and edit deletes.
  assert!(matches!(
    eng1.truncate_wal_before(4).await,
    Err(LsmErr::Fenced {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  ));
  assert!(matches!(
    eng1.gc_manifest_edits().await,
    Err(LsmErr::Fenced {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  ));
  assert!(obj.inner.head(&wal1_key).await.is_ok());
  assert!(obj.inner.head(&edit1_key).await.is_ok());
  Ok(())
}

#[hio::test]
async fn sf04_cold_point_lookup_opens_single_read_session_across_all_blocks() -> TestResult {
  let obj = SessionTrackObj::default();
  let shard_id = 72_u64;

  // Build an SST > 64 KiB so filter/index/data span multiple block loads on cold get.
  let mut builder = SstBuilder::new(4096)
    .with_level(1)?
    .with_compression(FormatCodecKind::Raw);
  const RECORDS: u32 = 800;
  let want_val = format!("sf04_val_0512_{}", "x".repeat(120));
  for i in 0..RECORDS {
    let key = format!("sf04_k_{i:04}");
    let val = format!("sf04_val_{i:04}_{}", "x".repeat(120));
    builder.push(key.as_bytes(), EntryKind::Put, val.as_bytes())?;
  }
  let built = builder.finish()?;
  assert!(built.bytes.len() > 80 * 1024);
  assert_eq!(built.entry_cnt, u64::from(RECORDS), "logical record count");
  let sst_size = built.bytes.len() as u64;

  let eng = open_sf04_table(&obj, shard_id, built).await?;
  obj.reset_read_counts();
  let got = eng.get(b"sf04_k_0512").await?;
  assert_eq!(
    got.as_deref(),
    Some(want_val.as_bytes()),
    "expected one hit"
  );
  assert_eq!(
    obj.open_session_cnt.get(),
    1,
    "cold point lookup must open at most one ObjReadSession"
  );
  assert!(obj.session_range_cnt.get() >= 2);
  assert_eq!(
    obj.raw_range_cnt.get(),
    0,
    "point lookup blocks must go through ObjReadSession, not unpinned range_read"
  );
  assert_eq!(
    obj.full_get_cnt.get(),
    0,
    "point lookup must never fetch the whole SST object"
  );
  let (range_cnt, bytes_sum) = assert_session_read_breakdown(&obj, sst_size);
  assert_eq!(range_cnt, obj.session_range_cnt.get());
  assert!(
    bytes_sum >= SST_TAIL_PREFETCH_BYTES + 4096,
    "expected tail window plus at least one data block, got {bytes_sum} bytes"
  );
  let tail_off = sst_size - SST_TAIL_PREFETCH_BYTES as u64;
  {
    let reads = obj.session_reads.borrow();
    assert_eq!(
      reads[0].0.off, tail_off,
      "first frame must be the tail window"
    );
    assert_eq!(reads[0].0.len as usize, SST_TAIL_PREFETCH_BYTES);
    println!(
      "[sf04_lsm] records={} hits=1 open_sessions={} session_reads={} session_bytes={} \
       raw_range={} full_get={}",
      RECORDS,
      obj.open_session_cnt.get(),
      range_cnt,
      bytes_sum,
      obj.raw_range_cnt.get(),
      obj.full_get_cnt.get()
    );
  }

  // Subsequent warm cache hit requires zero session opens and zero origin reads.
  obj.reset_read_counts();
  assert_eq!(eng.get(b"sf04_k_0512").await?, got);
  assert_eq!(obj.open_session_cnt.get(), 0);
  assert_eq!(obj.session_range_cnt.get(), 0);
  Ok(())
}

async fn open_sf04_table<O>(
  obj: &O,
  shard_id: u64,
  built: BuiltSst,
) -> TestResult<LsmEngine<O, PlatDriver, MockHybridCache>>
where
  O: ObjStore + ObjStreamStore + Clone + 'static,
{
  let sst_key = ObjKey::parse(&format!("shard/{shard_id}/sst/{:020}", 1))?;
  let init = StreamPutInit::new(
    sst_key,
    PutCond::fence(format!("shard:{shard_id}"), Epoch(1)).with_codec(CodecKind::Raw),
  );
  let mut chunks = built.bytes.chunks(init.chunk_byte);
  let stored = obj
    .put_stream(init, || ready(Ok(chunks.next().map(<[u8]>::to_vec))))
    .await?;
  assert_eq!(stored.size_byte, built.bytes.len() as u64);
  assert_eq!(stored.codec, CodecKind::Raw);
  let sst_meta = SstMeta::new(
    1,
    1,
    built.min_key,
    built.max_key,
    built.bytes.len() as u64,
    built.entry_cnt,
    FilterKeyDomain::FullKey,
  );
  drop(built.bytes);
  // Install the table before opening the engine, so its cache starts cold.
  let manifest = anydb_kv_format::Manifest {
    shard_id,
    epoch: 1,
    edit_seq: 2,
    next_sst_id: 2,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: vec![sst_meta],
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let m_bytes = anydb_kv_format::encode_manifest(&manifest)?;
  let m_key = ObjKey::parse(&shard_manifest_key(shard_id))?;
  obj.put(&m_key, &m_bytes, PutCond::overwrite()).await?;

  let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    LsmCfg::new(shard_id, Epoch(2)),
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;

  Ok(eng)
}

#[hio::test]
async fn sf04_exact_16_mib_sst_loads_one_16_kib_data_block() -> TestResult {
  const TABLE: usize = 16 * 1024 * 1024;
  const BLOCK: usize = 16 * 1024;
  const TARGET: &[u8] = b"sf04_k_0000";
  // Account for the prefix block, entry tag, frame and checksum, not just the value.
  let mut probe = BlockBuilder::new();
  let sample = vec![0x36; BLOCK / 2];
  probe.push(TARGET, EntryKind::Put, &sample)?;
  let overhead = probe.finish()?.len() - sample.len();
  let target = vec![0x36; BLOCK - overhead];
  let filler = vec![0x7c; 32 * 1024 - 64];
  let build = |last_len: usize| -> TestResult<BuiltSst> {
    let mut builder = SstBuilder::new(BLOCK)
      .with_level(1)?
      .with_compression(FormatCodecKind::Raw);
    builder.push(TARGET, EntryKind::Put, &target)?;
    for i in 1..511 {
      builder.push(format!("sf04_k_{i:04}").as_bytes(), EntryKind::Put, &filler)?;
    }
    builder.push(b"sf04_k_0511", EntryKind::Put, &vec![0x91; last_len])?;
    Ok(builder.finish()?)
  };
  // Adjust the final value for the actual encoded filter and index without padding the file.
  let measured = build(filler.len())?.bytes.len();
  let built = build(filler.len() + TABLE - measured)?;
  assert_eq!(built.bytes.len(), TABLE);
  assert_eq!(built.block_cnt, 512);
  assert_eq!(built.entry_cnt, 512, "logical record count");
  assert!(built.footer.filter_off >= (TABLE - SST_TAIL_PREFETCH_BYTES) as u64);
  let obj = SessionTrackObj::default();
  let eng = open_sf04_table(&obj, 73, built).await?;
  obj.reset_read_counts();
  let got = eng.get(TARGET).await?;
  assert_eq!(got.as_deref(), Some(target.as_slice()), "expected one hit");
  assert_eq!(obj.open_session_cnt.get(), 1);
  assert_eq!(obj.raw_range_cnt.get(), 0);
  assert_eq!(obj.full_get_cnt.get(), 0);
  assert_eq!(obj.session_range_cnt.get(), 2);
  let (range_cnt, bytes_sum) = assert_session_read_breakdown(&obj, TABLE as u64);
  assert_eq!(range_cnt, 2);
  assert_eq!(
    bytes_sum,
    SST_TAIL_PREFETCH_BYTES + BLOCK,
    "session bytes must equal tail window plus one 16 KiB data block"
  );
  {
    let reads = obj.session_reads.borrow();
    assert!(
      reads[1].0.off.is_multiple_of(BLOCK as u64),
      "hit data block frame must stay aligned to the 16 KiB block grid"
    );
    assert_eq!(reads[1].0.len as usize, BLOCK);
    assert_eq!(reads[1].1, BLOCK);
  }
  println!(
    "[sf04_lsm] records=512 hits=1 open_sessions={} session_reads={} session_bytes={} \
     data_block_off={} data_block_bytes={} raw_range={} full_get={}",
    obj.open_session_cnt.get(),
    range_cnt,
    bytes_sum,
    obj.session_reads.borrow()[1].0.off,
    obj.session_reads.borrow()[1].1,
    obj.raw_range_cnt.get(),
    obj.full_get_cnt.get()
  );
  assert_eq!(
    obj.session_reads.borrow().as_slice(),
    &[
      (
        RangeSpec {
          off: (TABLE - SST_TAIL_PREFETCH_BYTES) as u64,
          len: SST_TAIL_PREFETCH_BYTES as u32,
        },
        SST_TAIL_PREFETCH_BYTES
      ),
      (
        RangeSpec {
          off: 0,
          len: BLOCK as u32
        },
        BLOCK
      ),
    ]
  );

  obj.reset_read_counts();
  assert_eq!(eng.get(TARGET).await?.as_deref(), Some(target.as_slice()));
  assert_eq!(obj.open_session_cnt.get(), 0);
  assert_eq!(obj.session_range_cnt.get(), 0);
  assert_eq!(obj.raw_range_cnt.get(), 0);
  assert_eq!(obj.full_get_cnt.get(), 0);
  Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FaultMode {
  None,
  FlipTail,
  FlipBlock,
  ShortTail,
  ShortBlock,
}

/// Local wrapper over [`SessionTrackObj`] injecting tail-window or block faults
/// into `range_read_with_session` responses while delegating all other calls.
#[derive(Clone)]
struct FaultSessionObj {
  base: SessionTrackObj,
  fault: Rc<Cell<FaultMode>>,
}

impl FaultSessionObj {
  fn new() -> Self {
    Self {
      base: SessionTrackObj::default(),
      fault: Rc::new(Cell::new(FaultMode::None)),
    }
  }

  fn set_fault(&self, mode: FaultMode) {
    self.fault.set(mode);
  }
}

fn flip_last_byte(bytes: &mut [u8]) {
  if let Some(last) = bytes.last_mut() {
    *last ^= 0xff;
  }
}

impl ObjStreamStore for FaultSessionObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.base.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.base.get_stream(req, on_chunk).await
  }
}

impl ObjStore for FaultSessionObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.base.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.base.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.base.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.base.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.base.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.base.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.base.read_page(req).await
  }

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    self.base.prefix_empty(prefix, start_after).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.base.fence_epoch(scope, epoch).await
  }

  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    self.base.open_read_session(key).await
  }

  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    let mut bytes = self.base.range_read_with_session(session, range).await?;
    let is_tail = range.len as usize == SST_TAIL_PREFETCH_BYTES;
    match (self.fault.get(), is_tail) {
      (FaultMode::FlipTail, true) | (FaultMode::FlipBlock, false) => {
        flip_last_byte(&mut bytes);
      }
      (FaultMode::ShortTail, true) | (FaultMode::ShortBlock, false) => {
        bytes.truncate(bytes.len().saturating_sub(1));
      }
      _ => {}
    }
    Ok(bytes)
  }
}

#[hio::test]
async fn sf04_session_rejects_corrupt_and_short_reads() -> TestResult {
  const SHARD: u64 = 74;
  const RECORDS: u32 = 800;
  const TARGET: &[u8] = b"sf04_f_0512";
  let obj = FaultSessionObj::new();
  let want = format!("sf04_fv_0512_{}", "y".repeat(120));

  let mut builder = SstBuilder::new(4096)
    .with_level(1)?
    .with_compression(FormatCodecKind::Raw);
  for i in 0..RECORDS {
    let key = format!("sf04_f_{i:04}");
    let val = format!("sf04_fv_{i:04}_{}", "y".repeat(120));
    builder.push(key.as_bytes(), EntryKind::Put, val.as_bytes())?;
  }
  let built = builder.finish()?;
  assert_eq!(built.entry_cnt, u64::from(RECORDS), "logical record count");
  let sst_size = built.bytes.len() as u64;
  let eng = open_sf04_table(&obj, SHARD, built).await?;
  obj.base.reset_read_counts();
  let got = eng.get(TARGET).await?;
  assert_eq!(
    got.as_deref(),
    Some(want.as_bytes()),
    "healthy baseline hit"
  );
  assert_eq!(obj.base.open_session_cnt.get(), 1);
  assert_eq!(obj.base.full_get_cnt.get(), 0);
  assert_eq!(obj.base.raw_range_cnt.get(), 0);
  let (range_cnt, bytes_sum) = assert_session_read_breakdown(&obj.base, sst_size);
  assert!(range_cnt >= 2);
  assert!(bytes_sum >= SST_TAIL_PREFETCH_BYTES + 4096);
  drop(eng);

  // Tail-window and data-block CRC corruption plus truncated reads must all be rejected.
  for (epoch, mode) in [
    (3_u64, FaultMode::FlipTail),
    (4, FaultMode::FlipBlock),
    (5, FaultMode::ShortTail),
    (6, FaultMode::ShortBlock),
  ] {
    let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(
      LsmCfg::new(SHARD, Epoch(epoch)),
      obj.clone(),
      MockHybridCache::new(MockCacheCfg::default()),
    )
    .await?;
    obj.set_fault(mode);
    let res = eng.get(TARGET).await;
    assert!(
      res.is_err(),
      "fault {mode:?} must surface an error instead of corrupt bytes"
    );
    obj.set_fault(FaultMode::None);
  }

  // A tail-crossing session range is rejected as InvalidRange without returning bytes.
  obj.set_fault(FaultMode::None);
  let sst_key = ObjKey::parse(&format!("shard/{SHARD}/sst/{:020}", 1))?;
  let session = obj.open_read_session(&sst_key).await?;
  let tail_cross = RangeSpec {
    off: sst_size - 16,
    len: 64,
  };
  let err = obj
    .range_read_with_session(&session, tail_cross)
    .await
    .unwrap_err();
  assert!(
    matches!(err, ObjErr::InvalidRange),
    "tail-crossing session read must return InvalidRange, got {err:?}"
  );
  Ok(())
}

//! Acceptance tests for OS5_05: `read_vol_exact` / `read_vol_exact_into` across aligned & unaligned spans.

use core::error::Error;
use std::{
  cell::RefCell,
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, ObjKey, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq,
  VolKind, VolResult, VolStore,
};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-os5-05-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

type ReadLog = Rc<RefCell<Vec<(u64, usize)>>>;

#[derive(Clone)]
struct TrackReadVol {
  inner: MemVolStore,
  reads: ReadLog,
}

impl TrackReadVol {
  fn new(inner: MemVolStore) -> Self {
    Self {
      inner,
      reads: Rc::new(RefCell::new(Vec::new())),
    }
  }
}

impl VolStore for TrackReadVol {
  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.reads.borrow_mut().push((offset, buf.len()));
    self.inner.read_at(offset, buf).await
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    self.inner.write_at(offset, data).await
  }

  async fn flush(&self) -> VolResult<()> {
    self.inner.flush().await
  }

  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    self.inner.discard(offset, len).await
  }

  fn capacity_byte(&self) -> u64 {
    self.inner.capacity_byte()
  }

  async fn refresh_capacity(&self) -> VolResult<u64> {
    self.inner.refresh_capacity().await
  }

  fn align_byte(&self) -> u32 {
    self.inner.align_byte()
  }

  fn vol_kind(&self) -> VolKind {
    self.inner.vol_kind()
  }
}

#[test]
fn os5_05_read_vol_exact_and_sealed_lookup_across_aligned_and_unaligned_spans() -> TestResult {
  let dir = CleanDir(temp_root("read-vol"));
  let rt = Runtime::new()?;
  rt.block_on(async {
    let seg_bytes = 512 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096)?;
    let vol = TrackReadVol::new(mem);
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), seg_bytes).await?;

    // Write a large raw object (> 128 KiB) so read_raw_bitrot_range / get_stream exercise
    // `read_vol_exact` across aligned and unaligned device offsets.
    let raw_key = ObjKey::parse("os5/raw-large")?;
    let payload: Vec<u8> = (0..(160 * 1024))
      .map(|i| ((i * 13 + 7) & 0xFF) as u8)
      .collect();
    store
      .put(
        &raw_key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;

    let aligned = store
      .range_read(&raw_key, RangeSpec { off: 0, len: 8192 })
      .await?;
    assert_eq!(aligned, &payload[..8192]);

    let unaligned = store
      .range_read(&raw_key, RangeSpec { off: 17, len: 5003 })
      .await?;
    assert_eq!(unaligned, &payload[17..5020]);

    let mut streamed = Vec::with_capacity(payload.len());
    let streamed_len = store
      .get_stream(
        StreamGetReq {
          chunk_byte: 32 * 1024,
          ..StreamGetReq::new(raw_key.clone())
        },
        |chunk| {
          streamed.extend_from_slice(&chunk);
          async { Ok(()) }
        },
      )
      .await?;
    assert_eq!(streamed_len, payload.len() as u64);
    assert_eq!(streamed, payload);

    // Seal active segment and exercise `lookup_segment_seal` (`read_vol_exact_into` scratch reuse).
    let sealed_id = store.seal_active_segment().await?;
    vol.reads.borrow_mut().clear();
    let hit = store.lookup_sealed_segment(sealed_id, &raw_key).await?;
    assert!(hit.is_some());
    assert_eq!(vol.reads.borrow().len(), 2);

    let miss_key = ObjKey::parse("os5/missing")?;
    let miss = store.lookup_sealed_segment(sealed_id, &miss_key).await?;
    assert!(miss.is_none());
    Ok(())
  })
}

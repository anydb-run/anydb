//! SF05 regression tests: 128 KiB block-level 4 B CRC32C trailer on Raw large objects,
//! aligned sub-block `DiskObjStore::range_read` without reading whole object, and 1-bit flip detection.

use std::{
  cell::{Cell, RefCell},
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
  ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, RangeSpec,
  StreamGetReq, VolKind, VolResult, VolStore,
};
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-sf05-bitrot-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

type ReadSpanLog = Rc<RefCell<Vec<(u64, usize)>>>;

#[derive(Clone)]
struct CountingVol {
  inner: MemVolStore,
  read_spans: ReadSpanLog,
  read_bytes: Rc<Cell<usize>>,
}

impl CountingVol {
  fn new(inner: MemVolStore) -> Self {
    Self {
      inner,
      read_spans: Rc::new(RefCell::new(Vec::new())),
      read_bytes: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.read_spans.borrow_mut().clear();
    self.read_bytes.set(0);
  }

  fn total_read_bytes(&self) -> usize {
    self.read_bytes.get()
  }
}

impl VolStore for CountingVol {
  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.read_spans.borrow_mut().push((offset, buf.len()));
    self.read_bytes.set(self.read_bytes.get() + buf.len());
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
fn sf05_raw_128k_block_bitrot_range_read_aligned_and_detects_single_bit_flip() {
  let dir = CleanDir(temp_root("bitrot"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let seg_bytes = 4 * 1024 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096).unwrap();
    let vol = CountingVol::new(mem.clone());
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), seg_bytes)
      .await
      .unwrap();

    // 1 MiB Raw object = 8 * 128 KiB blocks.
    let total_len = 1024 * 1024_usize;
    let payload: Vec<u8> = (0..total_len)
      .map(|i| ((i * 53 + 19) & 0xff) as u8)
      .collect();
    let key = ObjKey::parse("sf05/raw-1mib").unwrap();
    store
      .put(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    let entry = store.catalog_entry(&key).await.unwrap().unwrap();
    // 8 blocks * 4 B CRC32C = 32 B trailer overhead (~0.003%).
    assert_eq!(entry.stored_len as usize, total_len + 8 * 4);

    // 16 KiB sub-block range_read inside block #3 [384 KiB .. 512 KiB).
    let off = 3 * 128 * 1024 + 8192;
    let len = 16 * 1024;
    vol.reset();
    let sub = store
      .range_read(
        &key,
        RangeSpec {
          off: off as u64,
          len: len as u32,
        },
      )
      .await
      .unwrap();
    assert_eq!(sub, payload[off..off + len]);
    // Must only read header/key + hit 128 KiB block + 4 KiB CRC trailer page (<< 1 MiB).
    assert!(
      vol.total_read_bytes() <= 160 * 1024,
      "16 KiB sub-block range_read amplified to {} bytes",
      vol.total_read_bytes()
    );

    // Locate physical frame payload offset on MemVolStore.
    let frame_abs = SUPERBLOCK_GUARD_SIZE as u64 + (entry.vol_id - 1) * seg_bytes + entry.offset;
    let payload_abs = frame_abs + 32 + u64::from(entry.key_len);

    // Corrupt 1 bit in UNHIT block #0: range_read on block #3 must STILL succeed.
    let unhit_abs = payload_abs + 100;
    let align_off_0 = (unhit_abs / 4096) * 4096;
    let mut blk0_page = vec![0_u8; 4096];
    mem.read_at(align_off_0, &mut blk0_page).await.unwrap();
    blk0_page[(unhit_abs - align_off_0) as usize] ^= 0x01;
    mem.write_at(align_off_0, &blk0_page).await.unwrap();

    let sub_ok = store
      .range_read(
        &key,
        RangeSpec {
          off: off as u64,
          len: len as u32,
        },
      )
      .await
      .unwrap();
    assert_eq!(sub_ok, payload[off..off + len]);

    // Corrupt 1 bit inside the HIT 16 KiB sub-range of block #3: must fail with Corrupt.
    let hit_abs = payload_abs + off as u64 + 123;
    let align_off_hit = (hit_abs / 4096) * 4096;
    let mut blk3_page = vec![0_u8; 4096];
    mem.read_at(align_off_hit, &mut blk3_page).await.unwrap();
    blk3_page[(hit_abs - align_off_hit) as usize] ^= 0x80;
    mem.write_at(align_off_hit, &blk3_page).await.unwrap();

    let err = store
      .range_read(
        &key,
        RangeSpec {
          off: off as u64,
          len: len as u32,
        },
      )
      .await
      .unwrap_err();
    assert!(
      matches!(err, ObjErr::Corrupt { .. }),
      "expected Corrupt on 1-bit flip in hit block, got {err:?}"
    );
  });
}

#[test]
fn rv54_03_stream_get_range_verifies_block_bitrot_before_delivering_bytes() {
  let dir = CleanDir(temp_root("rv54-03-stream-bitrot"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let seg_bytes = 2 * 1024 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096).unwrap();
    let vol = CountingVol::new(mem.clone());
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), seg_bytes)
      .await
      .unwrap();

    // 384 KiB Raw object = 3 * 128 KiB bitrot-protected blocks.
    let total_len = 384 * 1024_usize;
    let payload: Vec<u8> = (0..total_len)
      .map(|i| ((i * 37 + 11) & 0xff) as u8)
      .collect();
    let key = ObjKey::parse("rv54/stream-384k").unwrap();
    store
      .put(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    // Healthy streamed subrange inside block #1 must read <= 160 KiB and match slice.
    let off = 128 * 1024 + 4096;
    let len = 16 * 1024;
    vol.reset();
    let mut good_out = Vec::new();
    let good_n = store
      .get_stream(
        StreamGetReq {
          range: Some(RangeSpec {
            off: off as u64,
            len: len as u32,
          }),
          chunk_byte: 4096,
          ..StreamGetReq::new(key.clone())
        },
        |chunk| {
          good_out.extend_from_slice(&chunk);
          async { Ok(()) }
        },
      )
      .await
      .unwrap();
    assert_eq!(good_n, len as u64);
    assert_eq!(good_out, payload[off..off + len]);
    assert!(
      vol.total_read_bytes() <= 160 * 1024,
      "stream_get range amplified to {} bytes",
      vol.total_read_bytes()
    );

    // Flip 1 bit in middle 128 KiB block #1 and verify stream_get returns Corrupt with 0 delivered bytes.
    let entry = store.catalog_entry(&key).await.unwrap().unwrap();
    let frame_abs = SUPERBLOCK_GUARD_SIZE as u64 + (entry.vol_id - 1) * seg_bytes + entry.offset;
    let payload_abs = frame_abs + 32 + u64::from(entry.key_len);
    let bit_abs = payload_abs + off as u64 + 77;
    let page_off = (bit_abs / 4096) * 4096;
    let mut page = vec![0_u8; 4096];
    mem.read_at(page_off, &mut page).await.unwrap();
    page[(bit_abs - page_off) as usize] ^= 0x04;
    mem.write_at(page_off, &page).await.unwrap();

    let delivered = Rc::new(Cell::new(0_usize));
    let delivered_ref = Rc::clone(&delivered);
    let err = store
      .get_stream(
        StreamGetReq {
          range: Some(RangeSpec {
            off: off as u64,
            len: len as u32,
          }),
          chunk_byte: 4096,
          ..StreamGetReq::new(key)
        },
        |chunk| {
          delivered_ref.set(delivered_ref.get() + chunk.len());
          async { Ok(()) }
        },
      )
      .await
      .unwrap_err();
    assert!(
      matches!(err, ObjErr::Corrupt { .. }),
      "expected Corrupt from stream_get range on 1-bit flip, got {err:?}"
    );
    assert_eq!(
      delivered.get(),
      0,
      "stream_get must not emit unverified corrupted bytes"
    );
  });
}

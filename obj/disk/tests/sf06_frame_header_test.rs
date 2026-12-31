//! Regression tests for SF06:
//! 32B zero-copy `FrameHeader` layout, full-record CRC32C coverage over `key_bytes`,
//! and zero-copy `AlignedVolStore` I/O on `RawBlockVol` and `DirSegVol`.

use core::{error::Error, mem::size_of};
use std::{
  env::temp_dir,
  fs::{self, OpenOptions},
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  DiskCfg, DiskObjStore, SyncPolicy,
  seg_proto::{
    FRAME_FLAG_HIGH_ENTROPY, FRAME_MAGIC, FRAME_PROTO_VERSION, FrameHeader, FrameMeta,
    SUPERBLOCK_GUARD_SIZE, SegProtoErr,
  },
  vol::{AlignedVolStore, DirSegVol, RawBlockVol, dir::DEFAULT_DIR_SEG_BYTES},
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec, StreamClass, VolErr,
  VolStore,
};
use hio::Runtime;
use hio_buf::{ALIGN_16K, AlignedBuf, io_align};
use zerocopy::IntoBytes;

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-sf06-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

async fn write_then_read_aligned<V: AlignedVolStore>(
  vol: &V,
  offset: u64,
  len: usize,
  seed: u8,
) -> Result<(), Box<dyn Error>> {
  let align = (vol.align_byte() as usize).max(ALIGN_16K);
  let mut wbuf = AlignedBuf::try_with_zeroed_align(len, align)?;
  for (idx, b) in wbuf.as_mut_slice()[..len].iter_mut().enumerate() {
    *b = seed.wrapping_add((idx % 251) as u8);
  }
  let (wres, wback) = vol.write_aligned(offset, wbuf, len).await;
  assert_eq!(wres?, len);
  assert_eq!(wback.cap(), len);
  vol.flush().await?;

  let rbuf = AlignedBuf::try_with_zeroed_align(len, align)?;
  let (rres, rback) = vol.read_aligned(offset, rbuf, len).await;
  assert_eq!(rres?, len);
  assert_eq!(&rback.as_slice()[..len], &wback.as_slice()[..len]);
  Ok(())
}

#[test]
fn sf06_frame_header_is_32b_and_detects_any_key_bitflip() -> TestResult {
  let key = b"sf06/tenant-a/object-key-0001";
  let payload = b"frame-body-protected-by-single-record-crc32c";
  let hdr = FrameHeader::new(
    FrameMeta {
      key_len: key.len() as u16,
      codec: CodecKind::Raw,
      stream_class: StreamClass::Fresh,
      tier_id: 0,
      dict_id: 0,
      flags: FRAME_FLAG_HIGH_ENTROPY,
      raw_len: payload.len() as u32,
    },
    key,
    payload,
  );
  let hdr_bytes = hdr.as_bytes();
  assert_eq!(&hdr_bytes[..4], &FRAME_MAGIC);
  assert_eq!(
    u16::from_le_bytes([hdr_bytes[4], hdr_bytes[5]]),
    FRAME_PROTO_VERSION
  );
  let decoded = FrameHeader::decode(hdr_bytes)?;
  assert_eq!(decoded.verify_record(key, payload), Ok(()));

  // Flipping any single bit across every byte of `key_bytes` must fail CRC verification.
  let mut corrupt_key = *key;
  for byte_idx in 0..corrupt_key.len() {
    for bit in 0..8_u8 {
      corrupt_key[byte_idx] ^= 1_u8 << bit;
      assert_eq!(
        decoded.verify_record(&corrupt_key, payload),
        Err(SegProtoErr::ChecksumMismatch)
      );
      corrupt_key[byte_idx] ^= 1_u8 << bit;
    }
  }

  // End-to-end on-disk verification: corrupting 1 bit of stored key fails DiskObjStore reads.
  let dir = CleanDir(temp_root("key-flip"));
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k = ObjKey::parse("sf06/on-disk/key-bitflip")?;
    let body = vec![0x42_u8; 4096];
    store.put(&k, &body, PutCond::if_absent()).await?;
    let entry = store.catalog_entry(&k).await?.ok_or("missing entry")?;
    assert_eq!(entry.vol_id, 1);
    drop(store);

    let seg_path = dir.0.join("segments").join("seg_000000.dat");
    let mut seg_raw = fs::read(&seg_path)?;
    let frame_abs = SUPERBLOCK_GUARD_SIZE + entry.offset as usize;
    let key_off = frame_abs + size_of::<FrameHeader>();
    seg_raw[key_off + 3] ^= 0x04;
    fs::write(&seg_path, &seg_raw)?;

    let reopened = DiskObjStore::open(cfg).await?;
    let get_err = reopened.get(&k).await.err();
    assert!(
      matches!(get_err, Some(ObjErr::Corrupt { .. })),
      "expected ObjErr::Corrupt on key bitflip get, got {get_err:?}"
    );
    let range_err = reopened
      .range_read(&k, RangeSpec { off: 0, len: 64 })
      .await
      .err();
    assert!(
      matches!(range_err, Some(ObjErr::Corrupt { .. })),
      "expected ObjErr::Corrupt on key bitflip range_read, got {range_err:?}"
    );
    Ok(())
  }))
}

#[test]
fn sf06_aligned_vol_store_zero_copy_raw_and_dir_roundtrip() -> TestResult {
  let dir = CleanDir(temp_root("aligned-vol"));
  fs::create_dir_all(&dir.0)?;

  let raw_img = dir.0.join("raw_vol.img");
  let raw_file = OpenOptions::new()
    .create(true)
    .read(true)
    .write(true)
    .truncate(true)
    .open(&raw_img)?;
  raw_file.set_len(1024 * 1024)?;
  drop(raw_file);

  let seg_dir = dir.0.join("dir_seg");
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let raw_vol = RawBlockVol::open(&raw_img).await?;
    write_then_read_aligned(&raw_vol, 0, 16 * 1024, 0x31).await?;

    // Undersized AlignedBuf must be returned intact with an explicit error.
    let small_buf = AlignedBuf::try_with_zeroed_align(4096, ALIGN_16K)?;
    let (short_err, returned_buf) = raw_vol.write_aligned(0, small_buf, 16 * 1024).await;
    assert!(matches!(short_err, Err(VolErr::Backend(_))));
    assert_eq!(returned_buf.cap(), 4096);

    // Oversized buffer pool capacity (`cap >= len`) works seamlessly on smaller aligned I/O.
    let mut bounce_read = vec![0_u8; raw_vol.align_byte() as usize];
    assert_eq!(
      raw_vol.read_at(0, &mut bounce_read).await?,
      bounce_read.len()
    );
    assert_eq!(bounce_read[0], 0x31);

    let page = io_align();
    let dir_vol =
      DirSegVol::open(&seg_dir, page as u32, DEFAULT_DIR_SEG_BYTES, 1024 * 1024).await?;
    write_then_read_aligned(&dir_vol, page as u64, page.max(ALIGN_16K), 0x7A).await?;

    let mut dir_bounce = vec![0_u8; page];
    assert_eq!(dir_vol.read_at(page as u64, &mut dir_bounce).await?, page);
    assert_eq!(dir_bounce[0], 0x7A);
    Ok(())
  }))
}

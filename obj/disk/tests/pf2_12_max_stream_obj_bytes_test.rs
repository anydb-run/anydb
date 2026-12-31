//! PF2_12: verifies `ObjStore::max_stream_obj_bytes` exact bounds on `DiskObjStore` across segment sizes.

use core::error::Error;
use std::{
  cell::Cell,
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
  ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, StreamGetReq,
  StreamPutInit,
};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

const CHUNK_BYTE: usize = 256 * 1024;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-pf2-12-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[inline]
fn pattern_byte(idx: usize) -> u8 {
  ((idx.wrapping_mul(131).wrapping_add(17)) & 0xff) as u8
}

fn fill_pattern(offset: usize, len: usize) -> Vec<u8> {
  (offset..offset + len).map(pattern_byte).collect()
}

async fn stream_put_pattern(
  store: &DiskObjStore<MemVolStore>,
  key: ObjKey,
  total_len: u64,
  chunk_byte: usize,
) -> Result<u64, ObjErr> {
  let sent = Rc::new(Cell::new(0_u64));
  let meta = store
    .put_stream(
      StreamPutInit {
        chunk_byte,
        ..StreamPutInit::new(key, PutCond::if_absent().with_codec(CodecKind::Raw))
          .with_checksum_alg(ChecksumAlg::Crc32c)
      },
      || {
        let off = sent.get();
        let next = if off < total_len {
          let take =
            usize::try_from((total_len - off).min(chunk_byte as u64)).unwrap_or(chunk_byte);
          sent.set(off + take as u64);
          Some(fill_pattern(off as usize, take))
        } else {
          None
        };
        async move { Ok(next) }
      },
    )
    .await?;
  Ok(meta.size_byte)
}

async fn verify_stream_pattern(
  store: &DiskObjStore<MemVolStore>,
  key: ObjKey,
  expected_len: u64,
  chunk_byte: usize,
) -> Result<(), ObjErr> {
  let seen = Rc::new(Cell::new(0_u64));
  let seen_ref = Rc::clone(&seen);
  let total = store
    .get_stream(
      StreamGetReq {
        chunk_byte,
        ..StreamGetReq::new(key)
      },
      |chunk| {
        let seen_ref = Rc::clone(&seen_ref);
        async move {
          let off = seen_ref.get() as usize;
          for (idx, &byte) in chunk.iter().enumerate() {
            let want = pattern_byte(off + idx);
            if byte != want {
              return Err(ObjErr::Corrupt {
                expected: u32::from(want),
                actual: u32::from(byte),
              });
            }
          }
          seen_ref.set((off + chunk.len()) as u64);
          Ok(())
        }
      },
    )
    .await?;
  if total != expected_len || seen.get() != expected_len {
    return Err(ObjErr::Corrupt {
      expected: expected_len as u32,
      actual: total as u32,
    });
  }
  Ok(())
}

async fn assert_exact_segment_limit(tag: &str, seg_bytes: u64, expected_cap: u64) -> TestResult {
  let dir = CleanDir(temp_root(tag));
  let total_bytes = SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes;
  let mem = MemVolStore::new(total_bytes, 4096)?;
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
  let cap = store
    .max_stream_obj_bytes()
    .ok_or("DiskObjStore must report Some(max_stream_obj_bytes)")?;
  assert_eq!(
    cap, expected_cap,
    "segment {tag} ({seg_bytes} B) cap mismatch"
  );

  // Seed a small frame so active_seg_off > SEGMENT_HEADER_LEN and put_stream must rotate.
  let anchor_key = ObjKey::parse("pf2_12/anchor")?;
  store
    .put(
      &anchor_key,
      &[0x5A_u8; 512],
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await?;

  let chunk_sz = CHUNK_BYTE.min(cap as usize).max(4096);
  let max_key = ObjKey::parse(&"k".repeat(usize::from(u16::MAX)))?;
  let written = stream_put_pattern(&store, max_key.clone(), cap, chunk_sz).await?;
  assert_eq!(written, cap);
  verify_stream_pattern(&store, max_key.clone(), cap, chunk_sz).await?;

  // With the max-length key reserve, cap + 1 must fail rotate_with_reserve_locked cleanly.
  let over_key = ObjKey::parse(&"m".repeat(usize::from(u16::MAX)))?;
  let err = stream_put_pattern(&store, over_key.clone(), cap + 1, chunk_sz)
    .await
    .err()
    .ok_or("expected PayloadTooLarge for cap + 1 with max key")?;
  assert!(
    matches!(err, ObjErr::PayloadTooLarge { .. }),
    "expected PayloadTooLarge, got {err:?}"
  );
  assert!(matches!(store.head(&over_key).await, Err(ObjErr::NotFound)));

  // Normal keys at `cap` also succeed and persist across reopen.
  let short_key = ObjKey::parse("pf2_12/short-max")?;
  let short_written = stream_put_pattern(&store, short_key.clone(), cap, chunk_sz).await?;
  assert_eq!(short_written, cap);

  drop(store);
  let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?;
  verify_stream_pattern(&reopened, max_key, cap, chunk_sz).await?;
  verify_stream_pattern(&reopened, short_key, cap, chunk_sz).await?;
  Ok(())
}

#[test]
fn pf2_12_max_stream_obj_bytes_16m_and_1m_segments() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // 16 MiB default segment: 16 MiB - 64 - 32 - 65535 - 128 = 16,711,457; 128 blocks * 4 = 512.
    assert_exact_segment_limit("seg-16m", 16 * 1024 * 1024, 16_710_945).await?;
    // 1 MiB small segment: 1 MiB - 64 - 32 - 65535 - 128 = 982,817; 8 blocks * 4 = 32.
    assert_exact_segment_limit("seg-1m", 1024 * 1024, 982_785).await?;
    Ok(())
  }))
}

#[test]
fn pf2_12_max_stream_obj_bytes_bitrot_boundary_and_tiny_segments() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // 192 KiB (<= 128 KiB payload budget, no bitrot trailer): 196,608 - 65,759 = 130,849.
    assert_exact_segment_limit("seg-192k", 192 * 1024, 130_849).await?;
    // 256 KiB (> 128 KiB payload budget, 2 bitrot blocks = 8 B trailer): 262,144 - 65,759 - 8 = 196,377.
    assert_exact_segment_limit("seg-256k", 256 * 1024, 196_377).await?;

    // Tiny 64 KiB segment cannot accommodate a max-length key and frame/seal reserves.
    let dir = CleanDir(temp_root("seg-64k"));
    let seg_bytes = 64 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096)?;
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let tiny = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?;
    assert_eq!(tiny.max_stream_obj_bytes(), Some(0));
    Ok(())
  }))
}

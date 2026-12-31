//! Regression tests for OS5_15: bounded-memory streaming `put_stream` above `MAX_SMALL_OBJ_BYTE`,
//! compression spill above `STREAM_COMPRESS_CAP`, mid-stream error/cancellation rollback, and segment rotation.

use core::{
  error::Error,
  future::{Future, poll_fn},
  pin::Pin,
  task::{Context, Poll, Waker},
};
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
  ChecksumAlg, CodecKind, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond,
  RangeSpec, StreamGetReq, StreamPutInit, VolStore,
};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-os5-15-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn fill_pattern(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|i| ((i.wrapping_mul(31).wrapping_add(usize::from(seed))) & 0xff) as u8)
    .collect()
}

async fn read_all_stream(
  store: &DiskObjStore<MemVolStore>,
  key: &ObjKey,
  range: Option<RangeSpec>,
  chunk_byte: usize,
) -> Result<Vec<u8>, ObjErr> {
  let out = Rc::new(RefCell::new(Vec::new()));
  let out_ref = Rc::clone(&out);
  store
    .get_stream(
      StreamGetReq {
        range,
        chunk_byte,
        ..StreamGetReq::new(key.clone())
      },
      |chunk| {
        let out_ref = Rc::clone(&out_ref);
        async move {
          out_ref.borrow_mut().extend_from_slice(&chunk);
          Ok(())
        }
      },
    )
    .await?;
  let bytes = out.borrow().clone();
  Ok(bytes)
}

#[test]
fn os5_15_put_stream_exceeds_small_obj_limit_and_spills_compress_threshold() -> TestResult {
  let dir = CleanDir(temp_root("large-and-spill"));
  let seg_bytes = 16 * 1024 * 1024_u64;
  let total_bytes = SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes;
  let mem = MemVolStore::new(total_bytes, 4096)?;
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;

    // 1. Stream an 8 MiB Raw object (> MAX_SMALL_OBJ_BYTE = 4 MiB) with irregular final chunk.
    let large_len = MAX_SMALL_OBJ_BYTE * 2 + 137;
    let large_data = fill_pattern(17, large_len);
    let large_key = ObjKey::parse("os5_15/large-8m")?;
    let chunk_sz = 256 * 1024_usize;
    let mut offset = 0_usize;
    let (locks_before, _) = store.lock_and_probe_stats();
    let large_meta = store
      .put_stream(
        StreamPutInit {
          chunk_byte: chunk_sz,
          ..StreamPutInit::new(
            large_key.clone(),
            PutCond::if_absent().with_codec(CodecKind::Raw),
          )
          .with_checksum_alg(ChecksumAlg::Crc32c)
        },
        || {
          let next = if offset < large_len {
            let end = (offset + chunk_sz).min(large_len);
            let slice = large_data[offset..end].to_vec();
            offset = end;
            Some(slice)
          } else {
            None
          };
          async move { Ok(next) }
        },
      )
      .await?;
    let (locks_after, _) = store.lock_and_probe_stats();
    assert_eq!(locks_after - locks_before, 1);
    assert_eq!(large_meta.size_byte, large_len as u64);
    assert_eq!(large_meta.codec, CodecKind::Raw);
    assert_eq!(
      read_all_stream(&store, &large_key, None, 192 * 1024).await?,
      large_data
    );
    let sub_start = 3 * 1024 * 1024 + 55;
    let sub_len = 512 * 1024 + 19;
    assert_eq!(
      read_all_stream(
        &store,
        &large_key,
        Some(RangeSpec {
          off: sub_start as u64,
          len: sub_len as u32,
        }),
        64 * 1024,
      )
      .await?,
      large_data[sub_start..sub_start + sub_len]
    );

    // 2. Stream a 2 MiB repetitive payload with Lz4Fast: spills past 1 MiB threshold into Raw.
    let spill_len = 2 * 1024 * 1024_usize;
    let spill_data = vec![0x3C_u8; spill_len];
    let spill_key = ObjKey::parse("os5_15/spill-2m")?;
    let mut spill_off = 0_usize;
    let spill_meta = store
      .put_stream(
        StreamPutInit {
          chunk_byte: chunk_sz,
          ..StreamPutInit::new(
            spill_key.clone(),
            PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
          )
        },
        || {
          let next = if spill_off < spill_len {
            let end = (spill_off + chunk_sz).min(spill_len);
            let slice = spill_data[spill_off..end].to_vec();
            spill_off = end;
            Some(slice)
          } else {
            None
          };
          async move { Ok(next) }
        },
      )
      .await?;
    assert_eq!(spill_meta.codec, CodecKind::Raw);
    assert_eq!(spill_meta.size_byte, spill_len as u64);

    // 3. Stream a <= 1 MiB repetitive payload with Lz4Fast: keeps compressed storage.
    let small_len = 512 * 1024_usize;
    let small_data = vec![0x7A_u8; small_len];
    let small_key = ObjKey::parse("os5_15/small-512k")?;
    let mut small_off = 0_usize;
    let small_meta = store
      .put_stream(
        StreamPutInit {
          chunk_byte: chunk_sz,
          ..StreamPutInit::new(
            small_key.clone(),
            PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
          )
        },
        || {
          let next = if small_off < small_len {
            let end = (small_off + chunk_sz).min(small_len);
            let slice = small_data[small_off..end].to_vec();
            small_off = end;
            Some(slice)
          } else {
            None
          };
          async move { Ok(next) }
        },
      )
      .await?;
    assert_eq!(small_meta.codec, CodecKind::Lz4Fast);

    // Reopen store and verify all streamed objects survive persistence intact.
    drop(store);
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?;
    assert_eq!(
      read_all_stream(&reopened, &large_key, None, 256 * 1024).await?,
      large_data
    );
    assert_eq!(
      read_all_stream(&reopened, &spill_key, None, 128 * 1024).await?,
      spill_data
    );
    assert_eq!(
      read_all_stream(&reopened, &small_key, None, 128 * 1024).await?,
      small_data
    );
    Ok(())
  }))
}

#[test]
fn os5_15_put_stream_error_and_drop_cancel_leave_catalog_and_segment_clean() -> TestResult {
  let dir = CleanDir(temp_root("cancel-rollback"));
  let seg_bytes = 8 * 1024 * 1024_u64;
  let total_bytes = SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes;
  let mem = MemVolStore::new(total_bytes, 4096)?;
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;

    let key = ObjKey::parse("os5_15/rollback")?;
    let initial = fill_pattern(9, 13 * 1024 + 17);
    store
      .put(
        &key,
        &initial,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;

    // Mid-stream error after flushing 512 KiB of Raw payload blocks must preserve old value.
    let mut err_idx = 0_usize;
    let err = store
      .put_stream(
        StreamPutInit {
          chunk_byte: 128 * 1024,
          ..StreamPutInit::new(key.clone(), PutCond::overwrite().with_codec(CodecKind::Raw))
        },
        || {
          let cur = err_idx;
          err_idx += 1;
          async move {
            if cur < 4 {
              Ok(Some(vec![0xE1_u8; 128 * 1024]))
            } else {
              Err(ObjErr::Backend("injected stream failure".into()))
            }
          }
        },
      )
      .await
      .err()
      .ok_or("expected injected stream error")?;
    assert!(matches!(err, ObjErr::Backend(_)));
    assert_eq!(store.get(&key).await?.data, initial);

    // Mid-stream future drop after flushing 512 KiB must cleanly release lock and reclaim space.
    let cancel_key = ObjKey::parse("os5_15/cancelled")?;
    let gate_done = Rc::new(Cell::new(false));
    let emitted = Rc::new(Cell::new(0_usize));
    let mut fut = Box::pin(store.put_stream(
      StreamPutInit {
        chunk_byte: 128 * 1024,
        ..StreamPutInit::new(
          cancel_key.clone(),
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
      },
      || {
        let idx = emitted.get();
        emitted.set(idx + 1);
        let gate = Rc::clone(&gate_done);
        async move {
          if idx < 4 {
            Ok(Some(vec![0xC4_u8; 128 * 1024]))
          } else {
            poll_fn(|_cx| {
              if gate.get() {
                Poll::Ready(Ok(None))
              } else {
                Poll::Pending
              }
            })
            .await
          }
        }
      },
    ));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(matches!(Pin::as_mut(&mut fut).poll(&mut cx), Poll::Pending));
    drop(fut);

    assert!(matches!(
      store.head(&cancel_key).await,
      Err(ObjErr::NotFound)
    ));

    // Subsequent put_stream onto the same key succeeds and survives reopen.
    let replacement = fill_pattern(42, 600 * 1024 + 33);
    let mut rep_off = 0_usize;
    store
      .put_stream(
        StreamPutInit {
          chunk_byte: 128 * 1024,
          ..StreamPutInit::new(
            cancel_key.clone(),
            PutCond::if_absent().with_codec(CodecKind::Raw),
          )
        },
        || {
          let next = if rep_off < replacement.len() {
            let end = (rep_off + 128 * 1024).min(replacement.len());
            let slice = replacement[rep_off..end].to_vec();
            rep_off = end;
            Some(slice)
          } else {
            None
          };
          async move { Ok(next) }
        },
      )
      .await?;

    drop(store);
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?;
    assert_eq!(reopened.get(&key).await?.data, initial);
    assert_eq!(
      read_all_stream(&reopened, &cancel_key, None, 128 * 1024).await?,
      replacement
    );
    Ok(())
  }))
}

#[test]
fn os5_15_put_stream_relocates_partially_written_object_to_fresh_segment() -> TestResult {
  let dir = CleanDir(temp_root("relocate-seg"));
  let seg_bytes = 2 * 1024 * 1024_u64;
  let total_bytes = SUPERBLOCK_GUARD_SIZE as u64 + 6 * seg_bytes;
  let mem = MemVolStore::new(total_bytes, 4096)?;
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;

    // Fill most of segment 0 (~1.4 MiB) so the next 1.5 MiB stream starts on seg 0 and must rotate.
    let anchor_key = ObjKey::parse("os5_15/anchor")?;
    let anchor = fill_pattern(3, 1400 * 1024);
    store
      .put(
        &anchor_key,
        &anchor,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;

    let span_key = ObjKey::parse("os5_15/rotated-1500k")?;
    let span_data = fill_pattern(99, 1500 * 1024 + 77);
    let mut span_off = 0_usize;
    let span_meta = store
      .put_stream(
        StreamPutInit {
          chunk_byte: 256 * 1024,
          ..StreamPutInit::new(
            span_key.clone(),
            PutCond::if_absent().with_codec(CodecKind::Raw),
          )
        },
        || {
          let next = if span_off < span_data.len() {
            let end = (span_off + 256 * 1024).min(span_data.len());
            let slice = span_data[span_off..end].to_vec();
            span_off = end;
            Some(slice)
          } else {
            None
          };
          async move { Ok(next) }
        },
      )
      .await?;
    assert_eq!(span_meta.size_byte, span_data.len() as u64);

    let entry = store
      .catalog_entry(&span_key)
      .await?
      .ok_or("missing catalog entry after segment rotation")?;
    assert!(
      entry.vol_id >= 2,
      "streamed object must have rotated onto a fresh segment, got vol_id={}",
      entry.vol_id
    );

    drop(store);
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?;
    assert_eq!(
      read_all_stream(&reopened, &anchor_key, None, 256 * 1024).await?,
      anchor
    );
    assert_eq!(
      read_all_stream(&reopened, &span_key, None, 256 * 1024).await?,
      span_data
    );
    Ok(())
  }))
}

#[test]
fn os5_03_stream_compress_budget_boundary_tail_bitrot_and_cancel_reopen() -> TestResult {
  let dir = CleanDir(temp_root("budget-tail-cancel"));
  let seg_bytes = 8 * 1024 * 1024_u64;
  let total_bytes = SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes;
  let mem = MemVolStore::new(total_bytes, 4096)?;
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
    let compress_cap = 1024 * 1024_usize;
    let chunk_sz = 256 * 1024_usize;

    // 1. Exact 1 MiB budget (STREAM_COMPRESS_CAP) stays compressed under a single write lock.
    let exact_data = vec![0x5B_u8; compress_cap];
    let exact_key = ObjKey::parse("os5_03/compress-exact-1m")?;
    let mut exact_off = 0_usize;
    let (locks_before, _) = store.lock_and_probe_stats();
    let exact_meta = store
      .put_stream(
        StreamPutInit {
          chunk_byte: chunk_sz,
          ..StreamPutInit::new(
            exact_key.clone(),
            PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
          )
        },
        || {
          let next = if exact_off < exact_data.len() {
            let end = (exact_off + chunk_sz).min(exact_data.len());
            let slice = exact_data[exact_off..end].to_vec();
            exact_off = end;
            Some(slice)
          } else {
            None
          };
          async move { Ok(next) }
        },
      )
      .await?;
    let (locks_after, _) = store.lock_and_probe_stats();
    assert_eq!(locks_after - locks_before, 1);
    assert_eq!(exact_meta.codec, CodecKind::Lz4Fast);
    assert_eq!(exact_meta.size_byte, compress_cap as u64);

    // 2. Exceeding STREAM_COMPRESS_CAP by 1 byte spills to StreamFrameWriter as Raw under 1 lock.
    let over_data = vec![0x5B_u8; compress_cap + 1];
    let over_key = ObjKey::parse("os5_03/compress-over-1m-plus-1")?;
    let mut over_off = 0_usize;
    let (locks_before_over, _) = store.lock_and_probe_stats();
    let over_meta = store
      .put_stream(
        StreamPutInit {
          chunk_byte: chunk_sz,
          ..StreamPutInit::new(
            over_key.clone(),
            PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
          )
        },
        || {
          let next = if over_off < over_data.len() {
            let end = (over_off + chunk_sz).min(over_data.len());
            let slice = over_data[over_off..end].to_vec();
            over_off = end;
            Some(slice)
          } else {
            None
          };
          async move { Ok(next) }
        },
      )
      .await?;
    let (locks_after_over, _) = store.lock_and_probe_stats();
    assert_eq!(locks_after_over - locks_before_over, 1);
    assert_eq!(over_meta.codec, CodecKind::Raw);
    assert_eq!(over_meta.size_byte, (compress_cap + 1) as u64);

    // 3. Spilled mid-stream cancellation leaves key unpublished even after reopen.
    let cancel_spill_key = ObjKey::parse("os5_03/cancel-after-spill")?;
    let gate_done = Rc::new(Cell::new(false));
    let emitted = Rc::new(Cell::new(0_usize));
    let mut fut = Box::pin(store.put_stream(
      StreamPutInit {
        chunk_byte: chunk_sz,
        ..StreamPutInit::new(
          cancel_spill_key.clone(),
          PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
        )
      },
      || {
        let idx = emitted.get();
        emitted.set(idx + 1);
        let gate = Rc::clone(&gate_done);
        async move {
          if idx < 5 {
            Ok(Some(vec![0x9E_u8; chunk_sz]))
          } else {
            poll_fn(|_cx| {
              if gate.get() {
                Poll::Ready(Ok(None))
              } else {
                Poll::Pending
              }
            })
            .await
          }
        }
      },
    ));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(matches!(Pin::as_mut(&mut fut).poll(&mut cx), Poll::Pending));
    drop(fut);
    assert!(matches!(
      store.head(&cancel_spill_key).await,
      Err(ObjErr::NotFound)
    ));

    // 4. Reopen verifies cancelled key remains unpublished and boundary objects stay intact.
    drop(store);
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), seg_bytes).await?;
    assert!(matches!(
      reopened.head(&cancel_spill_key).await,
      Err(ObjErr::NotFound)
    ));
    assert!(matches!(
      reopened.get(&cancel_spill_key).await,
      Err(ObjErr::NotFound)
    ));
    assert_eq!(
      read_all_stream(&reopened, &exact_key, None, 128 * 1024).await?,
      exact_data
    );
    assert_eq!(
      read_all_stream(&reopened, &over_key, None, 128 * 1024).await?,
      over_data
    );

    // 5. Flip 1 bit in the 1-byte tail block (#8) of the spilled Raw object: must not deliver it.
    let over_entry = reopened
      .catalog_entry(&over_key)
      .await?
      .ok_or("missing over_key catalog entry")?;
    assert_eq!(over_entry.stored_len as usize, compress_cap + 1 + 9 * 4);
    let frame_abs =
      SUPERBLOCK_GUARD_SIZE as u64 + (over_entry.vol_id - 1) * seg_bytes + over_entry.offset;
    let tail_bit_abs = frame_abs + 32 + u64::from(over_entry.key_len) + compress_cap as u64;
    let page_off = (tail_bit_abs / 4096) * 4096;
    let mut page = vec![0_u8; 4096];
    mem.read_at(page_off, &mut page).await?;
    page[(tail_bit_abs - page_off) as usize] ^= 0x01;
    mem.write_at(page_off, &page).await?;

    let delivered = Rc::new(RefCell::new(Vec::new()));
    let delivered_ref = Rc::clone(&delivered);
    let err = reopened
      .get_stream(
        StreamGetReq {
          range: None,
          chunk_byte: 64 * 1024,
          ..StreamGetReq::new(over_key)
        },
        |chunk| {
          let out = Rc::clone(&delivered_ref);
          async move {
            out.borrow_mut().extend_from_slice(&chunk);
            Ok(())
          }
        },
      )
      .await
      .err()
      .ok_or("expected Corrupt on corrupted tail block")?;
    assert!(matches!(err, ObjErr::Corrupt { .. }));
    assert_eq!(delivered.borrow().len(), compress_cap);
    assert_eq!(*delivered.borrow(), over_data[..compress_cap]);
    Ok(())
  }))
}

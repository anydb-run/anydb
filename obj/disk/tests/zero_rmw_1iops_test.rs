//! Targeted I/O counting tests proving zero-RMW sequential appends and 1-IOPS frame reads.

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
use anydb_obj_disk::{
  DirectBypassReason, DirectTransferPlan, DiskCfg, DiskObjStore, StreamReadStats, SyncPolicy,
  seg_proto::{BITROT_BLOCK_BYTES, SUPERBLOCK_GUARD_SIZE},
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, DirectTransferProbe, ObjErr, ObjKey, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, UnsupportedPinned, VolKind, VolResult, VolStore,
};
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-zero-rmw-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

type ReadSpanList = Rc<RefCell<Vec<(u64, usize)>>>;

#[derive(Clone)]
struct CountingVol {
  inner: MemVolStore,
  reads: Rc<Cell<usize>>,
  writes: Rc<Cell<usize>>,
  read_spans: ReadSpanList,
}

impl CountingVol {
  fn new(inner: MemVolStore) -> Self {
    Self {
      inner,
      reads: Rc::new(Cell::new(0)),
      writes: Rc::new(Cell::new(0)),
      read_spans: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn reset_counts(&self) {
    self.reads.set(0);
    self.writes.set(0);
    self.read_spans.borrow_mut().clear();
  }

  fn read_cnt(&self) -> usize {
    self.reads.get()
  }

  fn write_cnt(&self) -> usize {
    self.writes.get()
  }
}

impl VolStore for CountingVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.reads.set(self.reads.get() + 1);
    self.read_spans.borrow_mut().push((offset, buf.len()));
    self.inner.read_at(offset, buf).await
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    self.writes.set(self.writes.get() + 1);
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
fn sequential_appends_issue_zero_rmw_reads_and_get_issues_one_aligned_read() {
  let dir = CleanDir(temp_root("seq-1iops"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let seg_bytes = 64 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096).unwrap();
    let vol = CountingVol::new(mem);
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };

    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol.clone(), seg_bytes)
      .await
      .unwrap();

    // Sequential unaligned appends across multiple 4 KiB pages (Raw + Lz4Fast) must do 0 read_at.
    vol.reset_counts();
    let mut keys = Vec::new();
    let mut payloads = Vec::new();
    for i in 0..16_usize {
      let key = ObjKey::parse(&format!("seq/obj-{i:02}")).unwrap();
      let payload: Vec<u8> = if i % 4 == 0 {
        vec![b'A' + (i as u8); 10 * 1024 + i * 37]
      } else {
        (0..(300 + i * 193))
          .map(|j| ((j * 17 + i * 31) & 0xff) as u8)
          .collect()
      };
      let cond = if i % 4 == 0 {
        PutCond::if_absent().with_codec(CodecKind::Lz4Fast)
      } else {
        PutCond::if_absent()
      };
      store.put(&key, &payload, cond).await.unwrap();
      keys.push(key);
      payloads.push(payload);
    }
    assert_eq!(
      vol.read_cnt(),
      0,
      "sequential appends must perform 0 RMW reads"
    );
    assert_eq!(
      vol.write_cnt(),
      16,
      "each append must perform exactly 1 aligned write"
    );

    // Rotate to fresh segment and verify subsequent appends also perform 0 RMW reads.
    store.seal_active_segment().await.unwrap();
    vol.reset_counts();
    for i in 0..6_usize {
      let key = ObjKey::parse(&format!("seq/seg1-{i:02}")).unwrap();
      let payload = vec![0x55_u8.wrapping_add(i as u8); 1500 + i * 111];
      store
        .put(&key, &payload, PutCond::if_absent())
        .await
        .unwrap();
      keys.push(key);
      payloads.push(payload);
    }
    assert_eq!(
      vol.read_cnt(),
      0,
      "appends on rotated segment must perform 0 RMW reads"
    );
    assert_eq!(vol.write_cnt(), 6);

    // Every single get and range_read must fetch header + key + payload in exactly 1 aligned read_at.
    let align = u64::from(vol.align_byte());
    for (idx, (key, expected)) in keys.iter().zip(payloads.iter()).enumerate() {
      vol.reset_counts();
      let got = store.get(key).await.unwrap();
      assert_eq!(got.data, *expected);
      assert_eq!(vol.read_cnt(), 1, "get for {idx} must issue 1 read_at IOPS");
      {
        let spans = vol.read_spans.borrow();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].0 % align, 0);
        assert_eq!(spans[0].1 as u64 % align, 0);
      }

      vol.reset_counts();
      let sub = store
        .range_read(key, RangeSpec { off: 17, len: 123 })
        .await
        .unwrap();
      assert_eq!(sub, expected[17..140]);
      assert_eq!(
        vol.read_cnt(),
        1,
        "range_read for {idx} must issue 1 read_at IOPS"
      );
    }

    // Reopen store: get remains 1 IOPS, first unaligned append warms tail (<=1 read), then 0 reads.
    drop(store);
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), seg_bytes)
      .await
      .unwrap();

    vol.reset_counts();
    assert_eq!(reopened.get(&keys[0]).await.unwrap().data, payloads[0]);
    assert_eq!(vol.read_cnt(), 1, "reopened get must issue 1 read_at IOPS");

    vol.reset_counts();
    let k_after = ObjKey::parse("seq/after-reopen-0").unwrap();
    reopened
      .put(&k_after, b"warm-tail-once", PutCond::if_absent())
      .await
      .unwrap();
    assert!(
      vol.read_cnt() <= 1,
      "first append after reopen reads at most 1 tail page"
    );

    vol.reset_counts();
    for i in 1..=5_usize {
      let k = ObjKey::parse(&format!("seq/after-reopen-{i}")).unwrap();
      let v = vec![0xA0_u8 + i as u8; 700 * i];
      reopened.put(&k, &v, PutCond::if_absent()).await.unwrap();
      assert_eq!(reopened.get(&k).await.unwrap().data, v);
    }
    // 5 gets = 5 reads, 5 appends = 0 reads -> exact total 5 reads.
    assert_eq!(vol.read_cnt(), 5);
  }));
}

#[test]
fn stream_get_never_prereads_raw_payload_and_cancels_cleanly_across_codecs() {
  let dir = CleanDir(temp_root("s09-stream-direct"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let seg_bytes = 512 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096).unwrap();
    let vol = CountingVol::new(mem);
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), seg_bytes)
      .await
      .unwrap();

    // 1. Raw object (256 KiB): first chunk must arrive BEFORE reading the rest of the object.
    let raw_key = ObjKey::parse("s09/raw_256k").unwrap();
    let raw_payload: Vec<u8> = (0..(256 * 1024))
      .map(|i| ((i * 29 + 7) & 0xff) as u8)
      .collect();
    let raw_meta = store
      .put(
        &raw_key,
        &raw_payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    vol.reset_counts();
    let first_chunk_vol_bytes = Cell::new(0_usize);
    let mut chunk_cnt = 0_usize;
    let mut streamed = Vec::with_capacity(raw_payload.len());
    let total_bytes = store
      .get_stream(
        StreamGetReq {
          chunk_byte: 4096,
          ..StreamGetReq::new(raw_key.clone())
        },
        |chunk| {
          chunk_cnt += 1;
          if chunk_cnt == 1 {
            let bytes_read_so_far: usize =
              vol.read_spans.borrow().iter().map(|(_, len)| *len).sum();
            first_chunk_vol_bytes.set(bytes_read_so_far);
          }
          streamed.extend_from_slice(&chunk);
          async { Ok(()) }
        },
      )
      .await
      .unwrap();
    assert_eq!(total_bytes, raw_payload.len() as u64);
    assert_eq!(chunk_cnt, 64);
    assert_eq!(streamed, raw_payload);
    assert_eq!(Checksum::crc32c(&streamed), raw_meta.checksum);
    // Block-level bitrot verification must read and verify block 0 (128 KiB) before delivering
    // chunk 1, while still stopping strictly before reading block 1 (256 KiB total object).
    assert!(
      first_chunk_vol_bytes.get() <= BITROT_BLOCK_BYTES + 12 * 1024,
      "get_stream pre-read {} bytes before delivering first 4 KiB chunk",
      first_chunk_vol_bytes.get()
    );

    // 2. Short-write / caller cancellation on chunk 2 aborts early without reading block 1.
    vol.reset_counts();
    let mut abort_chunks = 0_usize;
    let abort_res = store
      .get_stream(
        StreamGetReq {
          chunk_byte: 4096,
          ..StreamGetReq::new(raw_key.clone())
        },
        |_| {
          abort_chunks += 1;
          async move {
            if abort_chunks >= 2 {
              Err(ObjErr::Cancelled)
            } else {
              Ok(())
            }
          }
        },
      )
      .await;
    assert!(matches!(abort_res, Err(ObjErr::Cancelled)));
    let aborted_bytes: usize = vol.read_spans.borrow().iter().map(|(_, len)| *len).sum();
    assert!(
      aborted_bytes <= BITROT_BLOCK_BYTES + 12 * 1024,
      "cancelled get_stream read too much tail data: {aborted_bytes}"
    );
    // Subsequent full get still works with zero dangling scratch corruption.
    assert_eq!(store.get(&raw_key).await.unwrap().data, raw_payload);

    // 3. Transform digest parity across Raw, Lz4Fast, and MzstdFrame paths.
    let pattern_payload: Vec<u8> = (0..(128 * 1024))
      .map(|i| {
        b"anydb-s09-transform-parity-row-"
          .get(i % 31)
          .copied()
          .unwrap_or(b'x')
      })
      .collect();
    for (idx, codec) in [CodecKind::Raw, CodecKind::Lz4Fast, CodecKind::MzstdFrame]
      .into_iter()
      .enumerate()
    {
      let key = ObjKey::parse(&format!("s09/codec-{idx}")).unwrap();
      let meta = store
        .put(
          &key,
          &pattern_payload,
          PutCond::if_absent().with_codec(codec),
        )
        .await
        .unwrap();
      let mut out = Vec::with_capacity(pattern_payload.len());
      let n = store
        .get_stream(
          StreamGetReq {
            chunk_byte: 16 * 1024,
            ..StreamGetReq::new(key.clone())
          },
          |chunk| {
            out.extend_from_slice(&chunk);
            async { Ok(()) }
          },
        )
        .await
        .unwrap();
      assert_eq!(n, pattern_payload.len() as u64);
      assert_eq!(out, pattern_payload);
      assert_eq!(Checksum::crc32c(&out), meta.checksum);

      // Sub-range stream matches exact slice across all 3 codec paths.
      let mut sub = Vec::new();
      let sub_n = store
        .get_stream(
          StreamGetReq {
            range: Some(RangeSpec {
              off: 1234,
              len: 5000,
            }),
            chunk_byte: 2048,
            ..StreamGetReq::new(key)
          },
          |chunk| {
            sub.extend_from_slice(&chunk);
            async { Ok(()) }
          },
        )
        .await
        .unwrap();
      assert_eq!(sub_n, 5000);
      assert_eq!(sub, pattern_payload[1234..6234]);
    }
    assert_eq!(
      store.stream_read_stats(),
      StreamReadStats {
        raw_stream_cnt: 3,
        raw_stream_bytes: (256 * 1024 + 128 * 1024 + 5000) as u64,
        transform_stream_cnt: 4,
        transform_stream_bytes: ((128 * 1024 + 5000) * 2) as u64,
      }
    );
  }));
}

#[test]
fn s09_dir_seg_direct_transfer_plan_resolves_raw_file_span_and_rejects_bypass_cases() {
  let dir = CleanDir(temp_root("direct-plan"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(DiskCfg::new(dir.0.clone()))
      .await
      .unwrap();
    let raw_key = ObjKey::parse("s09/direct-raw").unwrap();
    // Exceed BITROT_BLOCK_BYTES so raw frames carry per-block bitrot trailers.
    let raw_data: Vec<u8> = (0..(BITROT_BLOCK_BYTES + 64 * 1024))
      .map(|i| ((i * 73 + 17) & 0xff) as u8)
      .collect();
    let raw_meta = store
      .put(
        &raw_key,
        &raw_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    let lz4_key = ObjKey::parse("s09/direct-lz4").unwrap();
    let lz4_data = vec![b'A'; 64 * 1024];
    store
      .put(
        &lz4_key,
        &lz4_data,
        PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
      )
      .await
      .unwrap();

    let pinned_file = match store.plan_direct_transfer(&raw_key, None).await.unwrap() {
      DirectTransferPlan::Direct {
        file,
        file_offset,
        len,
        checksum,
        bitrot,
        ..
      } => {
        assert_eq!(len, raw_data.len() as u64);
        assert_eq!(checksum, raw_meta.checksum);
        assert!(bitrot.is_some());
        let (read_res, direct_buf) = file
          .read_exact_at(vec![0_u8; len as usize], file_offset)
          .await;
        assert!(read_res.is_ok());
        assert_eq!(direct_buf, raw_data);
        assert_eq!(Checksum::crc32c(&direct_buf), checksum);
        (file, file_offset, len)
      }
      other => panic!("expected Direct plan for Raw object, got {other:?}"),
    };

    match store
      .plan_direct_transfer(
        &raw_key,
        Some(RangeSpec {
          off: 1234,
          len: 7777,
        }),
      )
      .await
      .unwrap()
    {
      DirectTransferPlan::Direct {
        file,
        file_offset,
        len,
        ..
      } => {
        assert_eq!(len, 7777);
        assert!(Rc::ptr_eq(&file, &pinned_file.0));
        let (read_res, slice_buf) = file.read_exact_at(vec![0_u8; 7777], file_offset).await;
        assert!(read_res.is_ok());
        assert_eq!(slice_buf, raw_data[1234..9011]);
      }
      other => panic!("expected Direct plan for subrange, got {other:?}"),
    }

    match store.probe_direct_transfer(&raw_key, None).await.unwrap() {
      DirectTransferProbe::Direct {
        file_offset,
        len,
        checksum,
        bitrot,
        ..
      } => {
        assert_eq!(len, raw_data.len() as u64);
        assert_eq!(checksum, raw_meta.checksum);
        assert!(bitrot.is_some());
        // The probe pins the same segment file the plan above returned, so the
        // retained handle reads the probed span.
        let (read_res, probed_buf) = pinned_file
          .0
          .read_exact_at(vec![0_u8; len as usize], file_offset)
          .await;
        assert!(read_res.is_ok());
        assert_eq!(probed_buf, raw_data);
      }
      other => panic!("expected Direct probe for Raw object, got {other:?}"),
    }

    let empty_key = ObjKey::parse("s09/direct-empty").unwrap();
    let empty_meta = store
      .put(
        &empty_key,
        b"",
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert_eq!(
      store.plan_direct_transfer(&empty_key, None).await.unwrap(),
      DirectTransferPlan::StreamTransform {
        reason: DirectBypassReason::EmptyRange,
        len: 0,
        checksum: empty_meta.checksum,
      }
    );

    assert!(matches!(
      store.plan_direct_transfer(&lz4_key, None).await.unwrap(),
      DirectTransferPlan::StreamTransform {
        reason: DirectBypassReason::CompressedCodec(CodecKind::Lz4Fast),
        len: 65536,
        ..
      }
    ));

    // Pinned Rc<File> continues reading cleanly even if segment file path is unlinked concurrently.
    let seg0_path = dir.0.join("seg_000000.dat");
    if seg0_path.exists() {
      fs::remove_file(&seg0_path).unwrap();
    }
    let (post_unlink_res, post_unlink_buf) = pinned_file
      .0
      .read_exact_at(vec![0_u8; pinned_file.2 as usize], pinned_file.1)
      .await;
    assert!(post_unlink_res.is_ok());
    assert_eq!(post_unlink_buf, raw_data);
  }));
}

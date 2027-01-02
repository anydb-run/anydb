//! Regression tests for W1-A disk batch:
//! `GV6_01` (atomic witness slots & single-slot recovery),
//! `GV6_48` (zero-RTT `head`, `head_verified`, concurrent read RTT & `IoSched`),
//! `GV6_50` (dead victim zero-scan reclaim & multi-item LSM range seek),
//! `GV6_114` (L0 range pruning & L>=1 binary search),
//! and `GV7_69` (strict manifest decoding without icode default attributes).

use core::{error::Error, task::Poll};
use std::{
  cell::Cell,
  env::temp_dir,
  fs,
  future::poll_fn,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_IDX_FILE, CatalogEntry, CatalogIndex, CatalogScanStats, CheckpointMeta,
  DiskCfg, DiskObjStore, ReclaimBudget, STANDALONE_VOL_ID, SyncPolicy,
  seg_proto::SUPERBLOCK_GUARD_SIZE,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, DeleteCond, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec,
  StreamClass, UnsupportedPinned, VolKind, VolResult, VolStore,
};
use anydb_spi_type::Epoch;
use crc32c_simd::crc32c;
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

const SEG_BYTES: u64 = 128 * 1024;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-gv6-disk-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn test_cfg(root: PathBuf, sync_policy: SyncPolicy) -> DiskCfg {
  DiskCfg {
    root,
    block_byte: 4096,
    sync_policy,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

#[derive(Clone)]
struct TrackingVol {
  inner: MemVolStore,
  read_cnt: Rc<Cell<u64>>,
  inflight_reads: Rc<Cell<usize>>,
  max_concurrent_reads: Rc<Cell<usize>>,
  gate_until: Rc<Cell<usize>>,
}

impl TrackingVol {
  fn new(cap: u64) -> Result<Self, Box<dyn Error>> {
    Ok(Self {
      inner: MemVolStore::new(cap, 4096)?,
      read_cnt: Rc::new(Cell::new(0)),
      inflight_reads: Rc::new(Cell::new(0)),
      max_concurrent_reads: Rc::new(Cell::new(0)),
      gate_until: Rc::new(Cell::new(0)),
    })
  }
}

impl VolStore for TrackingVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.read_cnt.set(self.read_cnt.get().saturating_add(1));
    let cur = self.inflight_reads.get() + 1;
    self.inflight_reads.set(cur);
    if cur > self.max_concurrent_reads.get() {
      self.max_concurrent_reads.set(cur);
    }
    let threshold = self.gate_until.get();
    if threshold > 0 {
      poll_fn(|cx| {
        if self.gate_until.get() == 0 || self.inflight_reads.get() >= threshold {
          self.gate_until.set(0);
          Poll::Ready(())
        } else {
          cx.waker().wake_by_ref();
          Poll::Pending
        }
      })
      .await;
    }
    let res = self.inner.read_at(offset, buf).await;
    self
      .inflight_reads
      .set(self.inflight_reads.get().saturating_sub(1));
    res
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
fn gv6_01_witness_atomic_publish_and_single_slot_recovery() -> TestResult {
  let dir = CleanDir(temp_root("witness"));
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + 6 * SEG_BYTES;
  let vol = MemVolStore::new(cap, 4096)?;
  let cfg = test_cfg(dir.0.clone(), SyncPolicy::SyncData);

  Runtime::new()?.block_on(Box::pin(async {
    let key = ObjKey::parse("gv6_01/witness")?;
    let payload = vec![0xab_u8; 4096];
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol.clone(), SEG_BYTES).await?;
    store.put(&key, &payload, raw_absent()).await?;
    drop(store);

    let wit0 = dir.0.join(CATALOG_DIR).join("catalog.wit.0");
    let wit1 = dir.0.join(CATALOG_DIR).join("catalog.wit.1");
    assert!(wit0.exists() || wit1.exists());
    // Corrupt slot 0 while leaving slot 1 intact; reopen must recover cleanly.
    if wit0.exists() {
      fs::write(&wit0, b"corrupt-witness-slot-0")?;
    }
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol.clone(), SEG_BYTES).await?;
    assert_eq!(reopened.get(&key).await?.data, payload);
    drop(reopened);

    // Corrupting both witness slots must fail closed with `ObjErr::Corrupt`.
    fs::write(&wit0, b"corrupt-witness-slot-0")?;
    fs::write(&wit1, b"corrupt-witness-slot-1")?;
    let err = DiskObjStore::open_with_vol_and_seg(cfg, vol, SEG_BYTES)
      .await
      .err()
      .ok_or("corrupt dual witness slots must fail mount")?;
    assert!(matches!(err, ObjErr::Corrupt { .. }), "got {err:?}");
    Ok(())
  }))
}

#[test]
fn gv6_48_zero_rtt_head_and_single_rtt_concurrent_bitrot_read() -> TestResult {
  let dir = CleanDir(temp_root("head-rtt"));
  let seg_bytes = 256 * 1024;
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + 6 * seg_bytes;
  let vol = TrackingVol::new(cap)?;
  let cfg = test_cfg(dir.0.clone(), SyncPolicy::Buffered);

  Runtime::new()?.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), seg_bytes).await?;
    let key = ObjKey::parse("gv6_48/obj")?;
    let payload: Vec<u8> = (0..12 * 1024).map(|i| ((i * 7 + 3) & 0xff) as u8).collect();
    let put_meta = store.put(&key, &payload, raw_absent()).await?;

    // `ObjStore::head` must execute zero volume reads.
    vol.read_cnt.set(0);
    let head_meta = store.head(&key).await?;
    assert_eq!(
      vol.read_cnt.get(),
      0,
      "head() must issue zero VolStore reads"
    );
    assert_eq!(head_meta.version, put_meta.version);
    assert_eq!(head_meta.size_byte, payload.len() as u64);
    assert_eq!(head_meta.etag, put_meta.etag);

    // `head_verified` reads the on-disk frame header and succeeds on valid data.
    vol.read_cnt.set(0);
    let verified = store.head_verified(&key).await?;
    assert!(vol.read_cnt.get() >= 1);
    assert_eq!(verified.size_byte, payload.len() as u64);

    // Multi-block raw payload (> 128 KiB) issues concurrent hdr_and_key + data + crc reads in 1 RTT.
    let bitrot_key = ObjKey::parse("gv6_48/bitrot")?;
    let bitrot_payload: Vec<u8> = (0..144 * 1024)
      .map(|i| ((i * 13 + 5) & 0xff) as u8)
      .collect();
    store
      .put(&bitrot_key, &bitrot_payload, raw_absent())
      .await?;
    vol.max_concurrent_reads.set(0);
    vol.gate_until.set(3);
    let slice = store
      .range_read(
        &bitrot_key,
        RangeSpec {
          off: 100,
          len: 4096,
        },
      )
      .await?;
    assert_eq!(slice.as_slice(), &bitrot_payload[100..4196]);
    assert!(
      vol.max_concurrent_reads.get() >= 3,
      "expected 3 concurrent reads (hdr+payload+crc), got {}",
      vol.max_concurrent_reads.get()
    );
    let got = store.get(&key).await?;
    assert_eq!(got.data, payload);
    assert_eq!(store.io_sched().inflight_cost(), 0);
    assert_eq!(store.io_sched().queued_cnt(), 0);
    Ok(())
  }))
}

#[test]
fn gv6_50_dead_victim_skip_and_multi_item_reclaim() -> TestResult {
  let dir = CleanDir(temp_root("reclaim"));
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + 8 * SEG_BYTES;
  let vol = TrackingVol::new(cap)?;
  let cfg = test_cfg(dir.0.clone(), SyncPolicy::Buffered);

  Runtime::new()?.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), SEG_BYTES).await?;
    // Fill seg 0 then overwrite every key into newer segments so seg 0 has `live_count == 0`.
    let dead_keys: Vec<ObjKey> = (0..12)
      .map(|i| ObjKey::parse(&format!("gv6_50/dead/{i:02}")))
      .collect::<Result<_, _>>()?;
    let big_pad = vec![0x11_u8; 10 * 1024];
    for key in &dead_keys {
      store.put(key, &big_pad, raw_absent()).await?;
    }
    store.seal_active_segment().await?;
    for key in &dead_keys {
      store.delete(key, DeleteCond::any()).await?;
    }
    // Reclaim dead victim segment (`live_count == 0` skips catalog index scan).
    let stats_dead = store
      .reclaim_segments(ReclaimBudget {
        max_relocate_bytes: u64::MAX,
        max_relocate_items: usize::MAX,
        max_victims: 1,
        target_free_segs: 8,
        wait_for_pins: false,
      })
      .await?;
    assert_eq!(stats_dead.items_relocated, 0);
    assert!(stats_dead.segments_reclaimed >= 1);

    // Put 12 small keys (> 8 threshold for LSM merge-scan), rotate, delete 2, reclaim victim.
    let live_keys: Vec<ObjKey> = (0..12)
      .map(|i| ObjKey::parse(&format!("gv6_50/live/{i:02}")))
      .collect::<Result<_, _>>()?;
    let live_payload = vec![0x5a_u8; 8 * 1024];
    for key in &live_keys {
      store.put(key, &live_payload, raw_absent()).await?;
    }
    store.seal_active_segment().await?;
    store.delete(&live_keys[0], DeleteCond::any()).await?;
    store.delete(&live_keys[1], DeleteCond::any()).await?;

    let stats_live = store
      .reclaim_segments(ReclaimBudget {
        max_relocate_bytes: u64::MAX,
        max_relocate_items: usize::MAX,
        max_victims: 8,
        target_free_segs: 8,
        wait_for_pins: false,
      })
      .await?;
    assert_eq!(stats_live.items_relocated, 10);
    assert!(stats_live.segments_reclaimed >= 1);
    for (idx, key) in live_keys.iter().enumerate() {
      if idx < 2 {
        assert!(matches!(store.head(key).await, Err(ObjErr::NotFound)));
      } else {
        assert_eq!(store.get(key).await?.data, live_payload);
      }
    }
    Ok(())
  }))
}

#[test]
fn gv6_114_and_gv7_69_lsm_pruning_binary_search_and_strict_manifest() -> TestResult {
  let dir = CleanDir(temp_root("lsm-strict"));
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + 8 * SEG_BYTES;
  let vol = MemVolStore::new(cap, 4096)?;
  let cfg = test_cfg(dir.0.clone(), SyncPolicy::Buffered);

  Runtime::new()?.block_on(Box::pin(async {
    // Build multiple disjoint L0/L1 segments across explicit catalog checkpoints.
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol.clone(), SEG_BYTES).await?;
    for prefix in ["a", "m", "p", "z"] {
      for i in 0..4_u32 {
        let key = ObjKey::parse(&format!("gv6_114/{prefix}/{i:02}"))?;
        store
          .put(&key, format!("{prefix}-{i:02}").as_bytes(), raw_absent())
          .await?;
      }
      let _ = store.checkpoint_catalog().await?;
    }
    for prefix in ["a", "m", "p", "z"] {
      for i in 0..4_u32 {
        let key = ObjKey::parse(&format!("gv6_114/{prefix}/{i:02}"))?;
        assert_eq!(
          store.get(&key).await?.data,
          format!("{prefix}-{i:02}").as_bytes()
        );
      }
    }
    assert!(matches!(
      store.get(&ObjKey::parse("gv6_114/g/00")?).await,
      Err(ObjErr::NotFound)
    ));
    let _ = store.compact_catalog_step_with_target(64).await?;
    assert_eq!(
      store.get(&ObjKey::parse("gv6_114/p/02")?).await?.data,
      b"p-02"
    );
    assert!(matches!(
      store.get(&ObjKey::parse("gv6_114/k/00")?).await,
      Err(ObjErr::NotFound)
    ));
    drop(store);

    // Truncating trailing optional fields of `catalog.man` must fail strict decode (`GV7_69`).
    let man_path = dir.0.join(CATALOG_DIR).join("catalog.man");
    assert!(
      man_path.exists(),
      "checkpoint_catalog must materialize catalog.man"
    );
    let raw = fs::read(&man_path)?;
    assert!(raw.len() > 24);
    // Re-frame truncated CMAN payload via AnyFrame v1 to drop trailing fields (`GV7_69`).
    let payload_len = u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]) as usize;
    let short_len = payload_len.saturating_sub(8);
    let bad = anyframe::encode_frame(
      anyframe::FrameSpec::raw(*b"CMAN", 4),
      &raw[24..24 + short_len],
    )?;
    fs::write(&man_path, bad)?;

    let err = DiskObjStore::open_with_vol_and_seg(cfg, vol, SEG_BYTES)
      .await
      .err()
      .ok_or("truncated catalog.man must fail strict decode")?;
    assert!(matches!(err, ObjErr::Corrupt { .. }), "got {err:?}");
    Ok(())
  }))
}

#[test]
fn gv6_114_ribbon_filter_rejects_missing_keys_with_zero_tree_reads_and_validates_tail() -> TestResult
{
  let dir = CleanDir(temp_root("ribbon-filter"));
  fs::create_dir_all(&dir.0)?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let entries: Vec<(String, CatalogEntry)> = (0..512_u64)
      .map(|i| {
        (
          format!("k/{:06}", i * 2),
          CatalogEntry {
            vol_id: STANDALONE_VOL_ID,
            offset: i * 128,
            size_byte: 64,
            stored_len: 64,
            key_len: 8,
            obj_gen: i + 1,
            etag: i + 1,
            checksum: Checksum::new(ChecksumAlg::Crc32c, i as u32),
            epoch: Epoch(1),
            lsn: i + 1,
            content_digest: [0x33_u8; 16],
            codec: CodecKind::Raw,
            high_entropy_hint: false,
            stream_class: StreamClass::Fresh,
          },
        )
      })
      .collect();
    let idx = CatalogIndex::write_sorted_checkpoint(
      &dir.0,
      entries.clone(),
      &[],
      CheckpointMeta {
        checkpoint_lsn: 512,
        max_version: 512,
        idx_gen: 1,
      },
      SyncPolicy::Buffered,
    )
    .await?;
    drop(idx);

    let idx_path = dir.0.join(CATALOG_IDX_FILE);
    let reopened = CatalogIndex::open(idx_path.clone()).await?;
    let mut pos_stats = CatalogScanStats::default();
    for (k_str, expected) in &entries {
      let got = reopened.get(k_str.as_bytes(), &mut pos_stats).await?;
      assert_eq!(got.as_ref(), Some(expected));
    }

    // Query 512 missing odd keys inside `[min_key, max_key]`: Ribbon (~0.78% FP) avoids
    // almost all B+ tree node reads (`tree_nodes_visited` stays well below 5% of 2 * 512).
    let mut neg_stats = CatalogScanStats::default();
    for i in 0..512_u64 {
      let missing = format!("k/{:06}", i * 2 + 1);
      assert_eq!(
        reopened.get(missing.as_bytes(), &mut neg_stats).await?,
        None
      );
    }
    assert!(
      neg_stats.tree_nodes_visited <= 40,
      "expected ribbon filter to skip >95% of negative lookups, visited {} tree nodes",
      neg_stats.tree_nodes_visited
    );
    drop(reopened);

    // Flipping a byte in the filter tail just before the 68-byte footer must fail open.
    let mut raw = fs::read(&idx_path)?;
    let probe = raw.len() - 72;
    raw[probe] ^= 0xFF;
    fs::write(&idx_path, raw)?;
    let err = CatalogIndex::open(idx_path)
      .await
      .err()
      .ok_or("corrupt ribbon filter tail must fail CatalogIndex::open")?;
    assert!(matches!(err, ObjErr::Corrupt { .. }), "got {err:?}");
    Ok(())
  }))
}

#[test]
fn gv6_114_rejects_degenerate_zero_slot_filter_with_valid_crc() -> TestResult {
  let dir = CleanDir(temp_root("ribbon-degenerate"));
  fs::create_dir_all(&dir.0)?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let entries: Vec<(String, CatalogEntry)> = (0..64_u64)
      .map(|i| {
        (
          format!("d/{i:04}"),
          CatalogEntry {
            vol_id: STANDALONE_VOL_ID,
            offset: i * 64,
            size_byte: 32,
            stored_len: 32,
            key_len: 6,
            obj_gen: i + 1,
            etag: i + 1,
            checksum: Checksum::new(ChecksumAlg::Crc32c, i as u32),
            epoch: Epoch(1),
            lsn: i + 1,
            content_digest: [0x44_u8; 16],
            codec: CodecKind::Raw,
            high_entropy_hint: false,
            stream_class: StreamClass::Fresh,
          },
        )
      })
      .collect();
    let idx = CatalogIndex::write_sorted_checkpoint(
      &dir.0,
      entries.clone(),
      &[],
      CheckpointMeta {
        checkpoint_lsn: 64,
        max_version: 64,
        idx_gen: 1,
      },
      SyncPolicy::Buffered,
    )
    .await?;
    drop(idx);

    let idx_path = dir.0.join(CATALOG_IDX_FILE);
    let orig = fs::read(&idx_path)?;
    let footer_off = orig.len() - 80;
    let ef_len = u32::from_le_bytes(orig[footer_off + 20..footer_off + 24].try_into()?) as usize;
    let fence_len = u32::from_le_bytes(orig[footer_off + 56..footer_off + 60].try_into()?) as usize;
    let old_filter_len =
      u32::from_le_bytes(orig[footer_off + 60..footer_off + 64].try_into()?) as usize;
    let tail_start = footer_off - ef_len - fence_len - old_filter_len;
    let filter_start = tail_start + fence_len + ef_len;

    let rewrite_with_filter = |bad_filter: &[u8]| -> Vec<u8> {
      let mut out = Vec::with_capacity(filter_start + bad_filter.len() + 80);
      out.extend_from_slice(&orig[..filter_start]);
      out.extend_from_slice(bad_filter);
      out.extend_from_slice(&orig[footer_off..]);
      let new_footer_off = filter_start + bad_filter.len();
      out[new_footer_off + 60..new_footer_off + 64]
        .copy_from_slice(&(bad_filter.len() as u32).to_le_bytes());
      let tail_crc = crc32c(&out[tail_start..new_footer_off]);
      out[new_footer_off + 64..new_footer_off + 68].copy_from_slice(&tail_crc.to_le_bytes());
      let footer_crc = crc32c(&out[new_footer_off..new_footer_off + 76]);
      out[new_footer_off + 76..new_footer_off + 80].copy_from_slice(&footer_crc.to_le_bytes());
      out
    };

    // Valid-CRC degenerate Ribbon header (`slot_n = 0`) on non-empty segment must fail closed.
    let bad_ribbon = [1_u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 7];
    fs::write(&idx_path, rewrite_with_filter(&bad_ribbon))?;
    let err_ribbon = CatalogIndex::open(idx_path.clone())
      .await
      .err()
      .ok_or("slot_n == 0 ribbon filter with valid CRC must fail open")?;
    assert!(
      matches!(err_ribbon, ObjErr::Corrupt { .. }),
      "got {err_ribbon:?}"
    );

    // Valid-CRC degenerate Bf8 header (`n = 0`) on non-empty segment must fail closed.
    let bad_bf8 = [2_u8; 21];
    let mut bad_bf8_zero = bad_bf8;
    bad_bf8_zero[1..].fill(0);
    fs::write(&idx_path, rewrite_with_filter(&bad_bf8_zero))?;
    let err_bf8 = CatalogIndex::open(idx_path.clone())
      .await
      .err()
      .ok_or("n == 0 bf8 filter with valid CRC must fail open")?;
    assert!(matches!(err_bf8, ObjErr::Corrupt { .. }), "got {err_bf8:?}");

    // Valid-CRC empty filter (`filter_len = 0`) on non-empty segment must fail closed.
    fs::write(&idx_path, rewrite_with_filter(&[]))?;
    let err_empty = CatalogIndex::open(idx_path.clone())
      .await
      .err()
      .ok_or("missing filter on non-empty segment must fail open")?;
    assert!(
      matches!(err_empty, ObjErr::Corrupt { .. }),
      "got {err_empty:?}"
    );

    // Positive control: restoring the valid segment reopens and resolves keys cleanly.
    fs::write(&idx_path, orig)?;
    let reopened = CatalogIndex::open(idx_path).await?;
    let mut stats = CatalogScanStats::default();
    assert_eq!(
      reopened.get(entries[0].0.as_bytes(), &mut stats).await?,
      Some(entries[0].1)
    );
    Ok(())
  }))
}

#[test]
fn gv7_69_empty_and_truncated_seg_meta_and_active_boundary_rejected() -> TestResult {
  fn reframe_anyframe(magic: [u8; 4], ver: u16, payload: &[u8]) -> Vec<u8> {
    let mut hdr = [0_u8; 24];
    hdr[0..4].copy_from_slice(&magic);
    hdr[4..6].copy_from_slice(&ver.to_le_bytes());
    let len = u32::try_from(payload.len()).unwrap_or(u32::MAX);
    hdr[12..16].copy_from_slice(&len.to_le_bytes());
    let pcrc = crc32c(payload);
    hdr[16..20].copy_from_slice(&pcrc.to_le_bytes());
    let hcrc = crc32c(&hdr[..20]);
    hdr[20..24].copy_from_slice(&hcrc.to_le_bytes());
    let mut out = Vec::with_capacity(24 + payload.len());
    out.extend_from_slice(&hdr);
    out.extend_from_slice(payload);
    out
  }

  let dir = CleanDir(temp_root("gv7_69_seg_boundary"));
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + 6 * SEG_BYTES;
  let vol = TrackingVol::new(cap)?;
  let cfg = test_cfg(dir.0.clone(), SyncPolicy::Buffered);

  Runtime::new()?.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol.clone(), SEG_BYTES).await?;
    let k1 = ObjKey::parse("gv7_69/k1")?;
    store.put(&k1, &[0x3a_u8; 4096], raw_absent()).await?;
    store.seal_active_segment().await?;
    let k2 = ObjKey::parse("gv7_69/k2")?;
    store.put(&k2, &[0x4b_u8; 4096], raw_absent()).await?;
    store.checkpoint_catalog().await?;
    drop(store);

    let cat_dir = dir.0.join(CATALOG_DIR);
    let man_path = cat_dir.join("catalog.man");
    let orig_man = fs::read(&man_path)?;
    assert_eq!(&orig_man[..4], b"CMAN");

    // 1. Empty or truncated CMAN payload (ActiveSegBoundary container) must fail Corrupt.
    for trunc_len in [0_usize, 4, orig_man.len().saturating_sub(24 + 1)] {
      let mut bad_payload = orig_man[24..].to_vec();
      bad_payload.truncate(trunc_len);
      fs::write(&man_path, reframe_anyframe(*b"CMAN", 4, &bad_payload))?;
      let err = match DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol.clone(), SEG_BYTES).await
      {
        Ok(_) => panic!("empty/truncated CMAN manifest must fail open"),
        Err(err) => err,
      };
      assert!(matches!(err, ObjErr::Corrupt { .. }), "got {err:?}");
    }
    fs::write(&man_path, &orig_man)?;

    // 2. Empty or truncated SEGS snapshot (SegMetaEntry records) must fail mount cleanly.
    let mut snap_path = None;
    for entry in fs::read_dir(&cat_dir)? {
      let entry = entry?;
      let name = entry.file_name();
      let name = name.to_string_lossy();
      if name.starts_with("seg_table.snap.") {
        snap_path = Some(entry.path());
        break;
      }
    }
    let snap_path = snap_path.ok_or("expected sealed seg_table.snap file")?;
    let orig_snap = fs::read(&snap_path)?;
    assert_eq!(&orig_snap[..4], b"SEGS");

    // Truncated SEGS record payload (non-multiple of 48B) must fail Corrupt.
    let trunc_len = (orig_snap.len() - 24).saturating_sub(7);
    fs::write(
      &snap_path,
      reframe_anyframe(*b"SEGS", 2, &orig_snap[24..24 + trunc_len]),
    )?;
    let err_trunc_seg =
      match DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol.clone(), SEG_BYTES).await {
        Ok(_) => panic!("truncated SegMetaEntry SEGS snapshot must fail open"),
        Err(err) => err,
      };
    assert!(
      matches!(err_trunc_seg, ObjErr::Corrupt { .. }),
      "got {err_trunc_seg:?}"
    );

    // Empty SEGS payload (0 SegMetaEntry records while manifest references sealed segments) must fail.
    fs::write(&snap_path, reframe_anyframe(*b"SEGS", 2, &[]))?;
    let err_empty_seg =
      match DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol.clone(), SEG_BYTES).await {
        Ok(_) => panic!("empty SEGS snapshot must fail open"),
        Err(err) => err,
      };
    assert!(
      matches!(err_empty_seg, ObjErr::Corrupt { .. } | ObjErr::Backend(_)),
      "got {err_empty_seg:?}"
    );

    // Restore valid snapshot and confirm clean mount + readback.
    fs::write(&snap_path, orig_snap)?;
    let ok_store = DiskObjStore::open_with_vol_and_seg(cfg, vol, SEG_BYTES).await?;
    assert_eq!(ok_store.get(&k1).await?.data, vec![0x3a_u8; 4096]);
    assert_eq!(ok_store.get(&k2).await?.data, vec![0x4b_u8; 4096]);
    Ok(())
  }))
}

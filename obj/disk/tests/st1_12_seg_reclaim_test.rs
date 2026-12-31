//! ST1_12 segment reclamation, reuse, pin safety, and volume-full regression tests.

use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  error::Error,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  DiskCfg, DiskObjStore, ReclaimBudget, SyncPolicy,
  seg_proto::{SUPERBLOCK_GUARD_SIZE, SegmentHeader},
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DeleteCond, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond,
  StreamGetReq, VolStore,
};
use hio::{Runtime, spawn_local, yield_now};

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-st1-12-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn test_cfg(root: PathBuf) -> DiskCfg {
  DiskCfg {
    root,
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

fn raw_cond() -> PutCond {
  PutCond {
    codec: CodecKind::Raw,
    ..PutCond::if_absent()
  }
}

async fn read_seg_header_opt(
  mem: &MemVolStore,
  seg_id: u64,
  seg_bytes: u64,
) -> Option<SegmentHeader> {
  let base = SUPERBLOCK_GUARD_SIZE as u64 + seg_id * seg_bytes;
  let mut buf = vec![0_u8; 4096];
  mem.read_at(base, &mut buf).await.unwrap();
  SegmentHeader::decode(&buf[..64]).ok()
}

#[test]
fn overwrite_working_set_across_80_rotations_reuses_segments_and_bumps_gen() -> TestResult {
  let dir = CleanDir(temp_root("rotate-reuse"));
  let seg_bytes = 64 * 1024_u64;
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes;
  let mem = MemVolStore::new(cap, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
    let mut expected: Vec<Option<Vec<u8>>> = vec![None; 4];
    let mut rotations = 0_u64;
    let mut last_active = store.active_seg_id();
    let mut round = 0_u64;
    while rotations < 82 && round < 6000 {
      for (slot, expect) in expected.iter_mut().enumerate() {
        let key = ObjKey::parse(&format!("st1_12/work/{slot}")).unwrap();
        let mut payload = vec![0_u8; 8 * 1024];
        for (idx, byte) in payload.iter_mut().enumerate() {
          *byte = ((round as usize * 31 + slot * 17 + idx) & 0xff) as u8;
        }
        store
          .put(
            &key,
            &payload,
            PutCond::overwrite().with_codec(CodecKind::Raw),
          )
          .await?;
        *expect = Some(payload);
      }
      round += 1;
      let active = store.active_seg_id();
      if active != last_active {
        rotations += 1;
        last_active = active;
      }
    }
    assert!(rotations >= 82, "expected > 80 rotations, got {rotations}");
    assert_eq!(store.vol().capacity_byte(), cap);
    assert!(
      store.active_seg_id() < 8,
      "active segment must stay inside 8 segments"
    );

    let mut decoded_cnt = 0_usize;
    for sid in 0..8_u64 {
      let Some(hdr) = read_seg_header_opt(&mem, sid, seg_bytes).await else {
        continue;
      };
      decoded_cnt += 1;
      assert!(
        hdr.seg_gen() >= 1,
        "segment {sid} must have bumped seg_gen after reuse, got {}",
        hdr.seg_gen()
      );
    }
    assert!(
      decoded_cnt >= 1,
      "expected at least one allocated segment header"
    );
    for (slot, want) in expected.iter().enumerate() {
      let key = ObjKey::parse(&format!("st1_12/work/{slot}")).unwrap();
      let got = store.get(&key).await?;
      assert_eq!(
        want.as_deref(),
        Some(got.data.as_slice()),
        "live key {slot} mismatch before reopen"
      );
    }
    drop(store);

    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), seg_bytes).await?;
    assert_eq!(reopened.vol().capacity_byte(), cap);
    for (slot, want) in expected.iter().enumerate() {
      let key = ObjKey::parse(&format!("st1_12/work/{slot}")).unwrap();
      let got = reopened.get(&key).await?;
      assert_eq!(
        want.as_deref(),
        Some(got.data.as_slice()),
        "live key {slot} mismatch after reopen"
      );
    }
    Ok(())
  }))
}

#[test]
fn checkpoint_delete_and_overwrite_reclaims_dead_segment_zero_copy() -> TestResult {
  let dir = CleanDir(temp_root("zero-copy"));
  let seg_bytes = 64 * 1024_u64;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), seg_bytes).await?;
    let mut keys = Vec::new();
    for i in 0..4_u32 {
      let key = ObjKey::parse(&format!("st1_12/dead/{i}")).unwrap();
      store
        .put(&key, &vec![0xA0 + i as u8; 2048], raw_cond())
        .await?;
      keys.push(key);
    }
    assert_eq!(store.seal_active_segment().await?, 0);
    // Checkpoint moves all four dead-segment keys from overlay into the LSM.
    store.checkpoint_catalog().await?;

    // Segment 1 keeps one live object, so victim selection must prefer the zero-live segment 0.
    let live_key = ObjKey::parse("st1_12/live/keep").unwrap();
    store.put(&live_key, b"live-entry", raw_cond()).await?;
    assert_eq!(store.seal_active_segment().await?, 1);

    store
      .put(
        &keys[0],
        b"overwrite-0",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    store
      .put(
        &keys[1],
        b"overwrite-1",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    assert!(store.delete(&keys[2], DeleteCond::any()).await?);
    assert!(store.delete(&keys[3], DeleteCond::any()).await?);

    let seg0_base = SUPERBLOCK_GUARD_SIZE as u64;
    let budget = ReclaimBudget {
      max_victims: 1,
      ..ReclaimBudget::one_segment()
    };
    let stats = store.reclaim_segments(budget).await?;
    assert_eq!(stats.segments_reclaimed, 1);
    assert_eq!(stats.zero_copy_reclaimed, 1);
    assert_eq!(stats.items_relocated, 0);
    assert!(
      mem
        .discard_li()
        .iter()
        .any(|&(off, len)| off == seg0_base && len == seg_bytes),
      "dead segment 0 must be discarded"
    );
    assert_eq!(store.get(&live_key).await?.data, b"live-entry");
    assert_eq!(store.get(&keys[0]).await?.data, b"overwrite-0");
    assert!(matches!(store.get(&keys[2]).await, Err(ObjErr::NotFound)));
    Ok(())
  }))
}

#[test]
fn lowest_live_bytes_segment_selected_and_relocation_stats_reported() -> TestResult {
  let dir = CleanDir(temp_root("lowest-live"));
  let seg_bytes = 64 * 1024_u64;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), seg_bytes).await?;
    let small = ObjKey::parse("st1_12/sel/small").unwrap();
    let small_val = vec![0x11_u8; 1024];
    store.put(&small, &small_val, raw_cond()).await?;
    assert_eq!(store.seal_active_segment().await?, 0);

    let big_a = ObjKey::parse("st1_12/sel/big-a").unwrap();
    let big_b = ObjKey::parse("st1_12/sel/big-b").unwrap();
    let big_val = vec![0x22_u8; 20 * 1024];
    store.put(&big_a, &big_val, raw_cond()).await?;
    store
      .put(
        &big_b,
        &vec![0x33_u8; 20 * 1024],
        PutCond {
          codec: CodecKind::Raw,
          ..PutCond::overwrite()
        },
      )
      .await?;
    assert_eq!(store.seal_active_segment().await?, 1);

    let budget = ReclaimBudget {
      max_victims: 1,
      ..ReclaimBudget::one_segment()
    };
    let stats = store.reclaim_segments(budget).await?;
    assert_eq!(stats.segments_reclaimed, 1);
    assert_eq!(stats.zero_copy_reclaimed, 0);
    assert_eq!(stats.items_relocated, 1);
    assert!(stats.bytes_relocated > 0);
    assert_eq!(store.get(&small).await?.data, small_val);
    assert_eq!(store.get(&big_a).await?.data, big_val);
    assert_eq!(store.get(&big_b).await?.data, vec![0x33_u8; 20 * 1024]);
    Ok(())
  }))
}

#[test]
fn segment_pin_guard_and_paused_stream_reader_block_reclamation_until_release() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // Part A: explicit SegPinGuard blocks dead-segment reclamation.
    let dir_a = CleanDir(temp_root("pin-guard"));
    let seg_bytes = 64 * 1024_u64;
    let mem_a = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes, 4096)?;
    let cfg_a = test_cfg(dir_a.0.clone());
    let store = DiskObjStore::open_with_vol_and_seg(cfg_a, mem_a.clone(), seg_bytes).await?;
    let dead = ObjKey::parse("st1_12/pin/dead").unwrap();
    store.put(&dead, b"dead-v1", raw_cond()).await?;
    assert_eq!(store.seal_active_segment().await?, 0);
    store
      .put(
        &dead,
        b"dead-v2",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;

    let guard = store.pin_table().pin(0, 0);
    assert_eq!(store.pin_table().pin_count(0, 0), 1);
    let stats = store
      .reclaim_segments(ReclaimBudget {
        wait_for_pins: false,
        ..ReclaimBudget::one_segment()
      })
      .await?;
    assert!(stats.pinned_skips >= 1);
    assert_eq!(stats.segments_reclaimed, 0);
    assert!(
      mem_a.discard_li().is_empty(),
      "pinned segment must not be discarded"
    );
    drop(guard);
    assert_eq!(store.pin_table().pin_count(0, 0), 0);

    let stats_after = store.reclaim_segments(ReclaimBudget::one_segment()).await?;
    assert!(stats_after.segments_reclaimed >= 1);
    assert!(!mem_a.discard_li().is_empty());
    drop(store);

    // Part B: a get_stream paused inside on_chunk keeps its pin and blocks reclamation.
    let dir_b = CleanDir(temp_root("pin-stream"));
    let mem_b = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes, 4096)?;
    let cfg_b = test_cfg(dir_b.0.clone());
    let store_b = DiskObjStore::open_with_vol_and_seg(cfg_b, mem_b.clone(), seg_bytes).await?;
    let stream_key = ObjKey::parse("st1_12/pin/stream").unwrap();
    let payload: Vec<u8> = (0..20 * 1024)
      .map(|i| ((i * 37 + 11) & 0xff) as u8)
      .collect();
    store_b.put(&stream_key, &payload, raw_cond()).await?;
    assert_eq!(store_b.seal_active_segment().await?, 0);
    let store_b = Rc::new(store_b);

    let entered = Rc::new(Cell::new(false));
    let release = Rc::new(Cell::new(false));
    let collected = Rc::new(RefCell::new(Vec::new()));
    let handle = {
      let s = Rc::clone(&store_b);
      let key = stream_key.clone();
      let entered = Rc::clone(&entered);
      let release = Rc::clone(&release);
      let collected = Rc::clone(&collected);
      spawn_local(async move {
        let mut chunk_cnt = 0_u32;
        s.get_stream(
          StreamGetReq {
            chunk_byte: 4096,
            ..StreamGetReq::new(key)
          },
          |chunk| {
            chunk_cnt += 1;
            let entered = Rc::clone(&entered);
            let release = Rc::clone(&release);
            let collected = Rc::clone(&collected);
            async move {
              collected.borrow_mut().extend_from_slice(&chunk);
              if chunk_cnt == 1 {
                entered.set(true);
                while !release.get() {
                  yield_now().await;
                }
              }
              Ok(())
            }
          },
        )
        .await
      })
    };
    while !entered.get() {
      yield_now().await;
    }
    assert_eq!(store_b.pin_table().pin_count(0, 0), 1);
    let stats = store_b
      .reclaim_segments(ReclaimBudget {
        wait_for_pins: false,
        ..ReclaimBudget::one_segment()
      })
      .await?;
    assert!(stats.pinned_skips >= 1);
    assert_eq!(stats.segments_reclaimed, 0);
    assert!(
      mem_b.discard_li().is_empty(),
      "stream-pinned segment must not be discarded"
    );
    release.set(true);
    let total = handle.await.unwrap()?;
    assert_eq!(total, payload.len() as u64);
    assert_eq!(*collected.borrow(), payload);

    let stats_after = store_b
      .reclaim_segments(ReclaimBudget::one_segment())
      .await?;
    assert!(stats_after.segments_reclaimed >= 1);
    assert!(!mem_b.discard_li().is_empty());
    Ok(())
  }))
}

#[test]
fn full_volume_of_live_data_fails_reclaim_cleanly_without_corruption() -> TestResult {
  let dir = CleanDir(temp_root("volume-full"));
  let seg_bytes = 64 * 1024_u64;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), seg_bytes).await?;
    let mut live = Vec::new();
    // Strict 1-segment reserve admission keeps one segment free in the 8-segment volume,
    // so the first 7x50 KiB objects succeed and the 8th fails cleanly with Backend("volume full").
    for i in 0..7_u32 {
      let key = ObjKey::parse(&format!("st1_12/full/{i}")).unwrap();
      let payload: Vec<u8> = (0..50 * 1024)
        .map(|b| ((b + i as usize * 13) & 0xff) as u8)
        .collect();
      store.put(&key, &payload, raw_cond()).await?;
      live.push((key, payload));
    }
    let eighth_key = ObjKey::parse("st1_12/full/7").unwrap();
    let eighth_payload: Vec<u8> = (0..50 * 1024)
      .map(|b| ((b + 7 * 13) & 0xff) as u8)
      .collect();
    let eighth_err = store
      .put(&eighth_key, &eighth_payload, raw_cond())
      .await
      .err();
    assert!(
      matches!(eighth_err, Some(ObjErr::Backend(_))),
      "8th live object must fail cleanly with volume full, got {eighth_err:?}"
    );
    assert!(store.free_seg_count() >= 1);
    assert_eq!(
      store.vol().capacity_byte(),
      SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes
    );

    for (key, payload) in &live {
      assert_eq!(&store.get(key).await?.data, payload);
    }
    assert!(matches!(
      store.get(&eighth_key).await,
      Err(ObjErr::NotFound)
    ));
    Ok(())
  }))
}

#[test]
fn middle_and_tail_segment_deletion_reclaims_physical_space_zero_copy() -> TestResult {
  let dir = CleanDir(temp_root("mid-tail-del"));
  let seg_bytes = 64 * 1024_u64;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), seg_bytes).await?;
    let keep = ObjKey::parse("st1_12/mt/keep").unwrap();
    let keep_val = vec![0x5A_u8; 1024];
    store.put(&keep, &keep_val, raw_cond()).await?;
    assert_eq!(store.seal_active_segment().await?, 0);

    let mid0 = ObjKey::parse("st1_12/mt/mid0").unwrap();
    let mid1 = ObjKey::parse("st1_12/mt/mid1").unwrap();
    store.put(&mid0, &[0x10_u8; 1024], raw_cond()).await?;
    store.put(&mid1, &[0x11_u8; 1024], raw_cond()).await?;
    assert_eq!(store.seal_active_segment().await?, 1);

    let tail0 = ObjKey::parse("st1_12/mt/tail0").unwrap();
    let tail1 = ObjKey::parse("st1_12/mt/tail1").unwrap();
    store.put(&tail0, &[0x20_u8; 1024], raw_cond()).await?;
    store.put(&tail1, &[0x21_u8; 1024], raw_cond()).await?;
    assert_eq!(store.seal_active_segment().await?, 2);
    store.checkpoint_catalog().await?;

    for k in [&mid0, &mid1, &tail0, &tail1] {
      assert!(store.delete(k, DeleteCond::any()).await?);
    }
    // Index tombstones alone must not return physical segments prior to reclamation.
    assert!(mem.discard_li().is_empty());

    // Stop at 6 free segments (4 unused tail slots + dead segments 1 and 2) so live segment 0 stays untouched.
    let stats = store
      .reclaim_segments(ReclaimBudget {
        target_free_segs: 6,
        ..ReclaimBudget::one_segment()
      })
      .await?;
    assert_eq!(stats.segments_reclaimed, 2);
    assert_eq!(stats.zero_copy_reclaimed, 2);
    assert_eq!(stats.items_relocated, 0);
    assert_eq!(stats.partial_evacuations, 0);

    let seg0_base = SUPERBLOCK_GUARD_SIZE as u64;
    let seg1_base = SUPERBLOCK_GUARD_SIZE as u64 + seg_bytes;
    let seg2_base = SUPERBLOCK_GUARD_SIZE as u64 + 2 * seg_bytes;
    let discards = mem.discard_li();
    assert!(!discards.contains(&(seg0_base, seg_bytes)));
    assert!(discards.contains(&(seg1_base, seg_bytes)));
    assert!(discards.contains(&(seg2_base, seg_bytes)));
    assert_eq!(store.get(&keep).await?.data, keep_val);
    for k in [&mid0, &mid1, &tail0, &tail1] {
      assert!(matches!(store.get(k).await, Err(ObjErr::NotFound)));
    }
    Ok(())
  }))
}

#[test]
fn partial_evacuation_and_reopen_resumes_cleanly_without_losing_live_data() -> TestResult {
  let dir = CleanDir(temp_root("partial-reopen"));
  let seg_bytes = 64 * 1024_u64;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
    let small_li = [
      (
        ObjKey::parse("st1_12/part/k0").unwrap(),
        vec![0x31_u8; 1024],
      ),
      (
        ObjKey::parse("st1_12/part/k1").unwrap(),
        vec![0x32_u8; 1024],
      ),
      (
        ObjKey::parse("st1_12/part/k2").unwrap(),
        vec![0x33_u8; 1024],
      ),
    ];
    for (k, v) in &small_li {
      store.put(k, v, raw_cond()).await?;
    }
    assert_eq!(store.seal_active_segment().await?, 0);

    let big_li = [
      (
        ObjKey::parse("st1_12/part/big0").unwrap(),
        vec![0x41_u8; 16 * 1024],
      ),
      (
        ObjKey::parse("st1_12/part/big1").unwrap(),
        vec![0x42_u8; 16 * 1024],
      ),
    ];
    for (k, v) in &big_li {
      store.put(k, v, raw_cond()).await?;
    }
    assert_eq!(store.seal_active_segment().await?, 1);

    let p1 = store
      .reclaim_segments(ReclaimBudget {
        max_relocate_items: 1,
        max_relocate_bytes: u64::MAX,
        max_victims: 1,
        target_free_segs: 1,
        wait_for_pins: false,
      })
      .await?;
    assert_eq!(p1.partial_evacuations, 1);
    assert_eq!(p1.items_relocated, 1);
    assert_eq!(p1.segments_reclaimed, 0);
    assert!(mem.discard_li().is_empty());
    drop(store);

    // Simulate reopen after interrupted evacuation and verify all live entries survive.
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), seg_bytes).await?;
    for (k, v) in small_li.iter().chain(big_li.iter()) {
      assert_eq!(&reopened.get(k).await?.data, v);
    }
    assert!(mem.discard_li().is_empty());

    let p2 = reopened
      .reclaim_segments(ReclaimBudget {
        max_victims: 1,
        ..ReclaimBudget::one_segment()
      })
      .await?;
    assert_eq!(p2.segments_reclaimed, 1);
    assert_eq!(p2.zero_copy_reclaimed, 0);
    assert_eq!(p2.items_relocated, 2);
    assert_eq!(p2.partial_evacuations, 0);
    assert!(
      mem
        .discard_li()
        .iter()
        .any(|&(off, len)| off == SUPERBLOCK_GUARD_SIZE as u64 && len == seg_bytes)
    );
    for (k, v) in small_li.iter().chain(big_li.iter()) {
      assert_eq!(&reopened.get(k).await?.data, v);
    }
    Ok(())
  }))
}

#[test]
fn cold_plus_hot_80_rotations_relocates_sparse_segments_and_reopens() -> TestResult {
  let dir = CleanDir(temp_root("cold-hot-80"));
  let seg_bytes = 64 * 1024_u64;
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes;
  let mem = MemVolStore::new(cap, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
    let mut cold_expected = Vec::new();
    for i in 0..6_u32 {
      let key = ObjKey::parse(&format!("st1_12/cold/{i}")).unwrap();
      let payload = vec![0x70 + i as u8; 4 * 1024];
      store.put(&key, &payload, raw_cond()).await?;
      cold_expected.push((key, payload));
      assert_eq!(store.seal_active_segment().await?, u64::from(i));
    }

    let mut hot_expected: Vec<Option<Vec<u8>>> = vec![None; 4];
    let mut rotations = 6_u64;
    let mut last_active = store.active_seg_id();
    let mut round = 0_u64;
    while rotations < 82 && round < 6000 {
      for (slot, expect) in hot_expected.iter_mut().enumerate() {
        let key = ObjKey::parse(&format!("st1_12/hot/{slot}")).unwrap();
        let mut payload = vec![0_u8; 8 * 1024];
        for (idx, byte) in payload.iter_mut().enumerate() {
          *byte = ((round as usize * 19 + slot * 23 + idx) & 0xff) as u8;
        }
        store
          .put(
            &key,
            &payload,
            PutCond::overwrite().with_codec(CodecKind::Raw),
          )
          .await?;
        *expect = Some(payload);
      }
      round += 1;
      let active = store.active_seg_id();
      if active != last_active {
        rotations += 1;
        last_active = active;
      }
    }
    assert!(rotations >= 82, "expected > 80 rotations, got {rotations}");
    assert_eq!(store.vol().capacity_byte(), cap);
    assert!(store.active_seg_id() < 8);
    assert!(!mem.discard_li().is_empty());
    drop(store);

    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?;
    for (k, want) in &cold_expected {
      assert_eq!(&reopened.get(k).await?.data, want);
    }
    for (slot, want) in hot_expected.iter().enumerate() {
      let key = ObjKey::parse(&format!("st1_12/hot/{slot}")).unwrap();
      assert_eq!(
        want.as_deref(),
        Some(reopened.get(&key).await?.data.as_slice())
      );
    }
    Ok(())
  }))
}

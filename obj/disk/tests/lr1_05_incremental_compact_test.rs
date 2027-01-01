//! Acceptance and crash-recovery tests for LR1_05:
//! incremental `seg_table` append logs decoupled from `catalog.man`, chunked non-blocking
//! background range compaction preserving concurrent L0 flushes and point reads, and
//! crash-consistent orphan/torn-tail cleanup.

use std::{
  cell::Cell,
  collections::BTreeMap,
  env::temp_dir,
  error::Error,
  fs::{self, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  CATALOG_DIR, DiskCfg, DiskObjStore, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond,
};
use hio::{Runtime, spawn_local, time::sleep, yield_now};

type TestResult = Result<(), Box<dyn Error>>;

const CATALOG_MAN_FILE: &str = "catalog.man";
const SEG_SNAP_1_FILE: &str = "seg_table.snap.000001";
const SEG_LOG_1_FILE: &str = "seg_table.log.000001";
const SEG_SNAP_REC_LEN: usize = 29;
const SEG_LOG_REC_LEN: usize = 33;
const FRAME_HEAD_LEN: usize = 10;
const FRAME_CRC_LEN: usize = 4;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-lr1-05-{tag}-{}-{nanos}", process::id()))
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

fn list_dir_names(dir: &Path) -> Result<Vec<String>, Box<dyn Error>> {
  let mut out = Vec::new();
  for entry in fs::read_dir(dir)? {
    let name = entry?.file_name().to_string_lossy().into_owned();
    out.push(name);
  }
  out.sort();
  Ok(out)
}

fn count_lsm_segments(dir: &Path) -> Result<usize, Box<dyn Error>> {
  Ok(
    list_dir_names(dir)?
      .into_iter()
      .filter(|n| n.starts_with("lsm_") && n.ends_with(".idx"))
      .count(),
  )
}

fn append_free_segs_to_snap(snap_path: &Path, start_id: u32, count: u32) -> TestResult {
  let raw = fs::read(snap_path)?;
  if raw.len() < FRAME_HEAD_LEN + FRAME_CRC_LEN {
    return Err("seg_table snapshot too short".into());
  }
  let payload_len = u32::from_le_bytes([raw[6], raw[7], raw[8], raw[9]]) as usize;
  let existing = &raw[FRAME_HEAD_LEN..FRAME_HEAD_LEN + payload_len];
  assert_eq!(existing.len() % SEG_SNAP_REC_LEN, 0);

  let extra_bytes = (count as usize) * SEG_SNAP_REC_LEN;
  let new_payload_len = existing.len() + extra_bytes;
  let mut out = Vec::with_capacity(FRAME_HEAD_LEN + new_payload_len + FRAME_CRC_LEN);
  out.extend_from_slice(b"SEGS");
  out.extend_from_slice(&1_u16.to_le_bytes());
  out.extend_from_slice(&(new_payload_len as u32).to_le_bytes());
  out.extend_from_slice(existing);
  for i in 0..count {
    let seg_id = start_id + i;
    out.extend_from_slice(&seg_id.to_le_bytes());
    out.push(0_u8); // SegLifecycleState::Free
    out.extend_from_slice(&1_u64.to_le_bytes()); // seg_gen
    out.extend_from_slice(&0_u64.to_le_bytes()); // live_bytes
    out.extend_from_slice(&0_u64.to_le_bytes()); // live_count
  }
  let crc = Checksum::crc32c(&out).value;
  out.extend_from_slice(&crc.to_le_bytes());
  fs::write(snap_path, out)?;
  Ok(())
}

async fn verify_all_keys(store: &DiskObjStore, expected: &BTreeMap<String, Vec<u8>>) -> TestResult {
  let mut seen = BTreeMap::new();
  let mut cursor = None;
  loop {
    let page = store
      .list_page(&ListPageReq {
        prefix: Box::from(""),
        start_after: cursor.take(),
        limit: 256,
      })
      .await?;
    for item in &page.item_li {
      let data = store.get(&item.key).await?.data;
      seen.insert(item.key.as_str().to_owned(), data);
    }
    if !page.truncated {
      break;
    }
    cursor = page.next_cursor;
  }
  assert_eq!(seen.len(), expected.len());
  for (k, v) in expected {
    let got = seen.get(k);
    assert_eq!(got, Some(v), "mismatch for key {k}");
  }
  Ok(())
}

#[test]
fn incremental_seg_log_decouples_manifest_size_and_cuts_write_bytes() -> TestResult {
  let dir = CleanDir(temp_root("inc-seg-log"));
  let cfg = test_cfg(dir.0.clone());
  let cat_dir = dir.0.join(CATALOG_DIR);
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k0 = ObjKey::parse("lr1_05/seg/k0")?;
    store.put(&k0, b"seed", PutCond::if_absent()).await?;
    let _ = store.checkpoint_catalog().await?;
    drop(store);

    let snap_path = cat_dir.join(SEG_SNAP_1_FILE);
    append_free_segs_to_snap(&snap_path, 100, 4000)?;
    let snap_before = fs::read(&snap_path)?;
    assert!(snap_before.len() > 100 * 1024);

    let reopened = DiskObjStore::open(cfg.clone()).await?;
    let k1 = ObjKey::parse("lr1_05/seg/k1")?;
    reopened.put(&k1, b"delta-1", PutCond::if_absent()).await?;
    let _ = reopened.checkpoint_catalog().await?;

    let man_bytes = fs::metadata(cat_dir.join(CATALOG_MAN_FILE))?.len();
    assert!(
      man_bytes < 64 * 1024,
      "catalog.man must stay decoupled (< 64 KiB), got {man_bytes}"
    );
    assert!(!cat_dir.join("seg_table.snap.000002").exists());
    assert_eq!(fs::read(&snap_path)?, snap_before);

    let log_path = cat_dir.join(SEG_LOG_1_FILE);
    let log_len_1 = fs::metadata(&log_path)?.len();
    assert_eq!(log_len_1, SEG_LOG_REC_LEN as u64);
    assert!(
      (log_len_1 as f64) < (snap_before.len() as f64) * 0.1,
      "expected >90% write reduction: delta={log_len_1}, full_snap={}",
      snap_before.len()
    );

    let k2 = ObjKey::parse("lr1_05/seg/k2")?;
    reopened.put(&k2, b"delta-2", PutCond::if_absent()).await?;
    let _ = reopened.checkpoint_catalog().await?;
    let log_len_2 = fs::metadata(&log_path)?.len();
    assert_eq!(log_len_2, (SEG_LOG_REC_LEN * 2) as u64);
    drop(reopened);

    let final_store = DiskObjStore::open(cfg).await?;
    assert_eq!(final_store.get(&k0).await?.data, b"seed");
    assert_eq!(final_store.get(&k1).await?.data, b"delta-1");
    assert_eq!(final_store.get(&k2).await?.data, b"delta-2");
    Ok(())
  }))
}

#[test]
fn bg_compaction_preserves_concurrent_l0_flushes_and_point_reads() -> TestResult {
  let dir = CleanDir(temp_root("bg-compact"));
  let cfg = test_cfg(dir.0.clone());
  let cat_dir = dir.0.join(CATALOG_DIR);
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = Rc::new(DiskObjStore::open(cfg.clone()).await?);
    let mut expected = BTreeMap::new();

    // 5 rounds with explicit checkpoints -> 1 L1 + 4 L0s (no foreground compaction).
    for round in 0..5_u32 {
      for i in 0..200_u32 {
        let key_s = format!("lr1_05/r{round}/k{i:04}");
        let k = ObjKey::parse(&key_s)?;
        let val = format!("v-{round}-{i:04}").into_bytes();
        store.put(&k, &val, PutCond::overwrite()).await?;
        expected.insert(key_s, val);
      }
      let _ = store.checkpoint_catalog().await?;
    }
    let segs_before = count_lsm_segments(&cat_dir)?;
    assert!(
      segs_before >= 5,
      "foreground checkpoint must not compact L0 segments, got {segs_before}"
    );

    // Run chunked compaction concurrently with foreground point reads, writes, delete, and L0 flush.
    let compact_store = Rc::clone(&store);
    let compact_task = spawn_local(async move {
      compact_store
        .compact_catalog_step_with_target(8 * 1024)
        .await
    });
    yield_now().await;

    for probe in ["lr1_05/r0/k0000", "lr1_05/r2/k0100", "lr1_05/r4/k0199"] {
      let k = ObjKey::parse(probe)?;
      let got = store.get(&k).await?.data;
      assert_eq!(Some(&got), expected.get(probe));
    }

    let k_over_s = String::from("lr1_05/r0/k0010");
    let k_over = ObjKey::parse(&k_over_s)?;
    store
      .put(&k_over, b"overwritten-during-compact", PutCond::overwrite())
      .await?;
    expected.insert(k_over_s, b"overwritten-during-compact".to_vec());

    let k_del_s = String::from("lr1_05/r1/k0020");
    let k_del = ObjKey::parse(&k_del_s)?;
    assert!(store.delete(&k_del, DeleteCond::any()).await?);
    expected.remove(&k_del_s);

    for i in 0..30_u32 {
      let key_s = format!("lr1_05/fg_new/k{i:03}");
      let k = ObjKey::parse(&key_s)?;
      let val = format!("fg-{i:03}").into_bytes();
      store.put(&k, &val, PutCond::if_absent()).await?;
      expected.insert(key_s, val);
    }
    let _ = store.checkpoint_catalog().await?;

    let compacted = compact_task.await??;
    assert!(compacted, "expected chunked compaction step to commit");
    assert_eq!(store.bg_compact_runs(), 1);
    verify_all_keys(&store, &expected).await?;

    // Enable the background compactor loop and push 4 more L0 segments to verify auto-wake.
    assert!(store.enable_bg_compactor());
    assert!(store.enable_bg_compactor());
    for round in 5..9_u32 {
      let key_s = format!("lr1_05/bg/r{round}/k0");
      let k = ObjKey::parse(&key_s)?;
      let val = format!("bg-{round}").into_bytes();
      store.put(&k, &val, PutCond::if_absent()).await?;
      expected.insert(key_s, val);
      let _ = store.checkpoint_catalog().await?;
    }
    for _ in 0..400_usize {
      if store.bg_compact_runs() >= 2 {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    assert!(
      store.bg_compact_runs() >= 2,
      "expected background compactor to run automatically, runs={}",
      store.bg_compact_runs()
    );
    store.stop_bg_compactor_wait().await;
    drop(store);

    for name in list_dir_names(&cat_dir)? {
      assert!(!name.ends_with(".tmp"), "unexpected leftover tmp: {name}");
    }
    let reopened = DiskObjStore::open(cfg).await?;
    verify_all_keys(&reopened, &expected).await?;
    assert!(matches!(reopened.head(&k_del).await, Err(ObjErr::NotFound)));
    Ok(())
  }))
}

#[test]
fn seg_table_delta_torn_tail_and_orphan_snapshot_recovery() -> TestResult {
  let dir = CleanDir(temp_root("seg-tear"));
  let cfg = test_cfg(dir.0.clone());
  let cat_dir = dir.0.join(CATALOG_DIR);
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k1 = ObjKey::parse("lr1_05/tear/k1")?;
    let k2 = ObjKey::parse("lr1_05/tear/k2")?;
    store.put(&k1, b"v1", PutCond::if_absent()).await?;
    let _ = store.checkpoint_catalog().await?;
    store.put(&k2, b"v2", PutCond::if_absent()).await?;
    let _ = store.checkpoint_catalog().await?;
    drop(store);

    let log_path = cat_dir.join(SEG_LOG_1_FILE);
    let committed_len = fs::metadata(&log_path)?.len();
    assert_eq!(committed_len, SEG_LOG_REC_LEN as u64);
    {
      let mut f = OpenOptions::new().append(true).open(&log_path)?;
      f.write_all(&[0xAB_u8; 20])?;
      f.sync_all()?;
    }

    let orphan_snap = cat_dir.join("seg_table.snap.000099");
    let orphan_log = cat_dir.join("seg_table.log.000099");
    let orphan_tmp = cat_dir.join("seg_table.snap.000002.tmp");
    fs::write(&orphan_snap, b"orphan-snap")?;
    fs::write(&orphan_log, b"orphan-log")?;
    fs::write(&orphan_tmp, b"partial-snap")?;

    let reopened = DiskObjStore::open(cfg.clone()).await?;
    assert!(!orphan_snap.exists());
    assert!(!orphan_log.exists());
    assert!(!orphan_tmp.exists());
    assert_eq!(reopened.get(&k1).await?.data, b"v1");
    assert_eq!(reopened.get(&k2).await?.data, b"v2");

    // Next checkpoint must overwrite the torn tail cleanly at `committed_len`.
    let k3 = ObjKey::parse("lr1_05/tear/k3")?;
    reopened.put(&k3, b"v3", PutCond::if_absent()).await?;
    let _ = reopened.checkpoint_catalog().await?;
    assert_eq!(fs::metadata(&log_path)?.len(), (SEG_LOG_REC_LEN * 2) as u64);
    drop(reopened);

    let final_store = DiskObjStore::open(cfg).await?;
    assert_eq!(final_store.get(&k1).await?.data, b"v1");
    assert_eq!(final_store.get(&k2).await?.data, b"v2");
    assert_eq!(final_store.get(&k3).await?.data, b"v3");
    Ok(())
  }))
}

#[test]
fn crash_orphan_idx_and_tmp_cleanup_before_and_after_compaction() -> TestResult {
  let dir = CleanDir(temp_root("crash-orphan"));
  let cfg = test_cfg(dir.0.clone());
  let cat_dir = dir.0.join(CATALOG_DIR);
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(cfg.clone()).await?;
    let mut expected = BTreeMap::new();
    for round in 0..5_u32 {
      for i in 0..150_u32 {
        let key_s = format!("lr1_05/c/{round}/{i:04}");
        let k = ObjKey::parse(&key_s)?;
        let val = format!("cv-{round}-{i:04}").into_bytes();
        store.put(&k, &val, PutCond::overwrite()).await?;
        expected.insert(key_s, val);
      }
      if round > 0 {
        let del_s = format!("lr1_05/c/{}/0005", round - 1);
        let del_k = ObjKey::parse(&del_s)?;
        assert!(store.delete(&del_k, DeleteCond::any()).await?);
        expected.remove(&del_s);
      }
      let _ = store.checkpoint_catalog().await?;
    }
    drop(store);

    // Simulate crash before manifest switch: orphan renamed `.idx`, in-flight `.idx.tmp`, and `catalog.man.tmp`.
    let orphan_idx = cat_dir.join("lsm_000999.idx");
    let orphan_idx_tmp = cat_dir.join("lsm_000998.idx.tmp");
    let orphan_man_tmp = cat_dir.join("catalog.man.tmp");
    fs::write(&orphan_idx, b"orphan-compacted-segment")?;
    fs::write(&orphan_idx_tmp, b"partial-compacted-segment")?;
    fs::write(&orphan_man_tmp, b"partial-manifest")?;

    let reopened = DiskObjStore::open(cfg.clone()).await?;
    assert!(!orphan_idx.exists());
    assert!(!orphan_idx_tmp.exists());
    assert!(!orphan_man_tmp.exists());
    verify_all_keys(&reopened, &expected).await?;

    // Switch manifest through chunked compaction, then reopen and verify full consistency.
    let before_cnt = count_lsm_segments(&cat_dir)?;
    assert!(before_cnt >= 5);
    assert!(reopened.compact_catalog_step_with_target(4 * 1024).await?);
    let after_names = list_dir_names(&cat_dir)?;
    assert!(after_names.iter().all(|n| !n.ends_with(".tmp")));
    drop(reopened);

    let after_reopen = DiskObjStore::open(cfg).await?;
    verify_all_keys(&after_reopen, &expected).await?;
    Ok(())
  }))
}

fn pseudo_random_bytes(seed: u64, len: usize) -> Vec<u8> {
  let mut state = seed.max(1);
  let mut out = Vec::with_capacity(len);
  for _ in 0..len {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    out.push(state as u8);
  }
  out
}

fn active_seg_snap_gen(cat_dir: &Path) -> Result<Option<u64>, Box<dyn Error>> {
  let mut gens = Vec::new();
  for name in list_dir_names(cat_dir)? {
    if let Some(rest) = name.strip_prefix("seg_table.snap.")
      && let Ok(g) = rest.parse::<u64>()
    {
      gens.push(g);
    }
  }
  Ok(gens.into_iter().max())
}

#[test]
fn deeper_overlap_from_wider_next_level_keeps_tombstone() -> TestResult {
  let dir = CleanDir(temp_root("deeper-tomb"));
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k_a = ObjKey::parse("k/a")?;
    let k_c = ObjKey::parse("k/c")?;
    let k_d = ObjKey::parse("k/d")?;
    let k_m = ObjKey::parse("k/m")?;

    // L1 ["k/a", "k/c"] promoted to L2 via tiny target budget.
    store.put(&k_a, b"old-a", PutCond::if_absent()).await?;
    store.put(&k_c, b"old-c", PutCond::if_absent()).await?;
    let _ = store.checkpoint_catalog().await?;
    assert!(store.compact_catalog_step_with_target(1024).await?);

    // 4 L0s deleting "k/a" and writing "k/m" -> merged into L1 ["k/a", "k/m"] keeping tombstone.
    assert!(store.delete(&k_a, DeleteCond::any()).await?);
    store.put(&k_m, b"m0", PutCond::overwrite()).await?;
    let _ = store.checkpoint_catalog().await?;
    for v in [b"m1", b"m2", b"m3"] {
      store.put(&k_m, v, PutCond::overwrite()).await?;
      let _ = store.checkpoint_catalog().await?;
    }
    assert!(store.compact_catalog_step_with_target(256 * 1024).await?);
    assert!(matches!(store.head(&k_a).await, Err(ObjErr::NotFound)));

    // 4 L0s solely at "k/d" (disjoint from L2 ["k/a", "k/c"], overlapping L1 ["k/a", "k/m"]).
    for v in [b"d1", b"d2", b"d3", b"d4"] {
      store.put(&k_d, v, PutCond::overwrite()).await?;
      let _ = store.checkpoint_catalog().await?;
    }
    assert!(store.compact_catalog_step_with_target(256 * 1024).await?);

    // Tombstone for "k/a" must survive because full input union ["k/a", "k/m"] overlaps L2.
    assert!(matches!(store.head(&k_a).await, Err(ObjErr::NotFound)));
    assert_eq!(store.get(&k_c).await?.data, b"old-c");
    assert_eq!(store.get(&k_d).await?.data, b"d4");
    assert_eq!(store.get(&k_m).await?.data, b"m3");
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    assert!(matches!(reopened.head(&k_a).await, Err(ObjErr::NotFound)));
    assert_eq!(reopened.get(&k_c).await?.data, b"old-c");
    assert_eq!(reopened.get(&k_d).await?.data, b"d4");
    assert_eq!(reopened.get(&k_m).await?.data, b"m3");
    Ok(())
  }))
}

#[test]
fn shared_catalog_concurrent_compaction_preserves_committed_segments() -> TestResult {
  let dir = CleanDir(temp_root("shared-compact"));
  let cfg = test_cfg(dir.0.clone());
  let cat_dir = dir.0.join(CATALOG_DIR);
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store_a = Rc::new(DiskObjStore::open(cfg.clone()).await?);
    let store_b = Rc::new(DiskObjStore::open(cfg.clone()).await?);
    assert!(store_a.is_catalog_shared());
    assert!(store_b.is_catalog_shared());

    let mut expected = BTreeMap::new();
    for round in 0..5_u32 {
      for i in 0..200_u32 {
        let key_s = format!("lr1_05/sh/{round}/k{i:04}");
        let k = ObjKey::parse(&key_s)?;
        let val = format!("sv-{round}-{i:04}").into_bytes();
        store_a.put(&k, &val, PutCond::overwrite()).await?;
        expected.insert(key_s, val);
      }
      let _ = store_a.checkpoint_catalog().await?;
    }

    let ca = Rc::clone(&store_a);
    let cb = Rc::clone(&store_b);
    let ta = spawn_local(async move { ca.compact_catalog_step_with_target(4 * 1024).await });
    let tb = spawn_local(async move { cb.compact_catalog_step_with_target(4 * 1024).await });
    let ra = ta.await??;
    let rb = tb.await??;
    assert!(ra || rb, "at least one handle must commit compaction");
    assert!(store_a.bg_compact_runs() + store_b.bg_compact_runs() >= 1);

    for name in list_dir_names(&cat_dir)? {
      assert!(!name.ends_with(".tmp"), "unexpected leftover tmp: {name}");
    }
    verify_all_keys(&store_a, &expected).await?;
    verify_all_keys(&store_b, &expected).await?;
    drop(store_b);
    drop(store_a);

    let reopened = DiskObjStore::open(cfg).await?;
    verify_all_keys(&reopened, &expected).await?;
    Ok(())
  }))
}

#[test]
fn incremental_seg_log_rolls_new_snapshot_at_threshold() -> TestResult {
  const SEG_BYTES: u64 = 64 * 1024;
  const USABLE_SEGS: u64 = 540;
  const TARGET_SEGS: usize = 520;
  const PAYLOAD_LEN: usize = 7000;

  let dir = CleanDir(temp_root("seg-roll"));
  let cap = SUPERBLOCK_GUARD_SIZE as u64 + USABLE_SEGS * SEG_BYTES;
  let mem = MemVolStore::new(cap, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let cat_dir = dir.0.join(CATALOG_DIR);
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), SEG_BYTES).await?;
    let mut seg_keys: BTreeMap<u64, Vec<(ObjKey, u64)>> = BTreeMap::new();
    let mut key_idx = 0_u64;
    while seg_keys.len() < TARGET_SEGS {
      if key_idx > 10_000 {
        return Err("exceeded max objects filling segments".into());
      }
      let key = ObjKey::parse(&format!("s/{key_idx:05}"))?;
      let payload = pseudo_random_bytes(key_idx + 1, PAYLOAD_LEN);
      store.put(&key, &payload, PutCond::if_absent()).await?;
      let entry = store
        .catalog_entry(&key)
        .await?
        .ok_or("missing entry after put")?;
      seg_keys
        .entry(entry.vol_id)
        .or_default()
        .push((key, key_idx + 1));
      key_idx += 1;
    }
    let _ = store.checkpoint_catalog().await?;

    let start_gen = active_seg_snap_gen(&cat_dir)?.ok_or("missing initial seg_table snapshot")?;
    let start_snap = cat_dir.join(format!("seg_table.snap.{start_gen:06}"));
    let start_log = cat_dir.join(format!("seg_table.log.{start_gen:06}"));
    let mut deleted_keys = Vec::new();
    let mut prev_log_len = fs::metadata(&start_log).map_or(0, |m| m.len());
    let mut rolled_gen = None;

    for _round in 0..24_usize {
      let mut round_deleted = 0_usize;
      for keys in seg_keys.values_mut() {
        if let Some((k, _)) = keys.pop() {
          assert!(store.delete(&k, DeleteCond::any()).await?);
          deleted_keys.push(k);
          round_deleted += 1;
        }
      }
      if round_deleted == 0 {
        break;
      }
      let _ = store.checkpoint_catalog().await?;
      let cur_gen = active_seg_snap_gen(&cat_dir)?.ok_or("missing seg_table snapshot")?;
      if cur_gen > start_gen {
        rolled_gen = Some(cur_gen);
        break;
      }
      let cur_log_len = fs::metadata(&start_log)?.len();
      assert!(cur_log_len > prev_log_len);
      prev_log_len = cur_log_len;
    }

    let new_gen = rolled_gen.ok_or("expected incremental seg_table log to roll snapshot")?;
    assert_eq!(new_gen, start_gen + 1);
    assert!(!start_snap.exists());
    assert!(!start_log.exists());
    assert!(
      cat_dir
        .join(format!("seg_table.snap.{new_gen:06}"))
        .exists()
    );
    assert!(!cat_dir.join(format!("seg_table.log.{new_gen:06}")).exists());
    drop(store);

    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem, SEG_BYTES).await?;
    for k in deleted_keys.iter().take(64) {
      assert!(matches!(reopened.head(k).await, Err(ObjErr::NotFound)));
    }
    for keys in seg_keys.values().take(16) {
      if let Some((k, seed)) = keys.first() {
        assert_eq!(
          reopened.get(k).await?.data,
          pseudo_random_bytes(*seed, PAYLOAD_LEN)
        );
      }
    }
    Ok(())
  }))
}

#[test]
fn bg_compaction_point_read_p99_under_10ms() -> TestResult {
  let dir = CleanDir(temp_root("read-p99"));
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = Rc::new(DiskObjStore::open(cfg).await?);
    let mut keys = Vec::with_capacity(2000);
    for round in 0..5_u32 {
      for i in 0..400_u32 {
        let key_s = format!("lr1_05/lat/{round}/k{i:04}");
        let k = ObjKey::parse(&key_s)?;
        let val = format!("lv-{round}-{i:04}").into_bytes();
        store.put(&k, &val, PutCond::overwrite()).await?;
        keys.push((k, val));
      }
      let _ = store.checkpoint_catalog().await?;
    }

    let done = Rc::new(Cell::new(false));
    let done_task = Rc::clone(&done);
    let compact_store = Rc::clone(&store);
    let compact_task = spawn_local(async move {
      let res = compact_store
        .compact_catalog_step_with_target(4 * 1024)
        .await;
      done_task.set(true);
      res
    });

    let mut latencies = Vec::new();
    let mut idx = 0_usize;
    while !done.get() {
      let (k, want) = &keys[idx % keys.len()];
      idx += 1;
      let start = Instant::now();
      let got = store.get(k).await?.data;
      latencies.push(start.elapsed());
      assert_eq!(&got, want);
      yield_now().await;
    }

    assert!(compact_task.await??);
    assert!(!latencies.is_empty(), "expected point reads during compact");
    latencies.sort_unstable();
    let p99_idx = ((latencies.len() * 99) / 100).min(latencies.len() - 1);
    let p99 = latencies[p99_idx];
    assert!(
      p99 <= Duration::from_millis(10),
      "point read P99 exceeded 10ms during compaction: {p99:?} (samples={})",
      latencies.len()
    );
    Ok(())
  }))
}

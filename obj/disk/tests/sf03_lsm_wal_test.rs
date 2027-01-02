//! Regression and acceptance tests for SF03: tiered immutable LSM catalog and streaming WAL.

use std::{
  collections::BTreeMap,
  env::temp_dir,
  fs::{self, OpenOptions},
  io::Write,
  iter::empty,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_WAL_FILE, CatalogEntry, CatalogIndex, CheckpointMeta, DiskCfg, DiskObjStore,
  SyncPolicy,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond,
};
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-sf03-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn lsm_tiered_checkpoints_preserve_overwrites_tombstones_and_bounds_io() {
  let dir = CleanDir(temp_root("lsm-tiers"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open(cfg.clone()).await.unwrap();
    let mut expected: BTreeMap<String, Vec<u8>> = BTreeMap::new();

    // 7 rounds * 600 keys + explicit checkpoints -> creates L0 segments and triggers L0->L1 compaction.
    for round in 0..7_u32 {
      for i in 0..600_u32 {
        let idx = round * 600 + i;
        let k_str = format!("lsm/key/{idx:05}");
        let k = ObjKey::parse(&k_str).unwrap();
        let val = format!("v-{round}-{idx:05}").into_bytes();
        store.put(&k, &val, PutCond::overwrite()).await.unwrap();
        expected.insert(k_str, val);
      }
      // Overwrite and delete keys from earlier rounds across LSM levels.
      if round > 0 {
        let k_over_str = format!("lsm/key/{:05}", (round - 1) * 600 + 10);
        let k_over = ObjKey::parse(&k_over_str).unwrap();
        let new_val = format!("overwritten-r{round}").into_bytes();
        store
          .put(&k_over, &new_val, PutCond::overwrite())
          .await
          .unwrap();
        expected.insert(k_over_str, new_val);

        let k_del_str = format!("lsm/key/{:05}", (round - 1) * 600 + 20);
        let k_del = ObjKey::parse(&k_del_str).unwrap();
        assert!(store.delete(&k_del, DeleteCond::any()).await.unwrap());
        expected.remove(&k_del_str);
      }
      let _ = store.checkpoint_catalog().await.unwrap();
    }

    let catalog_dir = dir.0.join(CATALOG_DIR);
    assert!(catalog_dir.join("catalog.man").exists());
    assert!(!catalog_dir.join("catalog.idx").exists());
    // Immutable lsm_*.idx segments must exist alongside catalog.man.
    let lsm_files: Vec<String> = fs::read_dir(&catalog_dir)
      .unwrap()
      .filter_map(|e| e.ok())
      .filter_map(|e| e.file_name().into_string().ok())
      .filter(|n| n.starts_with("lsm_") && n.ends_with(".idx"))
      .collect();
    assert!(
      !lsm_files.is_empty(),
      "expected immutable lsm_*.idx segments after 7 checkpoints"
    );

    // Forward scan via list_page across all LSM levels + overlay.
    let mut got_keys = Vec::new();
    let mut cursor = None;
    loop {
      let page = store
        .list_page(&ListPageReq {
          prefix: "lsm/key/".into(),
          start_after: cursor,
          limit: 500,
        })
        .await
        .unwrap();
      for item in &page.item_li {
        got_keys.push(item.key.as_str().to_owned());
      }
      if !page.truncated {
        break;
      }
      cursor = page.next_cursor;
    }
    let exp_keys: Vec<String> = expected.keys().cloned().collect();
    assert_eq!(got_keys, exp_keys);

    // Reverse cursor scan across all LSM levels.
    let mut rev_cur = store.catalog_cursor().await.unwrap();
    rev_cur.seek_prefix_last("lsm/key/").await.unwrap();
    let mut rev_keys = Vec::new();
    while let Some((k, _)) = rev_cur.prev_entry().await.unwrap() {
      rev_keys.push(k.as_str().to_owned());
    }
    let exp_rev: Vec<String> = exp_keys.iter().rev().cloned().collect();
    assert_eq!(rev_keys, exp_rev);
    drop(store);

    // Reopen from catalog.man + LSM segments and verify point reads and deletions.
    let reopened = DiskObjStore::open(cfg).await.unwrap();
    for check_idx in [0_u32, 10, 20, 610, 620, 2410, 2420, 4199] {
      let k_str = format!("lsm/key/{check_idx:05}");
      let k = ObjKey::parse(&k_str).unwrap();
      match expected.get(&k_str) {
        Some(v) => assert_eq!(reopened.get(&k).await.unwrap().data, *v),
        None => assert!(matches!(reopened.head(&k).await, Err(ObjErr::NotFound))),
      }
    }
  }));
}

#[test]
fn streaming_wal_recovers_eof_zero_and_sector_tear_but_rejects_mid_stream_corrupt() {
  let dir = CleanDir(temp_root("wal-stream"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let wal_path = dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE);

    let store = DiskObjStore::open(cfg.clone()).await.unwrap();
    // Write enough keys so WAL exceeds 4 KiB sector boundary.
    let mut expected = BTreeMap::new();
    for i in 0..80_u32 {
      let k_str = format!("wal/k/{i:03}");
      let k = ObjKey::parse(&k_str).unwrap();
      let v = format!("payload-{i:03}").into_bytes();
      store.put(&k, &v, PutCond::if_absent()).await.unwrap();
      expected.insert(k_str, v);
    }
    drop(store);

    // 1. Append a sector-straddling torn frame at EOF (first sector non-zero, trailing sector zeroed).
    let orig_wal = fs::read(&wal_path).unwrap();
    assert!(orig_wal.len() > 4096);
    {
      let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
      // Pad with one partial frame starting before next 4096 boundary and zeroed across boundary.
      let rem_in_sec = 4096 - (orig_wal.len() % 4096);
      let hdr_prefix = &orig_wal[..24];
      // Copy header of a valid AnyFrame with updated length and header CRC crossing sector boundary, followed by zeros.
      let mut torn = vec![0_u8; rem_in_sec + 128];
      torn[..hdr_prefix.len()].copy_from_slice(hdr_prefix);
      let fake_len = (rem_in_sec + 64) as u32;
      torn[12..16].copy_from_slice(&fake_len.to_le_bytes());
      torn[16..20].copy_from_slice(&0xdead_beef_u32.to_le_bytes());
      let hdr_crc = Checksum::crc32c(&torn[..20]).value;
      torn[20..24].copy_from_slice(&hdr_crc.to_le_bytes());
      f.write_all(&torn).unwrap();
      f.sync_all().unwrap();
    }

    let reopened = DiskObjStore::open(cfg.clone()).await.unwrap();
    assert_eq!(fs::read(&wal_path).unwrap(), orig_wal);
    for (k_str, v) in &expected {
      let k = ObjKey::parse(k_str).unwrap();
      assert_eq!(reopened.get(&k).await.unwrap().data, *v);
    }

    // 2. Append trailing all-zero 4 KiB sector at EOF -> cleanly truncated on reopen.
    drop(reopened);
    {
      let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
      f.write_all(&[0_u8; 4096]).unwrap();
      f.sync_all().unwrap();
    }
    let reopened2 = DiskObjStore::open(cfg.clone()).await.unwrap();
    assert_eq!(fs::read(&wal_path).unwrap(), orig_wal);
    drop(reopened2);

    // 3. Corrupt a historical committed frame mid-stream -> must fail with ObjErr::Corrupt.
    let mut bad_wal = orig_wal;
    bad_wal[64] ^= 0x5A;
    fs::write(&wal_path, &bad_wal).unwrap();
    assert!(matches!(
      DiskObjStore::open(cfg).await,
      Err(ObjErr::Corrupt { .. })
    ));
  }));
}

#[test]
fn rv54_01_cascade_compaction_never_overwrites_segments_or_bypasses_manifest() {
  let dir = CleanDir(temp_root("rv54-01-cascade"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let catalog_dir = dir.0.join(CATALOG_DIR);
    let man_path = catalog_dir.join("catalog.man");
    let idx_path = catalog_dir.join("catalog.idx");
    let store = DiskObjStore::open_dir(cfg.clone()).await.unwrap();

    // 1. Seed > L1_TARGET_BYTES (2 MiB) so legacy catalog.idx exceeds L1 budget.
    for i in 0..4000_usize {
      let k_str = format!("rv54/l1/{i:05}/{}", "k".repeat(480));
      let k = ObjKey::parse(&k_str).unwrap();
      store.put(&k, b"v", PutCond::overwrite()).await.unwrap();
    }
    let _ = store.checkpoint_catalog().await.unwrap();
    drop(store);

    // Keep the seed below the automatic flush threshold. A legacy catalog
    // has exactly one index, with no manifest or loose segments.
    let mut files = fs::read_dir(&catalog_dir)
      .unwrap()
      .map(|e| e.unwrap().path())
      .filter(|p| {
        p.file_name()
          .and_then(|n| n.to_str())
          .is_some_and(|n| n.starts_with("lsm_") && n.ends_with(".idx"))
      });
    let segment = files.next().unwrap();
    assert!(files.next().is_none());
    assert!(fs::metadata(&segment).unwrap().len() > 2 * 1024 * 1024);
    assert!(!idx_path.exists());
    let segment_before = fs::read(&segment).unwrap();
    let man_before = fs::read(&man_path).unwrap();
    fs::rename(&segment, &idx_path).unwrap();
    fs::remove_file(&man_path).unwrap();
    let err = DiskObjStore::open_dir(cfg.clone()).await.err().unwrap();
    assert!(matches!(err, ObjErr::Backend(msg) if msg.contains("missing manifest")));
    assert_eq!(fs::read(&idx_path).unwrap(), segment_before);
    fs::rename(&idx_path, &segment).unwrap();
    fs::write(&man_path, &man_before).unwrap();

    let store2 = DiskObjStore::open_dir(cfg.clone()).await.unwrap();
    store2
      .put(
        &ObjKey::parse("rv54/l0/cascade-trigger").unwrap(),
        b"trigger",
        PutCond::overwrite(),
      )
      .await
      .unwrap();
    let _ = store2.checkpoint_catalog().await.unwrap();
    drop(store2);

    if segment.exists() {
      assert_eq!(
        fs::read(&segment).unwrap(),
        segment_before,
        "cascade compaction must never overwrite existing LSM segments in place"
      );
    }
    assert!(!idx_path.exists());

    let reopened = DiskObjStore::open_dir(cfg).await.unwrap();
    for i in [0, 3999] {
      let key = ObjKey::parse(&format!("rv54/l1/{i:05}/{}", "k".repeat(480))).unwrap();
      assert_eq!(reopened.get(&key).await.unwrap().data, b"v");
    }
    let trigger = ObjKey::parse("rv54/l0/cascade-trigger").unwrap();
    assert_eq!(reopened.get(&trigger).await.unwrap().data, b"trigger");
    drop(reopened);

    // 2. Verify CatalogLsm::open never bypasses committed catalog.man L0 segments due to a higher-gen catalog.idx.
    let dir2 = CleanDir(temp_root("rv54-01-man-auth"));
    let cfg2 = DiskCfg {
      root: dir2.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let s = DiskObjStore::open_dir(cfg2.clone()).await.unwrap();
    s.put(
      &ObjKey::parse("rv54/base").unwrap(),
      b"base",
      PutCond::if_absent(),
    )
    .await
    .unwrap();
    let _ = s.checkpoint_catalog().await.unwrap();
    s.put(
      &ObjKey::parse("rv54/l0-committed").unwrap(),
      b"keep-me",
      PutCond::if_absent(),
    )
    .await
    .unwrap();
    let _ = s.checkpoint_catalog().await.unwrap();
    drop(s);

    // Write a higher-gen catalog.idx that does not contain rv54/l0-committed (simulating stale/orphan idx).
    CatalogIndex::write_sorted_checkpoint(
      &dir2.0.join(CATALOG_DIR),
      empty::<(String, CatalogEntry)>(),
      &[],
      CheckpointMeta {
        checkpoint_lsn: 1,
        max_version: 1,
        idx_gen: 99,
      },
      SyncPolicy::Buffered,
    )
    .await
    .unwrap();

    let reopened = DiskObjStore::open_dir(cfg2).await.unwrap();
    assert_eq!(
      reopened
        .get(&ObjKey::parse("rv54/l0-committed").unwrap())
        .await
        .unwrap()
        .data,
      b"keep-me"
    );
    drop(reopened);

    // 3. Run 20 consecutive cross-level checkpoints and verify zero catalog.idx, zero .tmp orphans,
    // and strict immutability of segment filenames.
    let dir3 = CleanDir(temp_root("rv54-01-20-ckpts"));
    let cfg3 = DiskCfg {
      root: dir3.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let s3 = DiskObjStore::open_dir(cfg3.clone()).await.unwrap();
    let cat3 = dir3.0.join(CATALOG_DIR);
    for round in 0..20_u32 {
      let k = ObjKey::parse(&format!("rv54/c/{round:02}")).unwrap();
      s3.put(&k, format!("v-{round}").as_bytes(), PutCond::overwrite())
        .await
        .unwrap();
      let _ = s3.checkpoint_catalog().await.unwrap();
      assert!(
        !cat3.join("catalog.idx").exists(),
        "new checkpoints must never create catalog.idx"
      );
      for entry in fs::read_dir(&cat3).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        assert!(
          !name.ends_with(".tmp"),
          "orphan tmp file left after checkpoint: {name}"
        );
      }
    }
    drop(s3);
    let reopened3 = DiskObjStore::open_dir(cfg3).await.unwrap();
    for round in 0..20_u32 {
      let k = ObjKey::parse(&format!("rv54/c/{round:02}")).unwrap();
      assert_eq!(
        reopened3.get(&k).await.unwrap().data,
        format!("v-{round}").as_bytes()
      );
    }
  }));
}

#[hio::test]
async fn directory_checkpoint_requires_manifest_before_cleanup() {
  let dir = CleanDir(temp_root("lost-dir-manifest"));
  let cfg = DiskCfg::new(dir.0.clone());
  let key = ObjKey::parse("restore/value").unwrap();
  let store = DiskObjStore::open_dir(cfg.clone()).await.unwrap();
  let reader = DiskObjStore::open_dir(cfg.clone())
    .await
    .unwrap()
    .with_shared_catalog(true);
  store
    .put(&key, b"saved", PutCond::if_absent())
    .await
    .unwrap();
  store.checkpoint_catalog().await.unwrap();
  let id = store.vol_uuid();

  let catalog = dir.0.join(CATALOG_DIR);
  let man = catalog.join("catalog.man");
  let idx = catalog.join("catalog.idx");
  let saved = dir.0.join("saved.man");
  fs::rename(&man, &saved).unwrap();
  let snapshot = || {
    fs::read_dir(&catalog)
      .unwrap()
      .map(|entry| {
        let path = entry.unwrap().path();
        let bytes = fs::read(&path).unwrap();
        (path, bytes)
      })
      .collect::<BTreeMap<_, _>>()
  };
  let image = snapshot();
  assert_eq!(image[&catalog.join(CATALOG_WAL_FILE)].len(), 0);
  assert!(!idx.exists());
  let mut segments = image.iter().filter(|(path, _)| {
    let name = path.file_name().unwrap().to_string_lossy();
    name.starts_with("lsm_") && name.ends_with(".idx")
  });
  let (path, segment) = segments.next().unwrap();
  assert!(segments.next().is_none());
  let read = reader.catalog_entry(&key).await;
  assert!(matches!(read, Err(ObjErr::Backend(msg)) if msg.contains("missing manifest")));
  let checkpoint = store.checkpoint_catalog().await;
  assert!(matches!(checkpoint, Err(ObjErr::Backend(msg)) if msg.contains("missing manifest")));
  assert!(image == snapshot());
  drop(reader);
  drop(store);
  fs::remove_file(catalog.join("catalog.lock")).unwrap();
  let image = snapshot();
  let result = DiskObjStore::open_dir(cfg.clone()).await;
  assert!(matches!(result, Err(ObjErr::Backend(msg)) if msg.contains("missing manifest")));
  assert!(image == snapshot());

  // A matching generation, length and footer alone cannot prove equivalence.
  let mut stale = segment.clone();
  stale[0] ^= 1;
  fs::write(&idx, stale).unwrap();
  let before = snapshot();
  let result = DiskObjStore::open_dir(cfg.clone()).await;
  assert!(matches!(result, Err(ObjErr::Backend(msg)) if msg.contains("missing manifest")));
  assert!(before == snapshot());
  fs::remove_file(&idx).unwrap();
  fs::rename(&saved, &man).unwrap();
  let restored = DiskObjStore::open_dir(cfg.clone()).await.unwrap();
  assert_eq!(restored.vol_uuid(), id);
  assert_eq!(restored.get(&key).await.unwrap().data, b"saved");
  drop(restored);

  // A genuine pre-manifest catalog contains only catalog.idx.
  fs::rename(&man, saved).unwrap();
  fs::rename(path, idx).unwrap();
  let before = snapshot();
  let result = DiskObjStore::open_dir(cfg).await;
  assert!(matches!(result, Err(ObjErr::Backend(msg)) if msg.contains("missing manifest")));
  assert!(before == snapshot());
  let _ = id;
}

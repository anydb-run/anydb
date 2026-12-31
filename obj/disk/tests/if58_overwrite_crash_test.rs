//! IF58 overwrite crash/power-loss regression tests for O13 handoff.
//!
//! Covers all 4 overwrite cutpoints (`after new payload write`, `before catalog append`,
//! `half catalog record`, `after durable catalog log before return`) across 20 rounds each.

use std::{
  env,
  fs::{self, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_WAL_FILE, DiskCfg, DiskObjStore, SyncPolicy,
  seg_proto::SUPERBLOCK_GUARD_SIZE,
};
use anydb_spi_obj::{ChecksumAlg, ObjKey, ObjMeta, ObjStore, PutCond, RangeSpec};
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  env::temp_dir().join(format!("anydb-if58-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn disk_cfg(root: &Path) -> DiskCfg {
  DiskCfg {
    root: root.to_path_buf(),
    block_byte: 64,
    sync_policy: SyncPolicy::SyncAll,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

async fn assert_committed_intact_and_cas_follow_up(
  cfg: &DiskCfg,
  key: &ObjKey,
  expected_meta: &ObjMeta,
  expected_payload: &[u8],
  next_payload: &[u8],
) {
  let reopened = DiskObjStore::open(cfg.clone()).await.unwrap();
  let got = reopened.get(key).await.unwrap();
  assert_eq!(&got.meta, expected_meta);
  assert_eq!(got.data, expected_payload);

  let head = reopened.head(key).await.unwrap();
  assert_eq!(&head, expected_meta);

  let mid_off = (expected_payload.len() / 3) as u64;
  let sub_len = (expected_payload.len() / 2).max(1) as u32;
  let slice = reopened
    .range_read(
      key,
      RangeSpec {
        off: mid_off,
        len: sub_len,
      },
    )
    .await
    .unwrap();
  assert_eq!(
    slice,
    expected_payload[mid_off as usize..mid_off as usize + sub_len as usize]
  );

  let cas_meta = reopened
    .put(key, next_payload, PutCond::if_version(head.version))
    .await
    .unwrap();
  assert!(cas_meta.version > head.version);
  drop(reopened);

  let reopened_after_cas = DiskObjStore::open(cfg.clone()).await.unwrap();
  let got_next = reopened_after_cas.get(key).await.unwrap();
  assert_eq!(got_next.meta, cas_meta);
  assert_eq!(got_next.data, next_payload);
}

#[test]
fn if58_cutpoint_1_after_new_payload_write_20_rounds() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    for round in 0..20_u32 {
      let dir = CleanDir(temp_root(&format!("cp1-{round}")));
      let cfg = disk_cfg(&dir.0);
      let store = DiskObjStore::open(cfg.clone()).await.unwrap();
      let key = ObjKey::parse(&format!("if58/cp1/{round}")).unwrap();
      let payload_a = vec![0x11_u8.wrapping_add(round as u8); 320];
      let payload_b = vec![0x77_u8.wrapping_add(round as u8); 512];
      let payload_c = vec![0x99_u8.wrapping_add(round as u8); 256];

      let meta_a = store
        .put(&key, &payload_a, PutCond::if_absent())
        .await
        .unwrap();
      drop(store);

      // Cutpoint 1: new payload staged into temp file before replacing/appending catalog.
      fs::create_dir_all(dir.0.join("tmp")).unwrap();
      let staged_tmp = dir.0.join("tmp").join(format!("crash-stage-{round}.tmp"));
      fs::write(&staged_tmp, &payload_b).unwrap();

      assert_committed_intact_and_cas_follow_up(&cfg, &key, &meta_a, &payload_a, &payload_c).await;
    }
  }));
}

#[test]
fn if58_cutpoint_3_half_catalog_record_20_rounds() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    for round in 0..20_u32 {
      let dir = CleanDir(temp_root(&format!("cp3-{round}")));
      let cfg = disk_cfg(&dir.0);
      let store = DiskObjStore::open(cfg.clone()).await.unwrap();
      let key = ObjKey::parse(&format!("if58/cp3/{round}")).unwrap();
      let payload_a = vec![0x22_u8.wrapping_add(round as u8); 320];
      let payload_c = vec![0xAA_u8.wrapping_add(round as u8); 256];

      let meta_a = store
        .put(&key, &payload_a, PutCond::if_absent())
        .await
        .unwrap();
      drop(store);

      // Cutpoint 3: half-written catalog WAL frame at EOF while committed data A remains intact.
      let wal_path = dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
      let wal_bytes = fs::read(&wal_path).unwrap();
      let half_len = (wal_bytes.len() / 2).max(8);
      {
        let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
        f.write_all(&wal_bytes[..half_len]).unwrap();
        f.sync_all().unwrap();
      }

      assert_committed_intact_and_cas_follow_up(&cfg, &key, &meta_a, &payload_a, &payload_c).await;
    }
  }));
}

#[test]
fn if58_cutpoint_4_after_durable_catalog_before_return_20_rounds() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    for round in 0..20_u32 {
      let dir = CleanDir(temp_root(&format!("cp4-{round}")));
      let cfg = disk_cfg(&dir.0);
      let store = DiskObjStore::open(cfg.clone()).await.unwrap();
      let key = ObjKey::parse(&format!("if58/cp4/{round}")).unwrap();
      let payload_a = vec![0x33_u8.wrapping_add(round as u8); 320];
      let payload_b = vec![0x55_u8.wrapping_add(round as u8); 512];
      let payload_c = vec![0xBB_u8.wrapping_add(round as u8); 256];

      store
        .put(&key, &payload_a, PutCond::if_absent())
        .await
        .unwrap();
      // Cutpoint 4: overwrite durable in catalog WAL & payload; simulate crash right before caller return.
      let meta_b = store
        .put(&key, &payload_b, PutCond::overwrite())
        .await
        .unwrap();
      drop(store);

      assert_committed_intact_and_cas_follow_up(&cfg, &key, &meta_b, &payload_b, &payload_c).await;
    }
  }));
}

/// Full 4-cutpoint O13 acceptance test (20 rounds per cutpoint).
#[test]
fn if58_o13_full_4_cutpoints_20_rounds() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    for round in 0..20_u32 {
      // Capture serialized B frame bytes and WAL frame from a reference store to inject exact cutpoints.
      let ref_dir = CleanDir(temp_root(&format!("ref-{round}")));
      let ref_cfg = disk_cfg(&ref_dir.0);
      let ref_store = DiskObjStore::open(ref_cfg).await.unwrap();
      let key = ObjKey::parse(&format!("if58/o13/{round}")).unwrap();
      let payload_a = vec![0x41_u8.wrapping_add(round as u8); 384];
      let payload_b = vec![0x82_u8.wrapping_add(round as u8); 640];
      let payload_c = vec![0xC3_u8.wrapping_add(round as u8); 280];

      ref_store
        .put(&key, &payload_a, PutCond::if_absent())
        .await
        .unwrap();
      let ref_entry_a = ref_store.catalog_entry(&key).await.unwrap().unwrap();
      let ref_wal_before = fs::read(ref_dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE)).unwrap();
      let ref_meta_b = ref_store
        .put(&key, &payload_b, PutCond::overwrite())
        .await
        .unwrap();
      let ref_entry_b = ref_store.catalog_entry(&key).await.unwrap().unwrap();
      let ref_wal_after = fs::read(ref_dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE)).unwrap();
      let ref_b_frame = &ref_wal_after[ref_wal_before.len()..];
      let ref_seg = fs::read(ref_dir.0.join("segments").join("seg_000000.dat")).unwrap();
      let b_abs_off = SUPERBLOCK_GUARD_SIZE + ref_entry_b.offset as usize;
      let b_len = 32 + key.as_str().len() + payload_b.len();
      let ref_b_seg_bytes = ref_seg[b_abs_off..b_abs_off + b_len].to_vec();
      let b_rel_off = b_abs_off;
      let _ = ref_entry_a;
      drop(ref_store);

      // Cutpoint 1: after staging payload B in tmp before segment/catalog write.
      {
        let dir = CleanDir(temp_root(&format!("o13-cp1-{round}")));
        let cfg = disk_cfg(&dir.0);
        let store = DiskObjStore::open(cfg.clone()).await.unwrap();
        let meta_a = store
          .put(&key, &payload_a, PutCond::if_absent())
          .await
          .unwrap();
        drop(store);
        fs::create_dir_all(dir.0.join("tmp")).unwrap();
        fs::write(dir.0.join("tmp").join("pending-b.tmp"), &ref_b_seg_bytes).unwrap();
        assert_committed_intact_and_cas_follow_up(&cfg, &key, &meta_a, &payload_a, &payload_c)
          .await;
      }

      // Cutpoint 2: after appending B frame durably into segment tail BEFORE catalog append.
      {
        let dir = CleanDir(temp_root(&format!("o13-cp2-{round}")));
        let cfg = disk_cfg(&dir.0);
        let store = DiskObjStore::open(cfg.clone()).await.unwrap();
        let meta_a = store
          .put(&key, &payload_a, PutCond::if_absent())
          .await
          .unwrap();
        drop(store);
        let seg_path = dir.0.join("segments").join("seg_000000.dat");
        let mut f = OpenOptions::new()
          .read(true)
          .write(true)
          .open(&seg_path)
          .unwrap();
        use std::io::{Seek, SeekFrom};
        f.seek(SeekFrom::Start(b_rel_off as u64)).unwrap();
        f.write_all(&ref_b_seg_bytes).unwrap();
        f.sync_all().unwrap();
        assert_committed_intact_and_cas_follow_up(&cfg, &key, &meta_a, &payload_a, &payload_c)
          .await;
      }

      // Cutpoint 3: B frame appended + half catalog WAL record appended.
      {
        let dir = CleanDir(temp_root(&format!("o13-cp3-{round}")));
        let cfg = disk_cfg(&dir.0);
        let store = DiskObjStore::open(cfg.clone()).await.unwrap();
        let meta_a = store
          .put(&key, &payload_a, PutCond::if_absent())
          .await
          .unwrap();
        drop(store);
        let seg_path = dir.0.join("segments").join("seg_000000.dat");
        let mut sf = OpenOptions::new()
          .read(true)
          .write(true)
          .open(&seg_path)
          .unwrap();
        use std::io::{Seek, SeekFrom};
        sf.seek(SeekFrom::Start(b_rel_off as u64)).unwrap();
        sf.write_all(&ref_b_seg_bytes).unwrap();
        sf.sync_all().unwrap();

        let wal_path = dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
        let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
        f.write_all(&ref_b_frame[..ref_b_frame.len() / 2]).unwrap();
        f.sync_all().unwrap();
        assert_committed_intact_and_cas_follow_up(&cfg, &key, &meta_a, &payload_a, &payload_c)
          .await;
      }

      // Cutpoint 4: after durable catalog log before return (must read B intact).
      {
        let dir = CleanDir(temp_root(&format!("o13-cp4-{round}")));
        let cfg = disk_cfg(&dir.0);
        let store = DiskObjStore::open(cfg.clone()).await.unwrap();
        store
          .put(&key, &payload_a, PutCond::if_absent())
          .await
          .unwrap();
        store
          .put(&key, &payload_b, PutCond::overwrite())
          .await
          .unwrap();
        drop(store);
        assert_committed_intact_and_cas_follow_up(&cfg, &key, &ref_meta_b, &payload_b, &payload_c)
          .await;
      }
    }
  }));
}

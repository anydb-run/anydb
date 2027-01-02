//! O09 disk tests: CRC32/CRC32C vectors, tag-swap rejection, and legacy frame rejection.

use std::{
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_WAL_FILE, DiskCfg, DiskObjStore, SyncPolicy,
  seg_proto::SUPERBLOCK_GUARD_SIZE,
};
use anydb_spi_obj::{Checksum, ChecksumAlg, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec};
use anydb_spi_type::Epoch;
use hio::Runtime;

const STD_VEC: &[u8] = b"123456789";
const EXPECTED_CRC32: u32 = 0xcbf4_3926;
const EXPECTED_CRC32C: u32 = 0xe306_9283;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-o09-disk-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn recompute_frame_record_crc32c(frame: &mut [u8]) {
  let c = Checksum::crc32c(&[&frame[..28], &frame[32..]].concat()).value;
  frame[28..32].copy_from_slice(&c.to_le_bytes());
}

#[test]
fn disk_persists_both_crc32_and_crc32c_and_rejects_swapped_publish() {
  let dir = CleanDir(temp_root("both"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 64,
      sync_policy: SyncPolicy::SyncAll,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open(cfg.clone()).await.unwrap();

    // Swapped tag must fail before creating any data file or catalog entry.
    let k_bad = ObjKey::parse("vec/bad").unwrap();
    assert!(matches!(
      store
        .put_verified(
          &k_bad,
          STD_VEC,
          PutCond::if_absent(),
          Checksum::new(ChecksumAlg::Crc32c, EXPECTED_CRC32),
        )
        .await,
      Err(ObjErr::Corrupt { .. })
    ));
    assert!(matches!(store.head(&k_bad).await, Err(ObjErr::NotFound)));
    assert!(!dir.0.join("data").exists());

    // Valid CRC32C and CRC32 entries coexist cleanly across reopen.
    let k_32c = ObjKey::parse("vec/crc32c").unwrap();
    let m_32c = store
      .put_verified(
        &k_32c,
        STD_VEC,
        PutCond::if_absent(),
        Checksum::crc32c(STD_VEC),
      )
      .await
      .unwrap();
    assert_eq!(
      m_32c.checksum,
      Checksum::new(ChecksumAlg::Crc32c, EXPECTED_CRC32C)
    );

    let k_32 = ObjKey::parse("vec/crc32").unwrap();
    let m_32 = store
      .put_verified(
        &k_32,
        STD_VEC,
        PutCond::if_absent(),
        Checksum::crc32(STD_VEC),
      )
      .await
      .unwrap();
    assert_eq!(
      m_32.checksum,
      Checksum::new(ChecksumAlg::Crc32, EXPECTED_CRC32)
    );
    drop(store);

    let reopened = DiskObjStore::open(cfg).await.unwrap();
    assert_eq!(
      reopened.head(&k_32c).await.unwrap().checksum,
      m_32c.checksum
    );
    assert_eq!(reopened.get(&k_32c).await.unwrap().data, STD_VEC);
    assert_eq!(reopened.head(&k_32).await.unwrap().checksum, m_32.checksum);
    assert_eq!(reopened.get(&k_32).await.unwrap().data, STD_VEC);
    assert_eq!(
      reopened
        .range_read(&k_32, RangeSpec { off: 2, len: 5 })
        .await
        .unwrap(),
      b"34567"
    );
  }));
}

#[test]
fn disk_rejects_swapped_footer_alg_and_legacy_v2_obj_and_fence() {
  let dir = CleanDir(temp_root("swap-legacy"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let cfg = DiskCfg::new(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await.unwrap();
    let key = ObjKey::parse("vec/only").unwrap();
    store
      .put_verified(
        &key,
        STD_VEC,
        PutCond::if_absent(),
        Checksum::crc32c(STD_VEC),
      )
      .await
      .unwrap();
    assert_eq!(
      store.fence_epoch("scope-a", Epoch(3)).await.unwrap(),
      Epoch(3)
    );

    let entry = store.catalog_entry(&key).await.unwrap().unwrap();
    let seg_path = dir.0.join("segments").join("seg_000000.dat");
    let orig_seg = fs::read(&seg_path).unwrap();
    let f_start = SUPERBLOCK_GUARD_SIZE + entry.offset as usize;

    let frame_end = f_start + 32 + usize::from(entry.key_len) + entry.stored_len as usize;

    // Unsupported FrameHeader version with valid record CRC must be rejected.
    let mut bad_ver = orig_seg.clone();
    bad_ver[f_start + 4..f_start + 6].copy_from_slice(&99_u16.to_le_bytes());
    recompute_frame_record_crc32c(&mut bad_ver[f_start..frame_end]);
    fs::write(&seg_path, &bad_ver).unwrap();
    assert!(matches!(
      store.head_verified(&key).await,
      Err(ObjErr::Corrupt { .. })
    ));
    assert!(matches!(store.get(&key).await, Err(ObjErr::Corrupt { .. })));
    assert!(matches!(
      store.range_read(&key, RangeSpec { off: 0, len: 4 }).await,
      Err(ObjErr::Corrupt { .. })
    ));

    // Invalid codec tag inside FrameHeader with valid record CRC must be rejected.
    let mut bad_codec = orig_seg;
    bad_codec[f_start + 8] = 99;
    recompute_frame_record_crc32c(&mut bad_codec[f_start..frame_end]);
    fs::write(&seg_path, &bad_codec).unwrap();
    assert!(matches!(
      store.head_verified(&key).await,
      Err(ObjErr::Corrupt { .. })
    ));

    // Single-authority fence converges onto catalog.wal + catalog.idx (no fence/ or tmp/ dir).
    assert!(!dir.0.join("fence").exists());
    assert!(!dir.0.join("tmp").exists());
    assert_eq!(
      store.fence_epoch("scope-a", Epoch(4)).await.unwrap(),
      Epoch(4)
    );
    let _ckpt = store.checkpoint_catalog().await.unwrap();
    let wal_len = fs::metadata(dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE))
      .unwrap()
      .len();
    assert_eq!(wal_len, 0);
    drop(store);

    let reopened = DiskObjStore::open(cfg).await.unwrap();
    assert!(matches!(
      reopened.fence_epoch("scope-a", Epoch(4)).await,
      Err(ObjErr::StaleEpoch {
        expected: Epoch(5),
        actual: Epoch(4),
      })
    ));
    assert!(matches!(
      reopened
        .put(&key, b"stale", PutCond::fence("scope-a", Epoch(3)))
        .await,
      Err(ObjErr::StaleEpoch {
        expected: Epoch(4),
        actual: Epoch(3),
      })
    ));
    reopened
      .put(&key, b"fresh", PutCond::fence("scope-a", Epoch(4)))
      .await
      .unwrap();
    assert_eq!(
      reopened.fence_epoch("scope-a", Epoch(5)).await.unwrap(),
      Epoch(5)
    );
  }));
}

#[test]
fn disk_rejects_legacy_wal_v1_and_idx_v1() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    // Legacy v1 WAL frame.
    let wal_dir = CleanDir(temp_root("wal-v1"));
    drop(
      DiskObjStore::open(DiskCfg::new(wal_dir.0.clone()))
        .await
        .unwrap(),
    );
    let mut wal = Vec::new();
    wal.extend_from_slice(b"CWAL");
    wal.push(1); // legacy WAL_VERSION = 1
    wal.push(0);
    wal.extend_from_slice(&0_u32.to_le_bytes());
    wal.extend_from_slice(&0_u32.to_le_bytes());
    fs::write(wal_dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE), &wal).unwrap();
    assert!(matches!(
      DiskObjStore::open(DiskCfg::new(wal_dir.0.clone())).await,
      Err(ObjErr::Corrupt { .. })
    ));

    // Legacy v1 catalog index footer.
    let idx_dir = CleanDir(temp_root("idx-v1"));
    drop(
      DiskObjStore::open(DiskCfg::new(idx_dir.0.clone()))
        .await
        .unwrap(),
    );
    let mut footer = [0_u8; 80];
    footer[0..4].copy_from_slice(b"CATX");
    footer[4..6].copy_from_slice(&1_u16.to_le_bytes()); // legacy IDX_VERSION = 1
    let csum = Checksum::crc32c(&footer[..76]).value;
    footer[76..80].copy_from_slice(&csum.to_le_bytes());
    fs::write(idx_dir.0.join(CATALOG_DIR).join(CATALOG_IDX_FILE), footer).unwrap();
    assert!(matches!(
      DiskObjStore::open(DiskCfg::new(idx_dir.0.clone())).await,
      Err(ObjErr::Backend(msg)) if msg.contains("missing manifest")
    ));
  }));
}

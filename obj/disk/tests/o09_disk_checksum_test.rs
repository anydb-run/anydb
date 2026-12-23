//! O09 disk tests: CRC32/CRC32C vectors, tag-swap rejection, and legacy frame rejection.

use std::{
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_WAL_FILE, DiskCfg, DiskObjStore, OBJ_FOOTER_LEN,
  OBJ_VERSION, SyncPolicy,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, ChecksumHasher, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec,
};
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

fn recompute_footer_crc32c(footer: &mut [u8]) {
  let mut h = ChecksumHasher::new(ChecksumAlg::Crc32c);
  h.update(&footer[0..44]);
  h.update(&footer[48..52]);
  footer[44..48].copy_from_slice(&h.finalize().value.to_le_bytes());
}

#[test]
fn disk_persists_both_crc32_and_crc32c_and_rejects_swapped_publish() {
  let dir = CleanDir(temp_root("both"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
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
    assert_eq!(fs::read_dir(dir.0.join("data")).unwrap().count(), 0);

    // Valid CRC32C and CRC32 entries coexist cleanly across reopen.
    let k_32c = ObjKey::parse("vec/crc32c").unwrap();
    let m_32c = store
      .put_verified(&k_32c, STD_VEC, PutCond::if_absent(), Checksum::crc32c(STD_VEC))
      .await
      .unwrap();
    assert_eq!(m_32c.checksum, Checksum::new(ChecksumAlg::Crc32c, EXPECTED_CRC32C));

    let k_32 = ObjKey::parse("vec/crc32").unwrap();
    let m_32 = store
      .put_verified(&k_32, STD_VEC, PutCond::if_absent(), Checksum::crc32(STD_VEC))
      .await
      .unwrap();
    assert_eq!(m_32.checksum, Checksum::new(ChecksumAlg::Crc32, EXPECTED_CRC32));
    drop(store);

    let reopened = DiskObjStore::open(cfg).await.unwrap();
    assert_eq!(reopened.head(&k_32c).await.unwrap().checksum, m_32c.checksum);
    assert_eq!(reopened.get(&k_32c).await.unwrap(), STD_VEC);
    assert_eq!(reopened.head(&k_32).await.unwrap().checksum, m_32.checksum);
    assert_eq!(reopened.get(&k_32).await.unwrap(), STD_VEC);
    assert_eq!(
      reopened
        .range_read(&k_32, RangeSpec { off: 2, len: 5 })
        .await
        .unwrap(),
      b"34567"
    );
  });
}

#[test]
fn disk_rejects_swapped_footer_alg_and_legacy_v2_obj_and_fence() {
  let dir = CleanDir(temp_root("swap-legacy"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let cfg = DiskCfg::new(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await.unwrap();
    let key = ObjKey::parse("vec/only").unwrap();
    store
      .put_verified(&key, STD_VEC, PutCond::if_absent(), Checksum::crc32c(STD_VEC))
      .await
      .unwrap();
    assert_eq!(store.fence_epoch("scope-a", Epoch(3)).await.unwrap(), Epoch(3));

    let obj_path = fs::read_dir(dir.0.join("data"))
      .unwrap()
      .next()
      .unwrap()
      .unwrap()
      .path();
    let orig_obj = fs::read(&obj_path).unwrap();

    // Swap footer alg tag from Crc32c (2) to Crc32 (1) and recompute valid footer CRC32C.
    let mut swapped = orig_obj.clone();
    let f_start = swapped.len() - OBJ_FOOTER_LEN;
    swapped[f_start + 50] = ChecksumAlg::Crc32.tag();
    recompute_footer_crc32c(&mut swapped[f_start..]);
    fs::write(&obj_path, &swapped).unwrap();
    assert!(matches!(
      store.head(&key).await,
      Err(ObjErr::ChecksumAlgMismatch {
        expected: ChecksumAlg::Crc32c,
        actual: ChecksumAlg::Crc32,
      })
    ));
    assert!(matches!(
      store.get(&key).await,
      Err(ObjErr::ChecksumAlgMismatch { .. })
    ));
    assert!(matches!(
      store.range_read(&key, RangeSpec { off: 0, len: 4 }).await,
      Err(ObjErr::ChecksumAlgMismatch { .. })
    ));

    // Legacy v2 object footer must be rejected.
    let mut legacy_obj = orig_obj;
    let legacy_ver = OBJ_VERSION - 1;
    legacy_obj[f_start + 48..f_start + 50].copy_from_slice(&legacy_ver.to_le_bytes());
    legacy_obj[f_start + 50] = 0;
    recompute_footer_crc32c(&mut legacy_obj[f_start..]);
    fs::write(&obj_path, &legacy_obj).unwrap();
    assert!(matches!(store.head(&key).await, Err(ObjErr::Corrupt { .. })));

    // Legacy v2 fence file must be rejected.
    let fence_path = fs::read_dir(dir.0.join("fence"))
      .unwrap()
      .next()
      .unwrap()
      .unwrap()
      .path();
    let mut legacy_fence = fs::read(&fence_path).unwrap();
    legacy_fence[4..8].copy_from_slice(&u32::from(legacy_ver).to_le_bytes());
    let f_crc = Checksum::crc32c(&legacy_fence[..16]).value;
    legacy_fence[16..20].copy_from_slice(&f_crc.to_le_bytes());
    fs::write(&fence_path, &legacy_fence).unwrap();
    assert!(matches!(
      store.fence_epoch("scope-a", Epoch(4)).await,
      Err(ObjErr::Corrupt { .. })
    ));
  });
}

#[test]
fn disk_rejects_legacy_wal_v1_and_idx_v1() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    // Legacy v1 WAL frame.
    let wal_dir = CleanDir(temp_root("wal-v1"));
    fs::create_dir_all(wal_dir.0.join(CATALOG_DIR)).unwrap();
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
    fs::create_dir_all(idx_dir.0.join(CATALOG_DIR)).unwrap();
    let mut footer = [0_u8; 56];
    footer[0..4].copy_from_slice(b"CATX");
    footer[4..6].copy_from_slice(&1_u16.to_le_bytes()); // legacy IDX_VERSION = 1
    let csum = Checksum::crc32c(&footer[..52]).value;
    footer[52..56].copy_from_slice(&csum.to_le_bytes());
    fs::write(idx_dir.0.join(CATALOG_DIR).join(CATALOG_IDX_FILE), footer).unwrap();
    assert!(matches!(
      DiskObjStore::open(DiskCfg::new(idx_dir.0.clone())).await,
      Err(ObjErr::Corrupt { .. })
    ));
  });
}

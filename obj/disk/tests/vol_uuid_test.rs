use std::{
  collections::BTreeSet,
  env::temp_dir,
  fs::{File, create_dir_all, remove_dir_all, remove_file},
  path::{Path, PathBuf},
  process::id,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};

struct TempDir(PathBuf);

impl TempDir {
  fn new(name: &str) -> Self {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let dir = temp_dir().join(format!("anydb_vol_uuid_{name}_{}_{nanos}", id()));
    let _ = remove_dir_all(&dir);
    create_dir_all(&dir).unwrap();
    Self(dir)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.0);
  }
}

fn assert_valid_v4_uuid(uuid: [u8; 16]) {
  assert_ne!(uuid, [0u8; 16], "vol_uuid must never be all-zero");
  assert_eq!(
    uuid[6] & 0xf0,
    0x40,
    "vol_uuid must carry UUIDv4 version nibble"
  );
  assert_eq!(
    uuid[8] & 0xc0,
    0x80,
    "vol_uuid must carry RFC 4122 variant bits"
  );
}

fn create_zero_raw_image(path: &Path, len: u64) {
  let f = File::create(path).unwrap();
  f.set_len(len).unwrap();
}

#[hio::test]
async fn fresh_open_volumes_have_distinct_v4_uuids_even_when_recreated() {
  let tmp = TempDir::new("fresh_open");
  let mut seen = BTreeSet::new();

  for idx in 0..8 {
    let root = tmp.0.join(format!("node-{idx}/obj-core-0"));
    let store = DiskObjStore::open(DiskCfg::new(&root)).await.unwrap();
    let uuid = store.vol_uuid();
    assert_valid_v4_uuid(uuid);
    assert!(
      seen.insert(uuid),
      "fresh DiskObjStore::open generated duplicate vol_uuid at index {idx}"
    );
  }

  let target_root = tmp.0.join("node-0/obj-core-0");
  let reopened = DiskObjStore::open(DiskCfg::new(&target_root))
    .await
    .unwrap();
  let original_uuid = reopened.vol_uuid();
  assert!(seen.contains(&original_uuid));
  drop(reopened);

  // Removing and recreating at the exact same cfg.root path must format a new distinct UUID.
  remove_dir_all(&target_root).unwrap();
  let recreated = DiskObjStore::open(DiskCfg::new(&target_root))
    .await
    .unwrap();
  let recreated_uuid = recreated.vol_uuid();
  assert_valid_v4_uuid(recreated_uuid);
  assert_ne!(recreated_uuid, original_uuid);
  assert!(!seen.contains(&recreated_uuid));
}

#[hio::test]
async fn open_raw_formats_distinct_v4_uuids_when_opened_separately_or_recreated() {
  let tmp = TempDir::new("open_raw");
  let mut seen = BTreeSet::new();

  for idx in 0..4 {
    let root = tmp.0.join(format!("raw-node-{idx}"));
    let img = tmp.0.join(format!("raw-dev-{idx}.img"));
    create_zero_raw_image(&img, 20 * 1024 * 1024);

    let store = DiskObjStore::open_raw(DiskCfg::new(&root), &img)
      .await
      .unwrap();
    let uuid = store.vol_uuid();
    assert_valid_v4_uuid(uuid);
    assert!(
      seen.insert(uuid),
      "fresh DiskObjStore::open_raw generated duplicate vol_uuid at index {idx}"
    );

    let key = ObjKey::parse("uuid/check").unwrap();
    store
      .put(&key, b"raw-ok", PutCond::if_absent())
      .await
      .unwrap();
  }

  let root0 = tmp.0.join("raw-node-0");
  let img0 = tmp.0.join("raw-dev-0.img");
  let reopened = DiskObjStore::open_raw(DiskCfg::new(&root0), &img0)
    .await
    .unwrap();
  let first_uuid = reopened.vol_uuid();
  assert!(seen.contains(&first_uuid));
  drop(reopened);

  // Recreate both catalog root and raw image at the exact same paths.
  remove_dir_all(&root0).unwrap();
  remove_file(&img0).unwrap();
  create_zero_raw_image(&img0, 20 * 1024 * 1024);

  let recreated = DiskObjStore::open_raw(DiskCfg::new(&root0), &img0)
    .await
    .unwrap();
  let recreated_uuid = recreated.vol_uuid();
  assert_valid_v4_uuid(recreated_uuid);
  assert_ne!(recreated_uuid, first_uuid);
  assert!(!seen.contains(&recreated_uuid));
}

#[hio::test]
async fn open_with_vol_formats_distinct_v4_uuids_for_identical_cfg_root() {
  let tmp = TempDir::new("identical_root");
  let shared_root = tmp.0.join("var/lib/anydb/srv/obj-core-0");
  let mut seen = BTreeSet::new();

  for idx in 0..8 {
    let _ = remove_dir_all(&shared_root);
    let mem = MemVolStore::new(512 * 1024, 4096).unwrap();
    let store = DiskObjStore::open_with_vol_and_seg(DiskCfg::new(&shared_root), mem, 128 * 1024)
      .await
      .unwrap();
    let uuid = store.vol_uuid();
    assert_valid_v4_uuid(uuid);
    assert!(
      seen.insert(uuid),
      "identical cfg.root formatted duplicate vol_uuid on iteration {idx}"
    );
  }
}

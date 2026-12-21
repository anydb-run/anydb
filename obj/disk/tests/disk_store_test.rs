use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_api::{Epoch, ObjErr, ObjKey, ObjStore, PutMode, RangeSpec};
use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy};
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  env::temp_dir().join(format!("anydb-obj-disk-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn disk_store_crud_range_and_reopen() {
  let dir = CleanDir(temp_root("crud"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 64,
      sync_policy: SyncPolicy::SyncAll,
    };
    let store = DiskObjStore::open(cfg.clone()).await.unwrap();
    let key = ObjKey::parse("sst/shard-1/0001.sst").unwrap();
    let data: Vec<u8> = (0..250).map(|i| (i * 19 + 7) as u8).collect();

    let meta = store.put(&key, &data, PutMode::IfAbsent).await.unwrap();
    assert_eq!(meta.size_byte, data.len() as u64);
    assert!(matches!(
      store.put(&key, b"dup", PutMode::IfAbsent).await,
      Err(ObjErr::AlreadyExists)
    ));

    // Reopen and verify persistence, range read and listing.
    let reopened = DiskObjStore::open(cfg).await.unwrap();
    assert_eq!(reopened.get(&key).await.unwrap(), data);
    let sub = reopened
      .range_read(&key, RangeSpec { off: 50, len: 100 })
      .await
      .unwrap();
    assert_eq!(sub, data[50..150]);

    let key2 = ObjKey::parse("sst/shard-1/0002.sst").unwrap();
    reopened
      .put(&key2, b"second", PutMode::Overwrite)
      .await
      .unwrap();
    let li = reopened.list_prefix("sst/shard-1/", 10).await.unwrap();
    assert_eq!(li.len(), 2);
    assert_eq!(li[0].key, key);
    assert_eq!(li[1].key, key2);

    // Atomic writes must leave no temp files behind.
    let tmp_cnt = fs::read_dir(dir.0.join("tmp")).unwrap().count();
    assert_eq!(tmp_cnt, 0);

    assert!(reopened.delete(&key).await.unwrap());
    assert!(!reopened.delete(&key).await.unwrap());
  });
}

#[test]
fn disk_store_detects_bitrot_and_truncation() {
  let dir = CleanDir(temp_root("corrupt"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 64,
      sync_policy: SyncPolicy::Buffered,
    };
    let store = DiskObjStore::open(cfg).await.unwrap();
    let key = ObjKey::parse("sst/corrupt.sst").unwrap();
    let data = vec![0x5a_u8; 160];
    store.put(&key, &data, PutMode::Overwrite).await.unwrap();

    // Flip one byte inside the payload tail on disk.
    let obj_file = fs::read_dir(dir.0.join("data"))
      .unwrap()
      .next()
      .unwrap()
      .unwrap()
      .path();
    let mut raw = fs::read(&obj_file).unwrap();
    let last = raw.len() - 1;
    raw[last] ^= 0x01;
    fs::write(&obj_file, &raw).unwrap();

    assert!(matches!(store.get(&key).await, Err(ObjErr::Corrupt { .. })));
    assert!(matches!(
      store
        .range_read(&key, RangeSpec { off: 128, len: 32 })
        .await,
      Err(ObjErr::Corrupt { .. })
    ));

    // Truncate the file and verify corruption is still caught.
    raw.truncate(raw.len() - 10);
    fs::write(&obj_file, &raw).unwrap();
    assert!(matches!(store.head(&key).await, Err(ObjErr::Corrupt { .. })));
  });
}

#[test]
fn disk_store_epoch_fence_survives_reopen() {
  let dir = CleanDir(temp_root("fence"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let cfg = DiskCfg::new(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await.unwrap();
    assert_eq!(
      store.fence_epoch("shard-9", Epoch(5)).await.unwrap(),
      Epoch(5)
    );

    // Reopen fresh instance without in-memory cache.
    let reopened = DiskObjStore::open(cfg).await.unwrap();
    assert!(matches!(
      reopened.fence_epoch("shard-9", Epoch(5)).await,
      Err(ObjErr::StaleEpoch { .. })
    ));

    let wal = ObjKey::parse("wal/shard-9/0001").unwrap();
    assert!(matches!(
      reopened
        .put(
          &wal,
          b"old-owner",
          PutMode::Fence {
            scope: "shard-9".into(),
            epoch: Epoch(4),
          },
        )
        .await,
      Err(ObjErr::StaleEpoch { .. })
    ));
    let meta = reopened
      .put(
        &wal,
        b"new-owner",
        PutMode::Fence {
          scope: "shard-9".into(),
          epoch: Epoch(5),
        },
      )
      .await
      .unwrap();
    assert_eq!(meta.epoch, Epoch(5));
  });
}

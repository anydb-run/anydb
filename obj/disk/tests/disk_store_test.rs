use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_spi_obj::{ChecksumAlg, Epoch, ObjErr, ObjKey, ObjStore, PutMode, RangeSpec};
use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy};
use hio::{Runtime, spawn_local};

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
fn disk_store_crud_range_and_offset_zero_layout() {
  let dir = CleanDir(temp_root("crud"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 64,
      sync_policy: SyncPolicy::SyncAll,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open(cfg.clone()).await.unwrap();

    // Verify exact unpadded lengths and payload starting at byte offset 0 across 4 KiB boundaries.
    for len in [1_usize, 4095, 4096, 4097, 8191, 8192, 8193] {
      let key = ObjKey::parse(&format!("boundary/{len}")).unwrap();
      let payload: Vec<u8> = (0..len).map(|i| ((i * 31 + 7) & 0xff) as u8).collect();
      let meta = store.put(&key, &payload, PutMode::IfAbsent).await.unwrap();
      assert_eq!(meta.size_byte, len as u64);
      assert_eq!(store.get(&key).await.unwrap(), payload);

      // Locate backing file and check payload bytes sit directly at offset 0.
      let mut found = false;
      for entry in fs::read_dir(dir.0.join("data")).unwrap() {
        let raw = fs::read(entry.unwrap().path()).unwrap();
        if raw.len() >= len && raw[..len] == payload[..] {
          found = true;
          break;
        }
      }
      assert!(found, "payload for len={len} must start at offset 0");
    }

    let key = ObjKey::parse("sst/shard-1/0001.sst").unwrap();
    let data: Vec<u8> = (0..250).map(|i| (i * 19 + 7) as u8).collect();
    let meta = store.put(&key, &data, PutMode::IfAbsent).await.unwrap();
    assert_eq!(meta.size_byte, data.len() as u64);
    assert!(matches!(
      store.put(&key, b"dup", PutMode::IfAbsent).await,
      Err(ObjErr::AlreadyExists)
    ));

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
    let li = reopened.list_page(&anydb_spi_obj::ListPageReq::prefix("sst/shard-1/", 10)).await.unwrap().item_li;
    assert_eq!(li.len(), 2);
    assert_eq!(li[0].key, key);
    assert_eq!(li[1].key, key2);

    assert_eq!(fs::read_dir(dir.0.join("tmp")).unwrap().count(), 0);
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
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open(cfg).await.unwrap();
    let key = ObjKey::parse("sst/corrupt.sst").unwrap();
    let data = vec![0x5a_u8; 160];
    store.put(&key, &data, PutMode::Overwrite).await.unwrap();

    let obj_file = fs::read_dir(dir.0.join("data"))
      .unwrap()
      .next()
      .unwrap()
      .unwrap()
      .path();
    let mut raw = fs::read(&obj_file).unwrap();
    assert_eq!(&raw[..data.len()], data.as_slice());

    // Flip byte at offset 0.
    raw[0] ^= 0x01;
    fs::write(&obj_file, &raw).unwrap();
    assert!(matches!(store.get(&key).await, Err(ObjErr::Corrupt { .. })));
    assert!(matches!(
      store.range_read(&key, RangeSpec { off: 0, len: 32 }).await,
      Err(ObjErr::Corrupt { .. })
    ));

    // Restore offset 0, flip payload tail byte.
    raw[0] ^= 0x01;
    raw[data.len() - 1] ^= 0x01;
    fs::write(&obj_file, &raw).unwrap();
    assert!(matches!(store.get(&key).await, Err(ObjErr::Corrupt { .. })));
    assert!(matches!(
      store
        .range_read(&key, RangeSpec { off: 128, len: 32 })
        .await,
      Err(ObjErr::Corrupt { .. })
    ));

    // Restore payload, flip footer byte.
    raw[data.len() - 1] ^= 0x01;
    let footer_byte = raw.len() - 20;
    raw[footer_byte] ^= 0x01;
    fs::write(&obj_file, &raw).unwrap();
    assert!(matches!(store.head(&key).await, Err(ObjErr::Corrupt { .. })));

    // Truncate file.
    raw.truncate(raw.len() - 10);
    fs::write(&obj_file, &raw).unwrap();
    assert!(matches!(store.head(&key).await, Err(ObjErr::Corrupt { .. })));
  });
}

#[test]
fn disk_store_two_instance_race_fence_and_monotonic_version() {
  let dir = CleanDir(temp_root("race"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 64,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let s1 = Rc::new(DiskObjStore::open(cfg.clone()).await.unwrap());
    let s2 = Rc::new(DiskObjStore::open(cfg.clone()).await.unwrap());

    // 1000 concurrent IfAbsent writes on the same key across 2 instances -> exactly 1 succeeds.
    let mut ok_cnt = 0_usize;
    let mut dup_cnt = 0_usize;
    for round in 0..500_usize {
      let key = ObjKey::parse(&format!("race/{round}")).unwrap();
      let a = Rc::clone(&s1);
      let b = Rc::clone(&s2);
      let ka = key.clone();
      let kb = key;
      let t1 = spawn_local(async move { a.put(&ka, b"from-1", PutMode::IfAbsent).await });
      let t2 = spawn_local(async move { b.put(&kb, b"from-2", PutMode::IfAbsent).await });
      let (r1, r2) = (t1.await.unwrap(), t2.await.unwrap());
      let mut round_ok = 0_usize;
      for r in [r1, r2] {
        match r {
          Ok(_) => {
            ok_cnt += 1;
            round_ok += 1;
          }
          Err(ObjErr::AlreadyExists) => dup_cnt += 1,
          Err(other) => panic!("unexpected race error: {other:?}"),
        }
      }
      assert_eq!(round_ok, 1, "round {round} must yield exact 1 winner");
    }
    assert_eq!(ok_cnt, 500);
    assert_eq!(dup_cnt, 500);
    assert_eq!(fs::read_dir(dir.0.join("tmp")).unwrap().count(), 0);

    // Fence switchover across instances: stale writes succeed 0 times.
    assert_eq!(s2.fence_epoch("shard-9", Epoch(5)).await.unwrap(), Epoch(5));
    let wal = ObjKey::parse("wal/shard-9/0001").unwrap();
    let mut stale_ok = 0_usize;
    for _ in 0..10 {
      if s1
        .put(
          &wal,
          b"stale",
          PutMode::Fence {
            scope: "shard-9".into(),
            epoch: Epoch(4),
          },
        )
        .await
        .is_ok()
      {
        stale_ok += 1;
      }
    }
    assert_eq!(stale_ok, 0);

    let m1 = s2
      .put(
        &wal,
        b"owner-v1",
        PutMode::Fence {
          scope: "shard-9".into(),
          epoch: Epoch(5),
        },
      )
      .await
      .unwrap();
    let m2 = s2
      .put(
        &wal,
        b"owner-v2",
        PutMode::Fence {
          scope: "shard-9".into(),
          epoch: Epoch(5),
        },
      )
      .await
      .unwrap();
    assert!(m1.version < m2.version, "same-epoch writes need distinct monotonic versions");

    let reopened = DiskObjStore::open(cfg).await.unwrap();
    let m3 = reopened
      .put(
        &wal,
        b"owner-v3",
        PutMode::Fence {
          scope: "shard-9".into(),
          epoch: Epoch(5),
        },
      )
      .await
      .unwrap();
    assert!(m2.version < m3.version, "version must not regress after reopen");
  });
}

#[cfg(unix)]
#[test]
fn disk_store_permission_error_preserves_existing_object() {
  use std::os::unix::fs::PermissionsExt;

  struct RestoreMode(PathBuf, u32);
  impl Drop for RestoreMode {
    fn drop(&mut self) {
      let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(self.1));
    }
  }

  let dir = CleanDir(temp_root("perm"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let store = DiskObjStore::open(DiskCfg::new(dir.0.clone()))
      .await
      .unwrap();
    let key = ObjKey::parse("keep/original").unwrap();
    store
      .put(&key, b"original-data", PutMode::IfAbsent)
      .await
      .unwrap();

    // Make data dir read-only; publish must fail and preserve original value.
    let data_dir = dir.0.join("data");
    let orig_mode = fs::metadata(&data_dir).unwrap().permissions().mode();
    let _restore = RestoreMode(data_dir.clone(), orig_mode);
    fs::set_permissions(&data_dir, fs::Permissions::from_mode(0o555)).unwrap();

    let res_overwrite = store.put(&key, b"new-data", PutMode::Overwrite).await;
    let new_key = ObjKey::parse("keep/missing").unwrap();
    let res_new = store.put(&new_key, b"new-data", PutMode::IfAbsent).await;
    // Skip strict assertion only when running as uid 0 (root bypasses 0555).
    // SAFETY: `libc_euid` wraps POSIX `geteuid()` which takes no pointers and cannot fail.
    if unsafe { libc_euid() } != 0 {
      assert!(
        matches!(res_overwrite, Err(ObjErr::Io(_))),
        "overwrite got {res_overwrite:?}"
      );
      assert!(
        matches!(res_new, Err(ObjErr::Io(_))),
        "if_absent on missing key got {res_new:?}"
      );
      assert_eq!(store.get(&key).await.unwrap(), b"original-data");
      assert!(matches!(store.head(&new_key).await, Err(ObjErr::NotFound)));
      assert_eq!(fs::read_dir(dir.0.join("tmp")).unwrap().count(), 0);
    }
  });
}

#[cfg(unix)]
unsafe fn libc_euid() -> u32 {
  unsafe extern "C" {
    fn geteuid() -> u32;
  }
  // SAFETY: POSIX `geteuid()` has no preconditions and always returns the effective UID.
  unsafe { geteuid() }
}

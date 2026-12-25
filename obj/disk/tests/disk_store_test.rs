use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  DiskCfg, DiskObjStore, SyncPolicy, probe_raw_or_dir, seg_proto::SUPERBLOCK_GUARD_SIZE,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec, StreamClass, VolKind,
};
use anydb_spi_type::Epoch;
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
      let meta = store
        .put(
          &key,
          &payload,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
        .unwrap();
      assert_eq!(meta.size_byte, len as u64);
      assert_eq!(store.get(&key).await.unwrap().data, payload);

      // Locate segment file and verify exact payload bytes live inside the active segment frame.
      assert!(
        !dir.0.join("data").exists(),
        "legacy .aobj data dir must not exist"
      );
      let entry = store.catalog_entry(&key).await.unwrap().unwrap();
      let seg_raw = fs::read(dir.0.join("segments").join("seg_000000.dat")).unwrap();
      let frame_abs = SUPERBLOCK_GUARD_SIZE + entry.offset as usize;
      let payload_start = frame_abs + 32 + key.as_str().len();
      assert_eq!(
        &seg_raw[payload_start..payload_start + len],
        payload.as_slice()
      );
    }

    let key = ObjKey::parse("sst/shard-1/0001.sst").unwrap();
    let data: Vec<u8> = (0..250).map(|i| (i * 19 + 7) as u8).collect();
    let meta = store.put(&key, &data, PutCond::if_absent()).await.unwrap();
    assert_eq!(meta.size_byte, data.len() as u64);
    assert!(matches!(
      store.put(&key, b"dup", PutCond::if_absent()).await,
      Err(ObjErr::AlreadyExists)
    ));

    let reopened = DiskObjStore::open(cfg).await.unwrap();
    assert_eq!(reopened.get(&key).await.unwrap().data, data);
    let sub = reopened
      .range_read(&key, RangeSpec { off: 50, len: 100 })
      .await
      .unwrap();
    assert_eq!(sub, data[50..150]);

    let key2 = ObjKey::parse("sst/shard-1/0002.sst").unwrap();
    reopened
      .put(&key2, b"second", PutCond::overwrite())
      .await
      .unwrap();
    let li = reopened
      .list_page(&anydb_spi_obj::ListPageReq::prefix("sst/shard-1/", 10))
      .await
      .unwrap()
      .item_li;
    assert_eq!(li.len(), 2);
    assert_eq!(li[0].key, key);
    assert_eq!(li[1].key, key2);

    assert!(!dir.0.join("tmp").exists());
    assert!(!dir.0.join("fence").exists());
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
    store
      .put(&key, &data, PutCond::overwrite().with_codec(CodecKind::Raw))
      .await
      .unwrap();

    let entry = store.catalog_entry(&key).await.unwrap().unwrap();
    let seg_path = dir.0.join("segments").join("seg_000000.dat");
    let orig = fs::read(&seg_path).unwrap();
    let frame_abs = SUPERBLOCK_GUARD_SIZE + entry.offset as usize;
    let payload_start = frame_abs + 32 + key.as_str().len();
    assert_eq!(
      &orig[payload_start..payload_start + data.len()],
      data.as_slice()
    );

    // Flip byte at payload offset 0.
    let mut raw = orig.clone();
    raw[payload_start] ^= 0x01;
    fs::write(&seg_path, &raw).unwrap();
    assert!(matches!(store.get(&key).await, Err(ObjErr::Corrupt { .. })));
    assert!(matches!(
      store.range_read(&key, RangeSpec { off: 0, len: 32 }).await,
      Err(ObjErr::Corrupt { .. })
    ));

    // Restore offset 0, flip payload tail byte.
    raw[payload_start] ^= 0x01;
    raw[payload_start + data.len() - 1] ^= 0x01;
    fs::write(&seg_path, &raw).unwrap();
    assert!(matches!(store.get(&key).await, Err(ObjErr::Corrupt { .. })));
    assert!(matches!(
      store
        .range_read(&key, RangeSpec { off: 128, len: 32 })
        .await,
      Err(ObjErr::Corrupt { .. })
    ));

    // Restore payload, flip FrameHeader byte.
    raw[payload_start + data.len() - 1] ^= 0x01;
    raw[frame_abs + 16] ^= 0x01;
    fs::write(&seg_path, &raw).unwrap();
    assert!(matches!(
      store.head(&key).await,
      Err(ObjErr::Corrupt { .. })
    ));

    // Truncate segment file before frame end.
    raw.truncate(frame_abs + 20);
    fs::write(&seg_path, &raw).unwrap();
    assert!(matches!(
      store.head(&key).await,
      Err(ObjErr::Corrupt { .. } | ObjErr::Backend(_))
    ));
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
      let t1 = spawn_local(async move { a.put(&ka, b"from-1", PutCond::if_absent()).await });
      let t2 = spawn_local(async move { b.put(&kb, b"from-2", PutCond::if_absent()).await });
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
    assert!(!dir.0.join("tmp").exists());
    assert!(!dir.0.join("fence").exists());

    // Fence switchover across instances: stale writes succeed 0 times.
    assert_eq!(s2.fence_epoch("shard-9", Epoch(5)).await.unwrap(), Epoch(5));
    let wal = ObjKey::parse("wal/shard-9/0001").unwrap();
    let mut stale_ok = 0_usize;
    for _ in 0..10 {
      if s1
        .put(&wal, b"stale", PutCond::fence("shard-9", Epoch(4)))
        .await
        .is_ok()
      {
        stale_ok += 1;
      }
    }
    assert_eq!(stale_ok, 0);

    let m1 = s2
      .put(&wal, b"owner-v1", PutCond::fence("shard-9", Epoch(5)))
      .await
      .unwrap();
    let m2 = s2
      .put(&wal, b"owner-v2", PutCond::fence("shard-9", Epoch(5)))
      .await
      .unwrap();
    assert!(
      m1.version < m2.version,
      "same-epoch writes need distinct monotonic versions"
    );

    let reopened = DiskObjStore::open(cfg).await.unwrap();
    let m3 = reopened
      .put(&wal, b"owner-v3", PutCond::fence("shard-9", Epoch(5)))
      .await
      .unwrap();
    assert!(
      m2.version < m3.version,
      "version must not regress after reopen"
    );

    // Concurrent IfVersion CAS race across 2 instances: exactly 1 wins.
    let cas_key = ObjKey::parse("cas/shared").unwrap();
    let init_meta = s1
      .put(
        &cas_key,
        b"v0",
        PutCond::if_absent()
          .with_codec(CodecKind::Raw)
          .with_high_entropy_hint(true)
          .with_stream_class(StreamClass::ColdRepack),
      )
      .await
      .unwrap();
    assert_eq!(init_meta.codec, CodecKind::Raw);
    assert!(init_meta.high_entropy_hint);
    assert_eq!(init_meta.stream_class, StreamClass::ColdRepack);
    let head_meta = reopened.head(&cas_key).await.unwrap();
    assert_eq!(head_meta, init_meta);

    let a_cas = Rc::clone(&s1);
    let b_cas = Rc::clone(&s2);
    let ka_cas = cas_key.clone();
    let kb_cas = cas_key;
    let ver = init_meta.version;
    let c1 =
      spawn_local(async move { a_cas.put(&ka_cas, b"v1-a", PutCond::if_version(ver)).await });
    let c2 =
      spawn_local(async move { b_cas.put(&kb_cas, b"v1-b", PutCond::if_version(ver)).await });
    let (cr1, cr2) = (c1.await.unwrap(), c2.await.unwrap());
    let cas_wins = [cr1.is_ok(), cr2.is_ok()]
      .into_iter()
      .filter(|x| *x)
      .count();
    assert_eq!(cas_wins, 1);
    assert!(matches!(
      (cr1, cr2),
      (Ok(_), Err(ObjErr::VersionConflict { .. })) | (Err(ObjErr::VersionConflict { .. }), Ok(_))
    ));

    // Explicit raw path is strictly preserved; unconfigured probe falls back to DirSeg when absent.
    let missing_raw = dir.0.join("nonexistent-raw-dev");
    let (kind, chosen) = probe_raw_or_dir(Some(&missing_raw), &dir.0);
    assert_eq!(kind, VolKind::RawBlock);
    assert_eq!(chosen, missing_raw);
    if anydb_obj_disk::probe_raw_drive_li().is_empty() {
      let (unconf_kind, unconf_chosen) = probe_raw_or_dir(None, &dir.0);
      assert_eq!(unconf_kind, VolKind::DirSeg);
      assert_eq!(unconf_chosen, dir.0);
    }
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
      .put(&key, b"original-data", PutCond::if_absent())
      .await
      .unwrap();

    // Make segment file and segments dir read-only; publish must fail and preserve original value.
    let seg_dir = dir.0.join("segments");
    let seg_file = seg_dir.join("seg_000000.dat");
    let orig_seg_mode = fs::metadata(&seg_file).unwrap().permissions().mode();
    let orig_dir_mode = fs::metadata(&seg_dir).unwrap().permissions().mode();
    let _restore_dir = RestoreMode(seg_dir.clone(), orig_dir_mode);
    let _restore_file = RestoreMode(seg_file.clone(), orig_seg_mode);
    fs::set_permissions(&seg_file, fs::Permissions::from_mode(0o444)).unwrap();
    fs::set_permissions(&seg_dir, fs::Permissions::from_mode(0o555)).unwrap();

    // Reopen so the directory FD cache drops the pre-chmod writable descriptor and enforces 0o444.
    drop(store);
    let store = DiskObjStore::open(DiskCfg::new(dir.0.clone()))
      .await
      .unwrap();

    let res_overwrite = store.put(&key, b"new-data", PutCond::overwrite()).await;
    let new_key = ObjKey::parse("keep/missing").unwrap();
    let res_new = store.put(&new_key, b"new-data", PutCond::if_absent()).await;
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
      assert_eq!(store.get(&key).await.unwrap().data, b"original-data");
      assert!(matches!(store.head(&new_key).await, Err(ObjErr::NotFound)));
      assert!(!dir.0.join("tmp").exists());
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

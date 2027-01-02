//! ST1_02 catalog tail durability tests: witness-verified fail-closed recovery.

use std::{
  collections::BTreeMap,
  env::temp_dir,
  fs,
  future::{Future, poll_fn},
  path::{Path, PathBuf},
  pin::pin,
  process,
  rc::Rc,
  task::{Context, Poll},
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{CATALOG_DIR, CATALOG_WAL_FILE, DiskCfg, DiskObjStore, SyncPolicy};
use anydb_spi_obj::{ChecksumAlg, DeleteCond, ObjErr, ObjKey, ObjStore, PutCond};
use hio::{Runtime, spawn_local, time::timeout, yield_now};

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-st1-02-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn test_cfg(root: &Path) -> DiskCfg {
  DiskCfg {
    root: root.to_path_buf(),
    block_byte: 4096,
    sync_policy: SyncPolicy::SyncData,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

fn catalog_dir(root: &Path) -> PathBuf {
  root.join(CATALOG_DIR)
}

fn wal_path(root: &Path) -> PathBuf {
  catalog_dir(root).join(CATALOG_WAL_FILE)
}

async fn seed_checkpoint_delete(cfg: &DiskCfg) -> (ObjKey, ObjKey) {
  let store = DiskObjStore::open(cfg.clone()).await.unwrap();
  let keep = ObjKey::parse("st1_02/keep").unwrap();
  let deleted = ObjKey::parse("st1_02/deleted").unwrap();
  store
    .put(&keep, b"keep-payload", PutCond::if_absent())
    .await
    .unwrap();
  store
    .put(&deleted, b"delete-payload", PutCond::if_absent())
    .await
    .unwrap();
  store.checkpoint_catalog().await.unwrap();
  assert!(store.delete(&deleted, DeleteCond::any()).await.unwrap());
  drop(store);
  (keep, deleted)
}

async fn open_seeded_shared_pair(cfg: &DiskCfg) -> (DiskObjStore, DiskObjStore) {
  let s1 = DiskObjStore::open(cfg.clone()).await.unwrap();
  let s2 = DiskObjStore::open(cfg.clone()).await.unwrap();
  let seed = ObjKey::parse("st1_02/shared/seed").unwrap();
  s1.put(&seed, b"seed-payload", PutCond::if_absent())
    .await
    .unwrap();
  s1.checkpoint_catalog().await.unwrap();
  assert_eq!(s1.get(&seed).await.unwrap().data, b"seed-payload");
  assert_eq!(s2.get(&seed).await.unwrap().data, b"seed-payload");
  (s1, s2)
}

async fn cancel_put_between_wal_append_and_witness(
  store: &DiskObjStore,
  key: &ObjKey,
  data: &[u8],
  wal: &Path,
) {
  let pre_len = fs::metadata(wal).unwrap().len();
  let before_pub = store.witness_publish_count();
  let waker = poll_fn(|cx| Poll::Ready(cx.waker().clone())).await;
  let mut cx = Context::from_waker(&waker);
  let mut hit_window = false;
  {
    let mut fut = pin!(store.put(key, data, PutCond::if_absent()));
    for _ in 0..100_000_u32 {
      match fut.as_mut().poll(&mut cx) {
        Poll::Ready(res) => panic!("put completed before cancel window: {res:?}"),
        Poll::Pending => {
          let len = fs::metadata(wal).map_or(0, |m| m.len());
          if len > pre_len && store.witness_publish_count() == before_pub {
            hit_window = true;
            break;
          }
          yield_now().await;
        }
      }
    }
  }
  assert!(
    hit_window,
    "must observe post-WAL-append pre-witness cancellation window"
  );
  let after_len = fs::metadata(wal).unwrap().len();
  assert!(
    after_len > pre_len,
    "cancelled WAL append must leave un-witnessed bytes on disk"
  );
}

async fn assert_fail_closed_without_resurrection(cfg: &DiskCfg, deleted: &ObjKey) {
  let err = DiskObjStore::open(cfg.clone()).await.err();
  assert!(
    err.is_some(),
    "tampered catalog must fail closed instead of resurrecting {deleted:?}"
  );
}

fn snapshot_catalog(dir: &Path) -> BTreeMap<String, Vec<u8>> {
  fs::read_dir(dir)
    .unwrap()
    .map(|entry| {
      let entry = entry.unwrap();
      let name = entry.file_name().into_string().unwrap();
      let bytes = fs::read(entry.path()).unwrap();
      (name, bytes)
    })
    .collect()
}

fn restore_catalog(dir: &Path, snap: &BTreeMap<String, Vec<u8>>) {
  let _ = fs::remove_dir_all(dir);
  fs::create_dir_all(dir).unwrap();
  for (name, bytes) in snap {
    fs::write(dir.join(name), bytes).unwrap();
  }
}

#[test]
fn deleted_key_after_checkpoint_fails_closed_when_wal_removed() {
  let dir = CleanDir(temp_root("wal-removed"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (_keep, deleted) = seed_checkpoint_delete(&cfg).await;
    fs::remove_file(wal_path(&dir.0)).unwrap();
    let err = DiskObjStore::open(cfg.clone()).await.err();
    assert!(
      matches!(err, Some(ObjErr::Backend(ref msg)) if msg.contains("catalog WAL missing")),
      "missing WAL must fail closed, got {err:?}"
    );
    assert_fail_closed_without_resurrection(&cfg, &deleted).await;
  }));
}

#[test]
fn deleted_key_after_checkpoint_fails_closed_when_wal_zeroed() {
  let dir = CleanDir(temp_root("wal-zeroed"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (_keep, deleted) = seed_checkpoint_delete(&cfg).await;
    let wal = wal_path(&dir.0);
    fs::write(&wal, b"").unwrap();
    let err = DiskObjStore::open(cfg.clone()).await.err();
    assert!(
      matches!(err, Some(ObjErr::Corrupt { .. })),
      "zeroed WAL must fail closed with Corrupt, got {err:?}"
    );
    assert_eq!(fs::read(&wal).unwrap().len(), 0);
    assert_fail_closed_without_resurrection(&cfg, &deleted).await;
  }));
}

#[test]
fn deleted_key_after_checkpoint_fails_closed_on_wal_truncation() {
  let dir = CleanDir(temp_root("wal-truncated"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (_keep, deleted) = seed_checkpoint_delete(&cfg).await;
    let wal = wal_path(&dir.0);
    let intact = fs::read(&wal).unwrap();
    assert!(intact.len() > 16, "expected one framed tombstone record");
    // Half-frame (23 B when the record is 47 B) and one-byte-short (46 B) cuts.
    let cuts = [intact.len() / 2, intact.len() - 1];
    for cut in cuts {
      let truncated = &intact[..cut];
      fs::write(&wal, truncated).unwrap();
      let err = DiskObjStore::open(cfg.clone()).await.err();
      assert!(
        matches!(err, Some(ObjErr::Corrupt { .. })),
        "truncated WAL of {cut} bytes must fail closed, got {err:?}"
      );
      assert_eq!(
        fs::read(&wal).unwrap(),
        truncated,
        "truncated WAL must not be silently repaired or rewritten"
      );
      assert_fail_closed_without_resurrection(&cfg, &deleted).await;
    }
  }));
}

#[test]
fn deleted_key_after_checkpoint_fails_closed_on_wal_bitflip() {
  let dir = CleanDir(temp_root("wal-bitflip"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (_keep, deleted) = seed_checkpoint_delete(&cfg).await;
    let wal = wal_path(&dir.0);
    let intact = fs::read(&wal).unwrap();
    assert!(intact.len() > 20);
    let offsets = [0_usize, 4, intact.len() / 2, intact.len() - 1];
    for off in offsets {
      let mut flipped = intact.clone();
      flipped[off] ^= 0xff;
      fs::write(&wal, &flipped).unwrap();
      let err = DiskObjStore::open(cfg.clone()).await.err();
      assert!(
        matches!(err, Some(ObjErr::Corrupt { .. })),
        "WAL bitflip at byte {off} must fail with Corrupt, got {err:?}"
      );
      assert_eq!(
        fs::read(&wal).unwrap(),
        flipped,
        "bit-flipped WAL must be preserved for offline diagnosis"
      );
      assert_fail_closed_without_resurrection(&cfg, &deleted).await;
    }
  }));
}

#[test]
fn interrupted_checkpoint_phases_recover_without_resurrecting_deleted_key() {
  let dir = CleanDir(temp_root("checkpoint-phases"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (keep, deleted) = seed_checkpoint_delete(&cfg).await;
    let cat = catalog_dir(&dir.0);
    let wal = wal_path(&dir.0);
    let snap_a = snapshot_catalog(&cat);

    // Produce a completed second checkpoint (post-delete) snapshot.
    {
      let store = DiskObjStore::open(cfg.clone()).await.unwrap();
      store.checkpoint_catalog().await.unwrap();
      drop(store);
    }
    let snap_b = snapshot_catalog(&cat);

    // Phase 1: stale tmp artifacts from every interrupted atomic rename.
    restore_catalog(&cat, &snap_a);
    fs::write(cat.join("catalog.wal.tmp"), b"CWAL\x04").unwrap();
    fs::write(cat.join("catalog.man.tmp"), b"CMAN").unwrap();
    fs::write(cat.join("lsm_000099.idx.tmp"), b"partial").unwrap();
    fs::write(cat.join("catalog.wit.0.tmp"), b"CWIT").unwrap();
    {
      let store = DiskObjStore::open(cfg.clone()).await.unwrap();
      assert_eq!(store.get(&keep).await.unwrap().data, b"keep-payload");
      assert!(matches!(store.head(&deleted).await, Err(ObjErr::NotFound)));
    }
    for entry in fs::read_dir(&cat).unwrap() {
      let name = entry.unwrap().file_name().into_string().unwrap();
      assert!(
        !name.ends_with(".tmp"),
        "orphan tmp left after recovery: {name}"
      );
    }

    // Phase 2: post-manifest pre-witness (new manifest/segments, old WAL/witness).
    restore_catalog(&cat, &snap_a);
    for (name, bytes) in &snap_b {
      if name == "catalog.man"
        || (name.starts_with("lsm_") && name.ends_with(".idx"))
        || name.starts_with("seg_table.")
      {
        fs::write(cat.join(name), bytes).unwrap();
      }
    }
    {
      let store = DiskObjStore::open(cfg.clone()).await.unwrap();
      assert_eq!(store.get(&keep).await.unwrap().data, b"keep-payload");
      assert!(matches!(store.head(&deleted).await, Err(ObjErr::NotFound)));
    }

    // Phase 3: post-witness pre-WAL-rename (new witness/manifest, stale WAL bytes).
    restore_catalog(&cat, &snap_b);
    fs::write(&wal, snap_a.get(CATALOG_WAL_FILE).unwrap()).unwrap();
    {
      let store = DiskObjStore::open(cfg.clone()).await.unwrap();
      assert_eq!(store.get(&keep).await.unwrap().data, b"keep-payload");
      assert!(matches!(store.head(&deleted).await, Err(ObjErr::NotFound)));
    }
    assert_eq!(
      fs::read(&wal).unwrap().len(),
      0,
      "already-checkpointed stale WAL must be cut over to an empty file"
    );

    // Phase 4: partial witness tmp alone must be ignored and cleaned.
    restore_catalog(&cat, &snap_a);
    fs::write(cat.join("catalog.wit.1.tmp"), b"CWIT\x01").unwrap();
    {
      let store = DiskObjStore::open(cfg.clone()).await.unwrap();
      assert_eq!(store.get(&keep).await.unwrap().data, b"keep-payload");
      assert!(matches!(store.head(&deleted).await, Err(ObjErr::NotFound)));
    }
    assert!(!cat.join("catalog.wit.1.tmp").exists());
  }));
}

#[test]
fn witness_missing_or_bitflipped_after_commits_fails_closed() {
  let dir = CleanDir(temp_root("witness"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(cfg.clone()).await.unwrap();
    let key = ObjKey::parse("st1_02/witness/key").unwrap();
    store
      .put(&key, b"durable-value", PutCond::if_absent())
      .await
      .unwrap();
    drop(store);

    let cat = catalog_dir(&dir.0);
    let (wit0, wit1) = (cat.join("catalog.wit.0"), cat.join("catalog.wit.1"));
    let (wit0_bytes, wit1_bytes) = (fs::read(&wit0).unwrap(), fs::read(&wit1).unwrap());

    fs::remove_file(&wit0).unwrap();
    fs::remove_file(&wit1).unwrap();
    let e = DiskObjStore::open(cfg.clone()).await.err();
    assert!(matches!(e, Some(ObjErr::Backend(ref m)) if m.contains("catalog witness missing")));

    // A single missing slot with a high sequence number must also fail closed.
    fs::write(&wit0, &wit0_bytes).unwrap();
    fs::write(&wit1, &wit1_bytes).unwrap();
    fs::remove_file(&wit0).unwrap();
    let e = DiskObjStore::open(cfg.clone()).await.err();
    assert!(matches!(e, Some(ObjErr::Backend(ref m)) if m.contains("slot missing")));

    // Single-slot bit-flip recovers via intact partner (GV6_01); missing/corrupt partner fails closed.
    let (mut bad0, mut bad1) = (wit0_bytes, wit1_bytes);
    bad0[0] ^= 0x5a;
    bad1[0] ^= 0x5a;
    fs::write(&wit0, &bad0).unwrap();
    let recovered = DiskObjStore::open(cfg.clone()).await.unwrap();
    assert_eq!(recovered.get(&key).await.unwrap().data, b"durable-value");
    drop(recovered);

    fs::remove_file(&wit1).unwrap();
    let e = DiskObjStore::open(cfg.clone()).await.err();
    assert!(matches!(e, Some(ObjErr::Corrupt { .. })), "{e:?}");
    fs::write(&wit1, &bad1).unwrap();
    let e = DiskObjStore::open(cfg.clone()).await.err();
    assert!(matches!(e, Some(ObjErr::Corrupt { .. })), "{e:?}");
  }));
}

#[test]
fn intact_wal_after_checkpoint_delete_recovers_cleanly() {
  let dir = CleanDir(temp_root("intact"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (keep, deleted) = seed_checkpoint_delete(&cfg).await;
    let wal = wal_path(&dir.0);
    let intact = fs::read(&wal).unwrap();
    assert!(intact.len() > 16, "expected the tombstone WAL frame");
    let reopened = DiskObjStore::open(cfg.clone()).await.unwrap();
    assert_eq!(fs::read(&wal).unwrap(), intact);
    assert_eq!(reopened.get(&keep).await.unwrap().data, b"keep-payload");
    assert!(matches!(
      reopened.head(&deleted).await,
      Err(ObjErr::NotFound)
    ));
  }));
}

#[test]
fn concurrent_puts_coalesce_into_one_wal_sync_and_witness_publish() {
  let dir = CleanDir(temp_root("sync-group"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let store = Rc::new(DiskObjStore::open(cfg.clone()).await.unwrap());
    let before = store.witness_publish_count();
    let mut handles = Vec::new();
    for i in 0..100_u32 {
      let s = Rc::clone(&store);
      handles.push(spawn_local(async move {
        let key = ObjKey::parse(&format!("st1_02/group/{i:03}")).unwrap();
        let val = format!("group-value-{i:03}").into_bytes();
        s.put(&key, &val, PutCond::overwrite()).await.unwrap();
      }));
    }
    for handle in handles {
      handle.await.unwrap();
    }
    let delta = store.witness_publish_count().saturating_sub(before);
    assert!(
      delta <= 1,
      "expected one sync group, got {delta} witness publishes"
    );
    assert!(
      store.last_wal_sync_ns() > 0,
      "last WAL sync duration must be recorded"
    );
    drop(store);

    let reopened = DiskObjStore::open(cfg.clone()).await.unwrap();
    for i in 0..100_u32 {
      let key = ObjKey::parse(&format!("st1_02/group/{i:03}")).unwrap();
      assert_eq!(
        reopened.get(&key).await.unwrap().data,
        format!("group-value-{i:03}").into_bytes()
      );
    }
    reopened.checkpoint_catalog().await.unwrap();
    let reopened = Rc::new(reopened);
    let del_before = reopened.witness_publish_count();
    let mut del_handles = Vec::new();
    for i in 0..100_u32 {
      let s = Rc::clone(&reopened);
      del_handles.push(spawn_local(async move {
        let key = ObjKey::parse(&format!("st1_02/group/{i:03}")).unwrap();
        assert!(s.delete(&key, DeleteCond::any()).await.unwrap());
      }));
    }
    for handle in del_handles {
      handle.await.unwrap();
    }
    let del_delta = reopened.witness_publish_count().saturating_sub(del_before);
    assert!(
      del_delta <= 1,
      "expected one sync group for 100 concurrent deletes, got {del_delta} witness publishes"
    );
    assert!(reopened.last_wal_sync_ns() > 0);
    drop(reopened);

    let after_del = DiskObjStore::open(cfg).await.unwrap();
    for i in 0..100_u32 {
      let key = ObjKey::parse(&format!("st1_02/group/{i:03}")).unwrap();
      assert!(matches!(after_del.head(&key).await, Err(ObjErr::NotFound)));
    }
  }));
}

#[test]
fn sync_group_leader_cancel_mid_sync_hands_off_to_waiter_without_leak() {
  let dir = CleanDir(temp_root("sync-group-cancel"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let store = Rc::new(DiskObjStore::open(cfg.clone()).await.unwrap());
    let k_leader = ObjKey::parse("st1_02/cancel/leader").unwrap();
    let k_waiter = ObjKey::parse("st1_02/cancel/waiter").unwrap();
    let driver_store = Rc::clone(&store);
    let driver_leader = k_leader.clone();
    let driver_waiter = k_waiter.clone();
    let driver = spawn_local(async move {
      let waker = poll_fn(|cx| Poll::Ready(cx.waker().clone())).await;
      let mut cx = Context::from_waker(&waker);
      let mut leader =
        Box::pin(driver_store.put(&driver_leader, b"leader-payload", PutCond::if_absent()));
      let mut waiter =
        pin!(driver_store.put(&driver_waiter, b"waiter-payload", PutCond::if_absent()));
      assert!(leader.as_mut().poll(&mut cx).is_pending());
      assert!(leader.as_mut().poll(&mut cx).is_pending());
      assert!(waiter.as_mut().poll(&mut cx).is_pending());
      assert!(waiter.as_mut().poll(&mut cx).is_pending());
      assert!(
        leader.as_mut().poll(&mut cx).is_pending(),
        "leader must suspend in pre-commit after draining both requests"
      );
      drop(leader);
      let waiter_res = timeout(Duration::from_secs(10), waiter)
        .await
        .expect("waiter must finish after leadership handoff");
      assert!(
        waiter_res.is_ok(),
        "waiter must take over leadership and commit under LR1_02, got {waiter_res:?}"
      );
    });
    driver.await.unwrap();
    assert!(matches!(store.get(&k_leader).await, Err(ObjErr::NotFound)));
    assert!(matches!(store.head(&k_leader).await, Err(ObjErr::NotFound)));
    assert_eq!(store.get(&k_waiter).await.unwrap().data, b"waiter-payload");
    drop(store);
    let reopened = DiskObjStore::open(cfg).await.unwrap();
    assert!(matches!(
      reopened.get(&k_leader).await,
      Err(ObjErr::NotFound)
    ));
    assert!(matches!(
      reopened.head(&k_leader).await,
      Err(ObjErr::NotFound)
    ));
    assert_eq!(
      reopened.get(&k_waiter).await.unwrap().data,
      b"waiter-payload"
    );
  }));
}

#[test]
fn sync_group_witness_io_failure_fails_all_waiters_and_preserves_in_memory_state() {
  let dir = CleanDir(temp_root("sync-group-witness"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let store = Rc::new(DiskObjStore::open(cfg.clone()).await.unwrap());
    let k_live = ObjKey::parse("st1_02/witness/live").unwrap();
    let k_new = ObjKey::parse("st1_02/witness/new").unwrap();
    store
      .put(&k_live, b"live-payload", PutCond::if_absent())
      .await
      .unwrap();
    store.checkpoint_catalog().await.unwrap();
    let cat = catalog_dir(&dir.0);
    let wit0 = cat.join("catalog.wit.0");
    let wit1 = cat.join("catalog.wit.1");
    let wit0_bytes = fs::read(&wit0).unwrap();
    let wit1_bytes = fs::read(&wit1).unwrap();
    fs::remove_file(&wit0).unwrap();
    fs::remove_file(&wit1).unwrap();
    fs::create_dir(&wit0).unwrap();
    fs::create_dir(&wit1).unwrap();
    let s_put = Rc::clone(&store);
    let s_del = Rc::clone(&store);
    let put_key = k_new.clone();
    let del_key = k_live.clone();
    let put_task = spawn_local(async move {
      s_put
        .put(&put_key, b"new-payload", PutCond::overwrite())
        .await
    });
    let del_task = spawn_local(async move { s_del.delete(&del_key, DeleteCond::any()).await });
    assert!(
      put_task.await.unwrap().is_err(),
      "put must fail on witness I/O error"
    );
    assert!(
      del_task.await.unwrap().is_err(),
      "delete must fail on witness I/O error"
    );
    assert!(matches!(store.get(&k_new).await, Err(ObjErr::NotFound)));
    assert_eq!(store.get(&k_live).await.unwrap().data, b"live-payload");
    fs::remove_dir(&wit0).unwrap();
    fs::remove_dir(&wit1).unwrap();
    fs::write(&wit0, &wit0_bytes).unwrap();
    fs::write(&wit1, &wit1_bytes).unwrap();
    drop(store);
    let reopened = DiskObjStore::open(cfg).await.unwrap();
    assert_eq!(reopened.get(&k_live).await.unwrap().data, b"live-payload");
    assert!(matches!(reopened.get(&k_new).await, Err(ObjErr::NotFound)));
  }));
}

#[test]
fn shared_handle_reload_after_wal_append_cancel_before_witness_never_leaks() {
  let dir = CleanDir(temp_root("shared-cancel-cross"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (s1, s2) = open_seeded_shared_pair(&cfg).await;
    let wal = wal_path(&dir.0);
    let k_cancel = ObjKey::parse("st1_02/shared/cancel").unwrap();
    let k_after = ObjKey::parse("st1_02/shared/after").unwrap();

    let pre_len = fs::metadata(&wal).unwrap().len();
    cancel_put_between_wal_append_and_witness(&s1, &k_cancel, b"unwitnessed-payload", &wal).await;
    let post_cancel_len = fs::metadata(&wal).unwrap().len();
    assert!(
      post_cancel_len > pre_len,
      "catalogue WAL must hold un-witnessed tail bytes after cancel"
    );

    // Shared-handle reads on s2 and s1 must discard the un-witnessed tail.
    assert!(matches!(s2.get(&k_cancel).await, Err(ObjErr::NotFound)));
    assert!(matches!(s1.get(&k_cancel).await, Err(ObjErr::NotFound)));

    // A shared-handle write on s2 must keep the cancelled key absent for s1.
    s2.put(&k_after, b"clean-after", PutCond::if_absent())
      .await
      .unwrap();
    assert!(matches!(s1.get(&k_cancel).await, Err(ObjErr::NotFound)));
    assert_eq!(s1.get(&k_after).await.unwrap().data, b"clean-after");

    drop(s1);
    drop(s2);
    let reopened = DiskObjStore::open(cfg.clone()).await.unwrap();
    assert!(matches!(
      reopened.get(&k_cancel).await,
      Err(ObjErr::NotFound)
    ));
    assert_eq!(reopened.get(&k_after).await.unwrap().data, b"clean-after");
  }));
}

#[test]
fn shared_handle_same_handle_reload_after_wal_append_cancel_before_witness_never_leaks() {
  let dir = CleanDir(temp_root("shared-cancel-same"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (s1, s2) = open_seeded_shared_pair(&cfg).await;
    let wal = wal_path(&dir.0);
    let k_cancel = ObjKey::parse("st1_02/shared/same-cancel").unwrap();
    let k_after = ObjKey::parse("st1_02/shared/same-after").unwrap();

    let pre_len = fs::metadata(&wal).unwrap().len();
    cancel_put_between_wal_append_and_witness(&s1, &k_cancel, b"unwitnessed-payload", &wal).await;
    let post_cancel_len = fs::metadata(&wal).unwrap().len();
    assert!(
      post_cancel_len > pre_len,
      "catalogue WAL must hold un-witnessed tail bytes after cancel"
    );

    // Same handle s1 must repair its own un-witnessed tail before s2 touches anything.
    assert!(matches!(s1.get(&k_cancel).await, Err(ObjErr::NotFound)));
    s1.put(&k_after, b"clean-after", PutCond::if_absent())
      .await
      .unwrap();
    assert!(matches!(s1.get(&k_cancel).await, Err(ObjErr::NotFound)));
    assert_eq!(s1.get(&k_after).await.unwrap().data, b"clean-after");

    // The other shared handle then observes the same clean state.
    assert!(matches!(s2.get(&k_cancel).await, Err(ObjErr::NotFound)));
    assert_eq!(s2.get(&k_after).await.unwrap().data, b"clean-after");

    drop(s1);
    drop(s2);
    let reopened = DiskObjStore::open(cfg.clone()).await.unwrap();
    assert!(matches!(
      reopened.get(&k_cancel).await,
      Err(ObjErr::NotFound)
    ));
    assert_eq!(reopened.get(&k_after).await.unwrap().data, b"clean-after");
  }));
}

#[test]
fn shared_handle_cross_gen_reload_and_reopen_after_wal_cancel_never_leaks() {
  let dir = CleanDir(temp_root("cross-gen-cancel"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (s1, s2) = open_seeded_shared_pair(&cfg).await;
    let seeded = ObjKey::parse("st1_02/shared/seed").unwrap();
    let wal = wal_path(&dir.0);
    let k_cancel = ObjKey::parse("st1_02/cross/cancel").unwrap();
    let k_after = ObjKey::parse("st1_02/cross/after").unwrap();
    s1.checkpoint_catalog().await.unwrap();
    cancel_put_between_wal_append_and_witness(&s1, &k_cancel, b"unwitnessed-cross-gen", &wal).await;
    assert!(fs::metadata(&wal).unwrap().len() > 0);
    assert!(matches!(s2.get(&k_cancel).await, Err(ObjErr::NotFound)));
    assert!(matches!(s2.head(&k_cancel).await, Err(ObjErr::NotFound)));
    s2.put(&k_after, b"clean-after", PutCond::if_absent())
      .await
      .unwrap();
    assert!(matches!(s1.get(&k_cancel).await, Err(ObjErr::NotFound)));
    assert_eq!(s1.get(&k_after).await.unwrap().data, b"clean-after");
    drop(s1);
    drop(s2);
    let reopened = DiskObjStore::open(cfg.clone()).await.unwrap();
    assert!(matches!(
      reopened.get(&k_cancel).await,
      Err(ObjErr::NotFound)
    ));
    assert_eq!(reopened.get(&k_after).await.unwrap().data, b"clean-after");
    assert_eq!(reopened.get(&seeded).await.unwrap().data, b"seed-payload");
  }));
}

#[test]
fn reopen_after_checkpoint_wal_cancel_never_leaks_unwitnessed_tail() {
  let dir = CleanDir(temp_root("reopen-cross-gen"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (s1, s2) = open_seeded_shared_pair(&cfg).await;
    let seeded = ObjKey::parse("st1_02/shared/seed").unwrap();
    let wal = wal_path(&dir.0);
    let k_cancel = ObjKey::parse("st1_02/reopen/cancel").unwrap();
    s1.checkpoint_catalog().await.unwrap();
    cancel_put_between_wal_append_and_witness(&s1, &k_cancel, b"unwitnessed-reopen", &wal).await;
    assert!(fs::metadata(&wal).unwrap().len() > 0);
    drop(s1);
    drop(s2);
    let reopened = DiskObjStore::open(cfg.clone()).await.unwrap();
    assert!(matches!(
      reopened.get(&k_cancel).await,
      Err(ObjErr::NotFound)
    ));
    assert_eq!(fs::metadata(&wal).unwrap().len(), 0);
    assert_eq!(reopened.get(&seeded).await.unwrap().data, b"seed-payload");
  }));
}

#[test]
fn shared_handle_alternating_witness_and_checkpoint_preserve_inode_visibility() {
  let dir = CleanDir(temp_root("shared-witness-inode"));
  let cfg = test_cfg(&dir.0);
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (s1, s2) = open_seeded_shared_pair(&cfg).await;
    let value = |name: &str| format!("{name}-payload").into_bytes();
    let key = |name: &str| ObjKey::parse(&format!("st1_02/inode/{name}")).unwrap();
    let seed = ObjKey::parse("st1_02/shared/seed").unwrap();

    // s1 caches resident witness handles for both slots before s2 touches the slots.
    for name in ["k1", "k1b"] {
      s1.put(&key(name), &value(name), PutCond::if_absent())
        .await
        .unwrap();
    }
    // s2 starts with no cached witness handles and must update existing slot inodes in place.
    for name in ["k2", "k3"] {
      s2.put(&key(name), &value(name), PutCond::if_absent())
        .await
        .unwrap();
    }
    for name in ["k4", "k5"] {
      s1.put(&key(name), &value(name), PutCond::if_absent())
        .await
        .unwrap();
    }
    s1.checkpoint_catalog().await.unwrap();
    for name in ["k1", "k1b", "k2", "k3", "k4", "k5"] {
      let data = value(name);
      assert_eq!(s2.get(&key(name)).await.unwrap().data, data);
      assert_eq!(s1.get(&key(name)).await.unwrap().data, data);
    }
    assert_eq!(s2.get(&seed).await.unwrap().data, b"seed-payload");
    drop(s1);
    drop(s2);
    let reopened = DiskObjStore::open(cfg.clone()).await.unwrap();
    for name in ["k1", "k1b", "k2", "k3", "k4", "k5"] {
      assert_eq!(reopened.get(&key(name)).await.unwrap().data, value(name));
    }
    assert_eq!(reopened.get(&seed).await.unwrap().data, b"seed-payload");
  }));
}

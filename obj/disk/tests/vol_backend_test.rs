use std::{
  cell::Cell,
  collections::BTreeMap,
  env::temp_dir,
  fs::{
    File, create_dir_all, read as std_read, read_dir, remove_dir_all, remove_file, rename,
    write as std_write,
  },
  future::Future,
  io::ErrorKind,
  path::{Path, PathBuf},
  pin::pin,
  process::id,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_mock_obj::{
  MemVolStore,
  vol_conformance::{verify_vol_grow, verify_vol_store},
};
use anydb_obj_disk::{
  DiskCfg, DiskObjStore, SyncPolicy, probe_raw_drive_li, probe_raw_drive_li_in, probe_raw_or_dir,
  vol::{DirSegVol, RawBlockVol},
};
use anydb_spi_obj::{
  CodecKind, ObjErr, ObjKey, ObjStore, PutCond, VolErr, VolKind, VolResult, VolStore,
};
use hio::{spawn_local, time::sleep};

struct TempDir(PathBuf);

impl TempDir {
  fn new(name: &str) -> Self {
    let dir = temp_dir().join(format!("anydb_vol_test_{name}_{}", id()));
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

#[hio::test]
async fn vol_conformance_mem_and_dir_seg() {
  let mem = MemVolStore::new(256 * 1024, 4096).unwrap();
  verify_vol_store(&mem).await.unwrap();
  verify_vol_grow(&mem, |new_cap| {
    let m = mem.clone();
    async move { m.grow_to(new_cap) }
  })
  .await
  .unwrap();

  let tmp = TempDir::new("dir_seg");
  let seg_dir = tmp.0.join("segments");
  let dir_vol = DirSegVol::open(&seg_dir, 4096, 16 * 1024, 64 * 1024)
    .await
    .unwrap();
  assert_eq!(dir_vol.vol_kind(), VolKind::DirSeg);
  verify_vol_store(&dir_vol).await.unwrap();
  verify_vol_grow(&dir_vol, |new_cap| dir_vol.grow_to(new_cap))
    .await
    .unwrap();

  // Verify shrink_capacity physically removes tail segment files.
  dir_vol.shrink_capacity(32 * 1024).await.unwrap();
  assert_eq!(dir_vol.capacity_byte(), 32 * 1024);
  assert!(!seg_dir.join("seg_000002.dat").exists());
}

#[hio::test]
async fn raw_block_vol_file_double_read_write_and_grow() {
  let tmp = TempDir::new("raw_block");
  let img_path = tmp.0.join("raw_lv.img");
  let f = File::create(&img_path).unwrap();
  f.set_len(256 * 1024).unwrap();
  drop(f);

  let raw = RawBlockVol::open(&img_path).await.unwrap();
  assert_eq!(raw.vol_kind(), VolKind::RawBlock);
  assert_eq!(raw.capacity_byte(), 256 * 1024);
  let align = raw.align_byte() as usize;

  let mut payload = vec![0u8; align * 2];
  for (i, b) in payload.iter_mut().enumerate() {
    *b = (i as u8).wrapping_mul(31).wrapping_add(7);
  }
  let written = raw.write_at(0, &payload).await.unwrap();
  assert_eq!(written, payload.len());
  raw.flush().await.unwrap();

  let mut out = vec![0u8; payload.len()];
  let n = raw.read_at(0, &mut out).await.unwrap();
  assert_eq!(n, payload.len());
  assert_eq!(out, payload);

  // Unaligned transfer must return VolErr::Unaligned.
  assert!(matches!(
    raw.read_at(1, &mut out).await,
    Err(VolErr::Unaligned { .. })
  ));

  // Simulate online volume expansion and refresh_capacity.
  let gf = File::options().write(true).open(&img_path).unwrap();
  gf.set_len(512 * 1024).unwrap();
  drop(gf);
  let expanded = raw.refresh_capacity().await.unwrap();
  assert_eq!(expanded, 512 * 1024);

  let tail_data = vec![0x5Au8; align];
  raw.write_at(256 * 1024, &tail_data).await.unwrap();
  let mut tail_read = vec![0u8; align];
  raw.read_at(256 * 1024, &mut tail_read).await.unwrap();
  assert_eq!(tail_read, tail_data);
}

fn count_dir_seg_files(root: &Path) -> usize {
  let seg_dir = root.join("segments");
  let Ok(entries) = read_dir(&seg_dir) else {
    return 0;
  };
  entries
    .filter_map(Result::ok)
    .filter(|e| {
      e.file_name()
        .to_str()
        .is_some_and(|n| n.starts_with("seg_") && n.ends_with(".dat"))
    })
    .count()
}

#[hio::test]
async fn probe_raw_drives_multi_and_dir_fallback() {
  // Absent directory -> empty probe list, explicit raw path stays RawBlock, unconfigured falls back to DirSeg.
  let tmp = TempDir::new("probe");
  let missing_dev_dir = tmp.0.join("missing_dev");
  assert!(probe_raw_drive_li_in(&missing_dev_dir).is_empty());

  let missing_raw = missing_dev_dir.join("raw0");
  let seg_fallback = tmp.0.join("segments");
  let meta_root = tmp.0.join("meta");
  let probed_explicit = probe_raw_or_dir(Some(&missing_raw), &seg_fallback);
  assert_eq!(probed_explicit, (VolKind::RawBlock, missing_raw.clone()));

  if probe_raw_drive_li().is_empty() {
    let probed_unconf = probe_raw_or_dir(None, &seg_fallback);
    assert_eq!(probed_unconf, (VolKind::DirSeg, seg_fallback));

    let store = DiskObjStore::open_with_raw_probe(DiskCfg::new(&meta_root), None, 64 * 1024)
      .await
      .unwrap();
    assert_eq!(store.vol().vol_kind(), VolKind::DirSeg);
    let key = ObjKey::parse("probe/fallback").unwrap();
    store
      .put(&key, b"dir-seg-fallback", PutCond::if_absent())
      .await
      .unwrap();
    assert_eq!(store.get(&key).await.unwrap().data, b"dir-seg-fallback");
  }

  // Multi-drive dir with raw0 + raw1 (ignoring directories / raw3 gap after raw1).
  let dev_dir = tmp.0.join("dev_anydb");
  create_dir_all(&dev_dir).unwrap();
  for name in ["raw0", "raw1"] {
    let f = File::create(dev_dir.join(name)).unwrap();
    f.set_len(256 * 1024).unwrap();
  }
  let probed = probe_raw_drive_li_in(&dev_dir);
  assert_eq!(probed, vec![dev_dir.join("raw0"), dev_dir.join("raw1")]);
}

#[hio::test]
async fn if105_explicit_raw_failure_blocks_startup_without_dir_fallback() {
  let tmp = TempDir::new("if105_explicit_fail");

  // 1. Missing explicit raw device path -> explicit NotFound error and 0 directory segment files.
  let missing_root = tmp.0.join("missing_root");
  let missing_raw = tmp.0.join("does_not_exist.img");
  assert!(matches!(
    DiskObjStore::open_raw(DiskCfg::new(&missing_root), &missing_raw).await,
    Err(ObjErr::Io(ref e)) if e.kind() == ErrorKind::NotFound
  ));
  assert_eq!(count_dir_seg_files(&missing_root), 0);
  assert!(matches!(
    DiskObjStore::open_with_raw_probe(DiskCfg::new(&missing_root), Some(&missing_raw), 64 * 1024).await,
    Err(ObjErr::Io(ref e)) if e.kind() == ErrorKind::NotFound
  ));
  assert_eq!(count_dir_seg_files(&missing_root), 0);

  // 2. Short image (< 8 KiB and < 256 KiB header window) -> explicit OutOfBounds error and 0 segment files.
  for (tag, sz) in [("tiny_4k", 4 * 1024_u64), ("short_128k", 128 * 1024_u64)] {
    let short_img = tmp.0.join(format!("{tag}.img"));
    let f = File::create(&short_img).unwrap();
    f.set_len(sz).unwrap();
    drop(f);
    let short_root = tmp.0.join(format!("root_{tag}"));
    assert!(matches!(
      DiskObjStore::open_with_raw_probe(DiskCfg::new(&short_root), Some(&short_img), 64 * 1024).await,
      Err(ObjErr::Backend(ref msg)) if msg.contains("out of bounds")
    ));
    assert_eq!(count_dir_seg_files(&short_root), 0);
  }

  // 3. Bound raw volume offline -> both open_raw and bound open fail with 0 segment files;
  //    restoring the image makes previous objects readable again.
  let bound_root = tmp.0.join("bound_root");
  let raw_img = tmp.0.join("bound_raw.img");
  let offline_img = tmp.0.join("bound_raw.img.offline");
  let f = File::create(&raw_img).unwrap();
  f.set_len(1024 * 1024).unwrap();
  drop(f);

  let key = ObjKey::parse("if105/bound/k1").unwrap();
  {
    let store =
      DiskObjStore::open_with_raw_probe(DiskCfg::new(&bound_root), Some(&raw_img), 64 * 1024)
        .await
        .unwrap();
    assert_eq!(store.vol().vol_kind(), VolKind::RawBlock);
    store
      .put(&key, b"raw-persisted-payload", PutCond::if_absent())
      .await
      .unwrap();
    assert_eq!(count_dir_seg_files(&bound_root), 0);
  }

  // Take bound volume offline.
  rename(&raw_img, &offline_img).unwrap();
  assert!(matches!(
    DiskObjStore::open_with_raw_probe(DiskCfg::new(&bound_root), Some(&raw_img), 64 * 1024).await,
    Err(ObjErr::Io(ref e)) if e.kind() == ErrorKind::NotFound
  ));
  assert_eq!(count_dir_seg_files(&bound_root), 0);
  assert!(matches!(
    DiskObjStore::open(DiskCfg::new(&bound_root)).await,
    Err(ObjErr::Io(ref e)) if e.kind() == ErrorKind::NotFound
  ));
  assert_eq!(count_dir_seg_files(&bound_root), 0);

  // Mounting a DirSegVol over a raw-bound catalog must also be rejected.
  let alien_dir_vol = DirSegVol::open(tmp.0.join("alien_segs"), 4096, 64 * 1024, 512 * 1024)
    .await
    .unwrap();
  assert!(matches!(
    DiskObjStore::open_with_vol_and_seg(DiskCfg::new(&bound_root), alien_dir_vol, 64 * 1024).await,
    Err(ObjErr::Backend(ref msg)) if msg.contains("volume kind mismatch")
  ));

  // Restore original image and verify old data is readable.
  rename(&offline_img, &raw_img).unwrap();
  let reopened = DiskObjStore::open(DiskCfg::new(&bound_root)).await.unwrap();
  assert_eq!(reopened.vol().vol_kind(), VolKind::RawBlock);
  assert_eq!(
    reopened.get(&key).await.unwrap().data,
    b"raw-persisted-payload"
  );
  assert_eq!(count_dir_seg_files(&bound_root), 0);

  // Unconfigured open with no raw candidates creates DirSegVol cleanly.
  if probe_raw_drive_li().is_empty() {
    let dir_root = tmp.0.join("fresh_dir_root");
    let dir_store = DiskObjStore::open(DiskCfg::new(&dir_root)).await.unwrap();
    assert_eq!(dir_store.vol().vol_kind(), VolKind::DirSeg);
    let dk = ObjKey::parse("if105/dir/k1").unwrap();
    dir_store
      .put(&dk, b"dir-ok", PutCond::if_absent())
      .await
      .unwrap();
    assert_eq!(dir_store.get(&dk).await.unwrap().data, b"dir-ok");
    drop(dir_store);

    // Mounting an explicit raw volume over a DirSeg-bound catalog must fail.
    let other_img = tmp.0.join("other_raw.img");
    let of = File::create(&other_img).unwrap();
    of.set_len(1024 * 1024).unwrap();
    drop(of);
    assert!(matches!(
      DiskObjStore::open_raw(DiskCfg::new(&dir_root), &other_img).await,
      Err(ObjErr::Backend(ref msg)) if msg.contains("volume kind mismatch")
    ));
  }

  // 4. Permission error on explicit raw image -> explicit error and 0 directory segment files.
  #[cfg(unix)]
  {
    use std::{
      fs::{OpenOptions, Permissions, set_permissions},
      os::unix::fs::PermissionsExt,
    };
    let perm_img = tmp.0.join("perm_raw.img");
    let pf = File::create(&perm_img).unwrap();
    pf.set_len(1024 * 1024).unwrap();
    drop(pf);
    set_permissions(&perm_img, Permissions::from_mode(0o000)).unwrap();
    let perm_err_kind = OpenOptions::new()
      .read(true)
      .write(true)
      .open(&perm_img)
      .err()
      .map(|e| e.kind());
    let perm_root = tmp.0.join("perm_root");
    let res = DiskObjStore::open_raw(DiskCfg::new(&perm_root), &perm_img).await;
    let _ = set_permissions(&perm_img, Permissions::from_mode(0o644));
    if let Some(kind) = perm_err_kind {
      assert!(matches!(res, Err(ObjErr::Io(ref e)) if e.kind() == kind));
    }
    assert_eq!(count_dir_seg_files(&perm_root), 0);
  }
}

#[hio::test]
async fn if106_dir_vol_flush_is_o1_across_many_segments() {
  let tmp = TempDir::new("if106_o1");
  let seg_bytes = 16 * 1024_u64;
  let align = 4096_usize;

  for seg_cnt in [1_u64, 100_u64, 1000_u64] {
    let seg_dir = tmp.0.join(format!("segs_{seg_cnt}"));
    create_dir_all(&seg_dir).unwrap();
    for idx in 0..seg_cnt {
      let f = File::create(seg_dir.join(format!("seg_{idx:06}.dat"))).unwrap();
      f.set_len(seg_bytes).unwrap();
    }

    let min_cap = seg_cnt * seg_bytes;
    let vol = DirSegVol::open(&seg_dir, align as u32, seg_bytes, min_cap)
      .await
      .unwrap();
    assert_eq!(vol.dirty_seg_cnt(), 0);
    let before = vol.flush_stats();

    // Append 1 frame into the last pre-created segment.
    let frame_off = (seg_cnt - 1) * seg_bytes;
    let payload = vec![0xAB_u8; align];
    vol.write_at(frame_off, &payload).await.unwrap();
    assert_eq!(vol.dirty_seg_cnt(), 1);

    vol.flush().await.unwrap();
    let after = vol.flush_stats();
    assert_eq!(
      after.read_dir_cnt - before.read_dir_cnt,
      0,
      "flush must not enumerate directory for seg_cnt={seg_cnt}"
    );
    assert_eq!(
      after.sync_data_cnt - before.sync_data_cnt,
      1,
      "flush must sync_data only the 1 dirty segment for seg_cnt={seg_cnt}"
    );
    assert_eq!(after.sync_dir_cnt - before.sync_dir_cnt, 0);
    assert_eq!(vol.dirty_seg_cnt(), 0);

    // Second flush with no new writes does 0 syncs.
    vol.flush().await.unwrap();
    let after_noop = vol.flush_stats();
    assert_eq!(after_noop.sync_data_cnt - after.sync_data_cnt, 0);
  }
}

#[hio::test]
async fn if106_dir_vol_flush_cancellation_failure_retry_and_append_during_flush() {
  let tmp = TempDir::new("if106_retry_concurrent");
  let seg_dir = tmp.0.join("segs");
  let seg_bytes = 16 * 1024_u64;
  let align = 4096_usize;

  let vol = DirSegVol::open(&seg_dir, align as u32, seg_bytes, 64 * 1024)
    .await
    .unwrap();

  let frame_a = vec![0x11_u8; align];
  let frame_b = vec![0x22_u8; align];
  let frame_c = vec![0x33_u8; align];

  // 1. Write frame A (creates seg_000000.dat -> dir + seg_0 dirty).
  vol.write_at(0, &frame_a).await.unwrap();
  assert_eq!(vol.dirty_seg_cnt(), 1);
  assert!(vol.is_dir_dirty());

  // 2. Start flush, poll once to pause mid-flight, then cancel: dirty bits must remain set.
  {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut fut = pin!(vol.flush());
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  }
  assert_eq!(vol.dirty_seg_cnt(), 1);
  assert!(vol.is_dir_dirty());

  // 3. Failure retry: evict `seg_0` from the FD cache, move it aside so `flush` fails cleanly
  //    on reopen (no cached-FD `metadata` syscall in hot flush), and confirm dirty state remains.
  let seg0_path = seg_dir.join("seg_000000.dat");
  let seg0_bak = seg_dir.join("seg_000000.dat.bak");
  for idx in 2..=65_u64 {
    let f = File::create(seg_dir.join(format!("seg_{idx:06}.dat"))).unwrap();
    if idx == 65 {
      f.set_len(align as u64).unwrap();
    }
  }
  vol.refresh_capacity().await.unwrap();
  let mut probe = vec![0_u8; align];
  for idx in 2..=65_u64 {
    vol.read_at(idx * seg_bytes, &mut probe).await.unwrap();
  }
  rename(&seg0_path, &seg0_bak).unwrap();
  assert!(matches!(
    vol.flush().await,
    Err(VolErr::Io(ref e)) if e.kind() == ErrorKind::NotFound
  ));
  assert_eq!(vol.dirty_seg_cnt(), 1);
  assert!(vol.is_dir_dirty());
  rename(&seg0_bak, &seg0_path).unwrap();
  for idx in 2..=65_u64 {
    remove_file(seg_dir.join(format!("seg_{idx:06}.dat"))).unwrap();
  }

  // Retry succeeds and clears dirty state.
  vol.flush().await.unwrap();
  assert_eq!(vol.dirty_seg_cnt(), 0);
  assert!(!vol.is_dir_dirty());

  // 4. Slow flush + concurrent append during flush:
  //    Write frame B at seg_0 off 4096, start flush (paused mid-flight), then append frame C
  //    to seg_0 off 8192 and frame D to seg_1 off 0 while flush is pending.
  vol.write_at(align as u64, &frame_b).await.unwrap();
  {
    let mut flush_fut = pin!(vol.flush());
    {
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(matches!(flush_fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    vol.write_at((align * 2) as u64, &frame_c).await.unwrap();
    vol.write_at(seg_bytes, &frame_a).await.unwrap();

    // Completing the in-flight flush must NOT clear the newer writes past watermark!
    flush_fut.await.unwrap();
  }
  assert!(
    vol.dirty_seg_cnt() >= 1,
    "concurrent writes after flush watermark must stay dirty"
  );
  assert!(vol.is_dir_dirty());

  // Final flush clears remaining dirty segments and dir metadata.
  vol.flush().await.unwrap();
  assert_eq!(vol.dirty_seg_cnt(), 0);
  assert!(!vol.is_dir_dirty());
  drop(vol);

  // Reopen and verify every acknowledged frame is readable.
  let reopened = DirSegVol::open(&seg_dir, align as u32, seg_bytes, 64 * 1024)
    .await
    .unwrap();
  let mut buf = vec![0u8; align];
  reopened.read_at(0, &mut buf).await.unwrap();
  assert_eq!(buf, frame_a);
  reopened.read_at(align as u64, &mut buf).await.unwrap();
  assert_eq!(buf, frame_b);
  reopened
    .read_at((align * 2) as u64, &mut buf)
    .await
    .unwrap();
  assert_eq!(buf, frame_c);
  reopened.read_at(seg_bytes, &mut buf).await.unwrap();
  assert_eq!(buf, frame_a);
}

#[hio::test]
async fn if106_disk_store_sync_data_reopen_after_many_segments() {
  let tmp = TempDir::new("if106_store");
  let cfg = DiskCfg {
    root: tmp.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::SyncData,
    checksum_alg: anydb_spi_obj::ChecksumAlg::Crc32c,
  };
  let seg_bytes = 64 * 1024_u64;
  let seg_dir = tmp.0.join("segments");
  create_dir_all(&seg_dir).unwrap();
  for idx in 0..100_u64 {
    let f = File::create(seg_dir.join(format!("seg_{idx:06}.dat"))).unwrap();
    f.set_len(seg_bytes).unwrap();
  }

  let store = DiskObjStore::open_with_raw_probe(cfg.clone(), None, seg_bytes)
    .await
    .unwrap();
  let key = ObjKey::parse("if106/one-frame").unwrap();
  store
    .put(&key, b"durable-one-frame", PutCond::if_absent())
    .await
    .unwrap();
  drop(store);

  let reopened = DiskObjStore::open(cfg).await.unwrap();
  assert_eq!(reopened.get(&key).await.unwrap().data, b"durable-one-frame");
}

#[hio::test]
async fn raw_block_vol_small_read_then_larger_write_does_not_panic() {
  let tmp = TempDir::new("raw_rw_pool");
  let img = tmp.0.join("raw.img");
  let f = File::create(&img).unwrap();
  f.set_len(2 * 1024 * 1024).unwrap();

  let vol = RawBlockVol::open(&img).await.unwrap();
  let align = vol.align_byte() as usize;
  let small_len = align;
  let big_len = align * 2;

  // Exhaust all 4 pooled slots with small reads (which shrink AlignedBuf::len()),
  // then perform larger writes to confirm pooled buffers never slice-panic.
  let mut rbuf = vec![0u8; small_len];
  for idx in 0..8usize {
    vol.read_at((idx * align) as u64, &mut rbuf).await.unwrap();
  }

  let payload: Vec<u8> = (0..big_len).map(|i| (i & 0xFF) as u8).collect();
  for idx in 0..6usize {
    let off = (idx * big_len) as u64;
    vol.write_at(off, &payload).await.unwrap();
  }
  vol.flush().await.unwrap();

  let mut verify = vec![0u8; big_len];
  for idx in 0..6usize {
    let off = (idx * big_len) as u64;
    vol.read_at(off, &mut verify).await.unwrap();
    assert_eq!(verify, payload);
  }
}

fn snapshot_tree_bytes(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
  let mut out = BTreeMap::new();
  let mut stack = vec![root.to_path_buf()];
  while let Some(dir) = stack.pop() {
    let Ok(entries) = read_dir(&dir) else {
      continue;
    };
    for entry in entries.flatten() {
      let p = entry.path();
      let rel = p.strip_prefix(root).unwrap().to_path_buf();
      if p.is_dir() {
        out.insert(rel, Vec::new());
        stack.push(p);
      } else {
        out.insert(rel, std_read(&p).unwrap());
      }
    }
  }
  out
}

#[hio::test]
async fn if193_existing_catalog_missing_vol_bind_refuses_all_volumes_without_modification() {
  let tmp = TempDir::new("if193_no_auto_claim");
  let seg_bytes = 64 * 1024_u64;
  let img_len = 1024 * 1024_u64;

  let img1 = tmp.0.join("vol1.img");
  let img2 = tmp.0.join("vol2.img");
  let empty_img = tmp.0.join("empty.img");
  for p in [&img1, &img2, &empty_img] {
    let f = File::create(p).unwrap();
    f.set_len(img_len).unwrap();
  }

  let dir1 = tmp.0.join("dir1");
  let dir2 = tmp.0.join("dir2");
  let k1 = ObjKey::parse("if193/vol1/obj").unwrap();
  let k2 = ObjKey::parse("if193/vol2/obj").unwrap();

  let uuid1 = {
    let s1 = DiskObjStore::open_with_raw_probe(DiskCfg::new(&dir1), Some(&img1), seg_bytes)
      .await
      .unwrap();
    s1.put(&k1, b"vol1-payload", PutCond::if_absent())
      .await
      .unwrap();
    s1.vol_uuid()
  };
  {
    let s2 = DiskObjStore::open_with_raw_probe(DiskCfg::new(&dir2), Some(&img2), seg_bytes)
      .await
      .unwrap();
    s2.put(&k2, b"vol2-payload", PutCond::if_absent())
      .await
      .unwrap();
    assert_ne!(s2.vol_uuid(), uuid1);
  }

  // Also create an independent DirSeg store and test deleting its vol_bind.bin.
  let dir_seg_root = tmp.0.join("dir_seg_store");
  let k_dir = ObjKey::parse("if193/dir/obj").unwrap();
  {
    let dv = DirSegVol::open(dir_seg_root.join("segments"), 4096, seg_bytes, 1024 * 1024)
      .await
      .unwrap();
    let ds = DiskObjStore::open_with_vol_and_seg(DiskCfg::new(&dir_seg_root), dv, seg_bytes)
      .await
      .unwrap();
    ds.put(&k_dir, b"dir-payload", PutCond::if_absent())
      .await
      .unwrap();
  }
  remove_file(dir_seg_root.join("catalog").join("vol_bind.bin")).unwrap();
  let dir_seg_snap_before = snapshot_tree_bytes(&dir_seg_root);
  assert!(matches!(
    DiskObjStore::open(DiskCfg::new(&dir_seg_root)).await,
    Err(anydb_spi_obj::ObjErr::Backend(_))
  ));
  assert_eq!(snapshot_tree_bytes(&dir_seg_root), dir_seg_snap_before);

  // Back up and remove dir1's vol_bind.bin.
  let bind1_path = dir1.join("catalog").join("vol_bind.bin");
  let bind1_backup = std_read(&bind1_path).unwrap();
  remove_file(&bind1_path).unwrap();

  let dir1_snap = snapshot_tree_bytes(&dir1);
  let img1_snap = std_read(&img1).unwrap();
  let img2_snap = std_read(&img2).unwrap();
  let empty_img_snap = std_read(&empty_img).unwrap();

  // 1. Mounting second formatted raw image -> error, zero byte change.
  assert!(matches!(
    DiskObjStore::open_with_raw_probe(DiskCfg::new(&dir1), Some(&img2), seg_bytes).await,
    Err(anydb_spi_obj::ObjErr::Backend(_))
  ));

  // 2. Mounting empty raw image -> error, zero byte change.
  assert!(matches!(
    DiskObjStore::open_with_raw_probe(DiskCfg::new(&dir1), Some(&empty_img), seg_bytes).await,
    Err(anydb_spi_obj::ObjErr::Backend(_))
  ));

  // 3. Mounting empty DirSegVol and empty MemVolStore -> error, zero byte change.
  let empty_dir_vol_path = tmp.0.join("empty_dir_vol");
  let empty_dir_vol = DirSegVol::open(&empty_dir_vol_path, 4096, seg_bytes, 512 * 1024)
    .await
    .unwrap();
  let empty_dir_vol_snap = snapshot_tree_bytes(&empty_dir_vol_path);
  assert!(matches!(
    DiskObjStore::open_with_vol_and_seg(DiskCfg::new(&dir1), empty_dir_vol, seg_bytes).await,
    Err(anydb_spi_obj::ObjErr::Backend(_))
  ));
  assert_eq!(snapshot_tree_bytes(&empty_dir_vol_path), empty_dir_vol_snap);

  let empty_mem = MemVolStore::new(512 * 1024, 4096).unwrap();
  assert!(matches!(
    DiskObjStore::open_with_vol_and_seg(DiskCfg::new(&dir1), empty_mem.clone(), seg_bytes).await,
    Err(anydb_spi_obj::ObjErr::Backend(_))
  ));
  let mut zero_probe = vec![0u8; 4096];
  empty_mem
    .read_at(128 * 1024, &mut zero_probe)
    .await
    .unwrap();
  assert!(zero_probe.iter().all(|&b| b == 0));

  // 4. Calling DiskObjStore::open(dir1) -> error before creating segments/ or stride.u64.
  assert!(matches!(
    DiskObjStore::open(DiskCfg::new(&dir1)).await,
    Err(anydb_spi_obj::ObjErr::Backend(_))
  ));
  assert!(!dir1.join("segments").exists());
  assert!(!bind1_path.exists());

  assert_eq!(snapshot_tree_bytes(&dir1), dir1_snap);
  assert_eq!(std_read(&img1).unwrap(), img1_snap);
  assert_eq!(std_read(&img2).unwrap(), img2_snap);
  assert_eq!(std_read(&empty_img).unwrap(), empty_img_snap);

  // Restore vol_bind.bin and verify dir1 mounts img1 cleanly with identical vol_uuid & data.
  std_write(&bind1_path, &bind1_backup).unwrap();
  let restored = DiskObjStore::open(DiskCfg::new(&dir1)).await.unwrap();
  assert_eq!(restored.vol_uuid(), uuid1);
  assert_eq!(restored.get(&k1).await.unwrap().data, b"vol1-payload");
}

#[derive(Clone)]
struct DelayedVol {
  inner: MemVolStore,
  delay_ms: u64,
}

impl VolStore for DelayedVol {
  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    sleep(Duration::from_millis(self.delay_ms)).await;
    self.inner.read_at(offset, buf).await
  }
  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    sleep(Duration::from_millis(self.delay_ms)).await;
    self.inner.write_at(offset, data).await
  }
  async fn flush(&self) -> VolResult<()> {
    sleep(Duration::from_millis(self.delay_ms)).await;
    self.inner.flush().await
  }
  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    self.inner.discard(offset, len).await
  }
  fn capacity_byte(&self) -> u64 {
    self.inner.capacity_byte()
  }
  async fn refresh_capacity(&self) -> VolResult<u64> {
    sleep(Duration::from_millis(self.delay_ms)).await;
    self.inner.refresh_capacity().await
  }
  fn align_byte(&self) -> u32 {
    self.inner.align_byte()
  }
  fn vol_kind(&self) -> VolKind {
    self.inner.vol_kind()
  }
}

#[hio::test]
async fn if194_dual_handle_rotation_and_nonblocking_async_writes() {
  let tmp = TempDir::new("if194_wal_sb_sync");
  let seg_bytes = 32 * 1024_u64;
  let img = tmp.0.join("shared.img");
  let f = File::create(&img).unwrap();
  f.set_len(1024 * 1024).unwrap();
  drop(f);

  let root = tmp.0.join("store");
  let s1 = DiskObjStore::open_with_raw_probe(DiskCfg::new(&root), Some(&img), seg_bytes)
    .await
    .unwrap();
  let s2 = DiskObjStore::open_with_raw_probe(DiskCfg::new(&root), Some(&img), seg_bytes)
    .await
    .unwrap();

  let mut written = Vec::new();
  // Alternate writes across s1/s2 and trigger at least 2 segment rotations (1 explicit seal + 1 auto).
  for i in 0..8_u32 {
    let k = ObjKey::parse(&format!("if194/k{i:02}")).unwrap();
    let v = vec![0x40_u8.wrapping_add(i as u8); 6000];
    let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
    if i % 2 == 0 {
      s1.put(&k, &v, cond).await.unwrap();
    } else {
      s2.put(&k, &v, cond).await.unwrap();
    }
    written.push((k, v));
    if i == 1 {
      s1.seal_active_segment().await.unwrap();
    }
  }
  assert!(s1.active_seg_id() >= 2 || s2.active_seg_id() >= 2);
  assert!(!root.join("catalog").join("sb.seq").exists());
  drop(s1);
  drop(s2);

  let reopened = DiskObjStore::open(DiskCfg::new(&root)).await.unwrap();
  for (k, v) in &written {
    assert_eq!(reopened.get(k).await.unwrap().data, *v);
  }

  // Same-core timer task must advance while 100ms async I/O delay runs on put/delete/seal.
  let async_root = tmp.0.join("async_store");
  let mem = MemVolStore::new(640 * 1024, 4096).unwrap();
  let delayed = DelayedVol {
    inner: mem,
    delay_ms: 100,
  };
  let ds = DiskObjStore::open_with_vol_and_seg(DiskCfg::new(&async_root), delayed, 64 * 1024)
    .await
    .unwrap();
  let ticks = Rc::new(Cell::new(0_u32));
  let stop = Rc::new(Cell::new(false));
  let t_ticks = Rc::clone(&ticks);
  let t_stop = Rc::clone(&stop);
  let timer_task = spawn_local(async move {
    while !t_stop.get() {
      sleep(Duration::from_millis(10)).await;
      t_ticks.set(t_ticks.get() + 1);
    }
  });
  let k_delay = ObjKey::parse("if194/delayed").unwrap();
  ds.put(&k_delay, b"async-ok", PutCond::if_absent())
    .await
    .unwrap();
  ds.delete(&k_delay).await.unwrap();
  stop.set(true);
  timer_task.await.unwrap();
  assert!(
    ticks.get() >= 5,
    "same-core timer ticks={} blocked",
    ticks.get()
  );
}

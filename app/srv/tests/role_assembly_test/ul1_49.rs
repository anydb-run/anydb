//! UL1_49 server boot prechecks for raw volume identity, zero-write rejection,
//! and authorized blank image initialization with same-identity recovery.

use core::fmt::Display;
use std::{
  collections::BTreeMap,
  error::Error,
  fs::{self, File, OpenOptions},
  io::{Seek, SeekFrom, Write},
  path::{Path, PathBuf},
  time::SystemTime,
};

use anydb_net::Shutdown;
use anydb_obj_disk::{
  DiskCfg, DiskObjStore, PreparedRawVolumes,
  seg_proto::{SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_OFFSETS},
  vol::RawBlockVol,
};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_srv::{
  config::{FileCfg, NodeFileCfg, NvmeFileCfg, build_cfg, configure_cmd},
  role::{NvmeDeviceCfg, RawDevCache, ResolvedRoles},
  server::node_obj::boot_node_obj_with_cache,
};
use clap_args::clap::Command;
use hio::Runtime;

use crate::common::{base_cfg, unique_dir};

const RAW_BYTES: u64 = 32 * 1024 * 1024;
const MARK_OFFSET: u64 = 524_288;
const SEG_BYTES: u64 = 64 * 1024;

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn make_zero_image(path: &Path) -> Result<(), Box<dyn Error>> {
  let file = File::create(path)?;
  file.set_len(RAW_BYTES)?;
  file.sync_all()?;
  Ok(())
}

fn write_at(path: &Path, off: u64, bytes: &[u8]) -> Result<(), Box<dyn Error>> {
  let mut file = OpenOptions::new().write(true).open(path)?;
  file.seek(SeekFrom::Start(off))?;
  file.write_all(bytes)?;
  file.sync_all()?;
  Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileSnap {
  bytes: Vec<u8>,
  len: u64,
  modified: SystemTime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum NodeSnap {
  Dir(SystemTime),
  File(FileSnap),
}

type TreeSnap = BTreeMap<PathBuf, NodeSnap>;

fn snapshot_tree(root: &Path) -> Result<TreeSnap, Box<dyn Error>> {
  let mut out = BTreeMap::new();
  let mut stack = vec![root.to_path_buf()];
  while let Some(path) = stack.pop() {
    let meta = fs::metadata(&path)?;
    let rel = path.strip_prefix(root)?.to_path_buf();
    if meta.is_dir() {
      out.insert(rel, NodeSnap::Dir(meta.modified()?));
      let mut children = Vec::new();
      for entry in fs::read_dir(&path)? {
        children.push(entry?.path());
      }
      children.sort();
      stack.extend(children);
    } else {
      out.insert(
        rel,
        NodeSnap::File(FileSnap {
          bytes: fs::read(&path)?,
          len: meta.len(),
          modified: meta.modified()?,
        }),
      );
    }
  }
  Ok(out)
}

#[derive(Debug, Default, PartialEq, Eq)]
struct WriteDiff {
  writes: usize,
  truncates: usize,
  deletes: usize,
  creates: usize,
  dir_changes: usize,
}

fn write_diff(before: &TreeSnap, after: &TreeSnap) -> WriteDiff {
  let mut diff = WriteDiff::default();
  for (path, old) in before {
    match after.get(path) {
      None => diff.deletes += 1,
      Some(new) => match (old, new) {
        (NodeSnap::File(a), NodeSnap::File(b)) => {
          if a.len != b.len {
            diff.truncates += 1;
          }
          if a.bytes != b.bytes || a.modified != b.modified {
            diff.writes += 1;
          }
        }
        (NodeSnap::Dir(a), NodeSnap::Dir(b)) => {
          if a != b {
            diff.dir_changes += 1;
          }
        }
        _ => diff.dir_changes += 1,
      },
    }
  }
  for path in after.keys() {
    if !before.contains_key(path) {
      diff.creates += 1;
    }
  }
  diff
}

fn assert_untouched(
  label: &str,
  before: &TreeSnap,
  after: &TreeSnap,
) -> Result<(), Box<dyn Error>> {
  let diff = write_diff(before, after);
  assert_eq!(diff.writes, 0, "{label}: writes");
  assert_eq!(diff.truncates, 0, "{label}: truncates");
  assert_eq!(diff.deletes, 0, "{label}: deletes");
  assert_eq!(diff.creates, 0, "{label}: creates");
  assert_eq!(diff.dir_changes, 0, "{label}: directory metadata changes");
  assert!(before == after, "{label}: tree snapshot changed");
  Ok(())
}

fn require_err<T, E: Display>(
  res: Result<T, E>,
  label: &str,
  needle: &str,
) -> Result<(), Box<dyn Error>> {
  match res {
    Ok(_) => Err(format!("{label}: operation succeeded").into()),
    Err(err) => {
      let text = err.to_string();
      if needle.is_empty() || text.contains(needle) {
        Ok(())
      } else {
        Err(format!("{label}: error `{text}` missing `{needle}`").into())
      }
    }
  }
}

fn raw_cfg(root: &Path, images: &[PathBuf]) -> anydb_srv::DaemonCfg {
  let mut cfg = base_cfg();
  cfg.conf_dir = root.to_path_buf();
  cfg.engine.shared.data_dir = Some(root.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.peer_listen = None;
  cfg.node.nvme_li = images
    .iter()
    .map(|path| NvmeDeviceCfg {
      path: path.clone(),
      io_budget_cost: 4096,
      ec_k: 1,
      ec_m: 0,
    })
    .collect();
  cfg
}

fn obj_roles() -> ResolvedRoles {
  ResolvedRoles {
    obj: true,
    ..ResolvedRoles::default()
  }
}

fn reject_boot(
  rt: &hio::Runtime,
  cfg: &anydb_srv::DaemonCfg,
  snap_root: &Path,
  reason: &str,
) -> Result<(), Box<dyn Error>> {
  let before = snapshot_tree(snap_root)?;
  let cache = RawDevCache::preload(&cfg.node.nvme_li);
  let roles = obj_roles();
  let res = rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    boot_node_obj_with_cache(cfg, roles, 0, &stop, Some(&cache)).await
  }));
  match res {
    Ok(_) => return Err(format!("invalid group mounted: {reason}").into()),
    Err(err) => {
      let text = err.to_string();
      if !text.contains(reason) {
        return Err(format!("error `{text}` missing `{reason}`").into());
      }
    }
  }
  let after = snapshot_tree(snap_root)?;
  assert_untouched(reason, &before, &after)?;
  Ok(())
}

#[test]
fn ul1_49_server_rejects_dirty_missing_duplicate_claimed_and_unauthorized_groups()
-> Result<(), Box<dyn Error>> {
  assert_eq!(MARK_OFFSET, SUPERBLOCK_GUARD_SIZE as u64);
  let dir = CleanDir(unique_dir("ul1_49_srv_reject"));
  let root = &dir.0;
  let images = [root.join("a.img"), root.join("b.img")];
  let metas = [root.join("obj-core-0"), root.join("obj-core-0-d1")];
  let cfg = raw_cfg(root, &images);
  let rt = Runtime::new()?;

  make_zero_image(&images[0])?;
  write_at(&images[0], MARK_OFFSET, &[0xA5])?;
  reject_boot(&rt, &cfg, root, "unavailable")?;

  make_zero_image(&images[1])?;
  reject_boot(&rt, &cfg, root, "nonzero raw image data")?;
  make_zero_image(&images[0])?;

  fs::remove_file(&images[1])?;
  fs::hard_link(&images[0], &images[1])?;
  reject_boot(&rt, &cfg, root, "duplicate")?;
  fs::remove_file(&images[1])?;
  reject_boot(&rt, &cfg, root, "unavailable")?;
  make_zero_image(&images[1])?;

  let key = ObjKey::parse("ul1-49/server/probe")?;
  let probe = b"server-probe";
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let cache = RawDevCache::preload(&cfg.node.nvme_li);
    let (store, handles) =
      boot_node_obj_with_cache(&cfg, obj_roles(), 0, &stop, Some(&cache)).await?;
    let obj = store.ok_or("missing object store")?;
    obj.put(&key, probe, PutCond::if_absent()).await?;
    drop(obj);
    stop.trigger();
    drop(handles);
    Ok::<(), Box<dyn Error>>(())
  }))?;

  let saved = [root.join("saved-core-0"), root.join("saved-core-0-d1")];
  fs::rename(&metas[0], &saved[0])?;
  fs::rename(&metas[1], &saved[1])?;
  fs::create_dir(&metas[0])?;
  fs::create_dir(&metas[1])?;
  reject_boot(&rt, &cfg, root, "missing catalog binding")?;
  fs::remove_dir(&metas[0])?;
  fs::remove_dir(&metas[1])?;
  fs::rename(&saved[0], &metas[0])?;
  fs::rename(&saved[1], &metas[1])?;

  let bind0 = metas[0].join("catalog").join("vol_bind.bin");
  let bind1 = metas[1].join("catalog").join("vol_bind.bin");
  let bind0_saved = fs::read(&bind0)?;
  let img0_clean = fs::read(&images[0])?;
  fs::copy(&bind1, &bind0)?;
  write_at(&images[0], SUPERBLOCK_SLOT_OFFSETS[1], &[0x5E; 4096])?;
  reject_boot(&rt, &cfg, root, "raw group path differs")?;
  fs::write(&bind0, &bind0_saved)?;
  fs::write(&images[0], &img0_clean)?;

  write_at(&images[0], SUPERBLOCK_SLOT_OFFSETS[1], &[0x6D; 4096])?;
  reject_boot(&rt, &cfg, root, "offline superblock repair")?;
  fs::write(&images[0], &img0_clean)?;

  let unauth = root.join("unauth");
  fs::create_dir(&unauth)?;
  let blank_images = [unauth.join("u0.img"), unauth.join("u1.img")];
  let blank_metas = [unauth.join("meta-0"), unauth.join("meta-1")];
  for image in &blank_images {
    make_zero_image(image)?;
  }
  let before = snapshot_tree(&unauth)?;
  let res = rt
    .block_on(Box::pin(async {
      PreparedRawVolumes::prepare_new(
        [0x11; 16],
        [
          (
            DiskCfg::new(&blank_metas[0]),
            blank_images[0].clone(),
            1,
            RAW_BYTES,
          ),
          (
            DiskCfg::new(&blank_metas[1]),
            blank_images[1].clone(),
            2,
            RAW_BYTES,
          ),
        ],
      )
      .await
    }))
    .map(|_| ());
  require_err(res, "server prepare_new regular images", "")?;
  assert_untouched(
    "server unauthorized prepare_new",
    &before,
    &snapshot_tree(&unauth)?,
  )?;

  let res = rt.block_on(Box::pin(async {
    match RawBlockVol::open(&blank_images[0]).await {
      Ok(raw) => DiskObjStore::open_with_vol_and_seg(DiskCfg::new(&blank_metas[0]), raw, SEG_BYTES)
        .await
        .map(|_| ())
        .map_err(|err| err.to_string()),
      Err(err) => Err(err.to_string()),
    }
  }));
  require_err(res, "server direct blank open", "initialization refused")?;
  assert_untouched(
    "server unauthorized direct open",
    &before,
    &snapshot_tree(&unauth)?,
  )?;
  assert!(!blank_metas[0].exists());
  assert!(!blank_metas[1].exists());

  let file_cfg = FileCfg {
    data_dir: Some(unauth.display().to_string()),
    worker_core_cnt: Some(1),
    role_li: Some(vec!["obj".into()]),
    node: Some(NodeFileCfg {
      nvme_li: Some(
        blank_images
          .iter()
          .map(|path| NvmeFileCfg {
            path: path.display().to_string(),
            ..Default::default()
          })
          .collect(),
      ),
      ..Default::default()
    }),
    ..Default::default()
  };
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--pg-enabled",
    "false",
    "--roles",
    "obj",
    "--init-raw-cluster",
    "0102030405060708090a0b0c0d0e0f10",
    "--init-raw-device",
    "259:0:33554432",
    "--init-raw-device",
    "259:1:33554432",
  ])?;
  #[cfg(target_os = "linux")]
  {
    let unauth_cfg = build_cfg(&matches, file_cfg)?;
    reject_boot(&rt, &unauth_cfg, &unauth, "raw")?;
  }
  #[cfg(not(target_os = "linux"))]
  {
    match build_cfg(&matches, file_cfg) {
      Err(err) => assert!(err.to_string().contains("Linux block devices"), "{err}"),
      Ok(_) => return Err("raw-init cli built outside linux".into()),
    }
  }
  Ok(())
}

#[test]
fn ul1_49_server_authorized_blank_group_initializes_and_reopens_same_identity()
-> Result<(), Box<dyn Error>> {
  let dir = CleanDir(unique_dir("ul1_49_srv_positive"));
  let root = &dir.0;
  let images = [root.join("a.img"), root.join("b.img")];
  for image in &images {
    make_zero_image(image)?;
  }
  let cfg = raw_cfg(root, &images);
  let rt = Runtime::new()?;
  let key = ObjKey::parse("ul1-49/server/recover")?;
  let value = b"server-recover-value";
  let binds = [
    root.join("obj-core-0/catalog/vol_bind.bin"),
    root.join("obj-core-0-d1/catalog/vol_bind.bin"),
  ];

  let first = rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let cache = RawDevCache::preload(&cfg.node.nvme_li);
    let (store, handles) =
      boot_node_obj_with_cache(&cfg, obj_roles(), 0, &stop, Some(&cache)).await?;
    let obj = store.ok_or("missing initial object store")?;
    obj.put(&key, value, PutCond::if_absent()).await?;
    drop(obj);
    stop.trigger();
    drop(handles);
    let bind0 = fs::read(&binds[0])?;
    let bind1 = fs::read(&binds[1])?;
    Ok::<_, Box<dyn Error>>([bind0, bind1])
  }))?;

  let second = rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let cache = RawDevCache::preload(&cfg.node.nvme_li);
    let (store, handles) =
      boot_node_obj_with_cache(&cfg, obj_roles(), 0, &stop, Some(&cache)).await?;
    let obj = store.ok_or("missing reopened object store")?;
    let got = obj.get(&key).await?;
    assert_eq!(got.data.as_slice(), value.as_slice());
    drop(obj);
    stop.trigger();
    drop(handles);
    let bind0 = fs::read(&binds[0])?;
    let bind1 = fs::read(&binds[1])?;
    Ok::<_, Box<dyn Error>>([bind0, bind1])
  }))?;
  assert_eq!(first, second);
  Ok(())
}

#[cfg(feature = "role-obj")]
fn snapshot_tree_bytes(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
  let mut out = BTreeMap::new();
  if !root.exists() {
    return out;
  }
  let mut stack = vec![root.to_path_buf()];
  while let Some(cur) = stack.pop() {
    let rel = cur.strip_prefix(root).unwrap_or(&cur).to_path_buf();
    out.insert(rel, None);
    let mut entries: Vec<_> = fs::read_dir(&cur)
      .expect("read dir")
      .map(|entry| entry.expect("dir entry").path())
      .collect();
    entries.sort();
    for path in entries {
      if path.is_dir() {
        stack.push(path);
      } else {
        let file_rel = path.strip_prefix(root).unwrap_or(&path).to_path_buf();
        out.insert(file_rel, Some(fs::read(&path).expect("read file")));
      }
    }
  }
  out
}

#[cfg(feature = "role-obj")]
#[test]
fn ul1_49_raw_group_rejects_missing_duplicate_and_dirty_later_drive_before_mount() {
  use std::io::{Seek, SeekFrom, Write};

  use anydb_net::Shutdown;
  use anydb_obj_disk::{
    DiskCfg, DiskObjStore, PreparedRawVolumes,
    seg_proto::{SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_OFFSETS, Superblock},
    vol::RawBlockVol,
  };
  use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
  use anydb_srv::{
    config::{FileCfg, NodeFileCfg, NvmeFileCfg, build_cfg, configure_cmd},
    role::{RawDevCache, ResolvedRoles},
    server::node_obj::boot_node_obj_with_cache,
  };
  use clap_args::clap::Command;

  const RAW_BYTES: u64 = 32 * 1024 * 1024;
  let dir = unique_dir("raw_prepare");
  let images = [dir.join("a.img"), dir.join("b.img")];
  let meta_li = [dir.join("obj-core-0"), dir.join("obj-core-0-d1")];
  let make_zero = |path: &Path| {
    fs::File::create(path).unwrap().set_len(RAW_BYTES).unwrap();
  };
  let mut cfg = base_cfg();
  cfg.engine.shared.data_dir = Some(dir.clone());
  cfg.node.peer_listen = None;
  cfg.node.nvme_li = images
    .iter()
    .map(|path| NvmeDeviceCfg {
      path: path.clone(),
      io_budget_cost: 4096,
      ec_k: 1,
      ec_m: 0,
    })
    .collect();
  let roles = ResolvedRoles {
    obj: true,
    ..ResolvedRoles::default()
  };
  let rt = hio::Runtime::new().unwrap();

  let reject =
    |target_cfg: &anydb_srv::DaemonCfg, imgs: &[PathBuf; 2], metas: &[PathBuf; 2], reason: &str| {
      let img_snaps = [
        imgs[0].is_file().then(|| fs::read(&imgs[0]).unwrap()),
        imgs[1].is_file().then(|| fs::read(&imgs[1]).unwrap()),
      ];
      let img_is_dir = [imgs[0].is_dir(), imgs[1].is_dir()];
      let meta_snaps = [
        snapshot_tree_bytes(&metas[0]),
        snapshot_tree_bytes(&metas[1]),
      ];
      let cache = RawDevCache::preload(&target_cfg.node.nvme_li);
      rt.block_on(Box::pin(async {
        let stop = Shutdown::new();
        match boot_node_obj_with_cache(target_cfg, roles, 0, &stop, Some(&cache)).await {
          Err(error) => assert!(error.to_string().contains(reason), "{error}"),
          Ok(_) => panic!("invalid group must refuse boot"),
        }
      }));
      for idx in 0..2 {
        assert_eq!(imgs[idx].is_dir(), img_is_dir[idx]);
        match &img_snaps[idx] {
          Some(before) => assert!(fs::read(&imgs[idx]).unwrap() == *before),
          None => assert!(!imgs[idx].is_file()),
        }
        assert_eq!(snapshot_tree_bytes(&metas[idx]), meta_snaps[idx]);
      }
    };

  let write_dirty = |path: &Path, off: u64, bytes: &[u8]| {
    let mut file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(off)).unwrap();
    file.write_all(bytes).unwrap();
  };

  // Missing mount, dirty drive 0, and clean drive 0 + dirty byte 524288 on later drive 1.
  reject(&cfg, &images, &meta_li, "unavailable");
  make_zero(&images[0]);
  write_dirty(&images[0], SUPERBLOCK_GUARD_SIZE as u64, &[0xA5]);
  reject(&cfg, &images, &meta_li, "unavailable");
  make_zero(&images[1]);
  reject(&cfg, &images, &meta_li, "nonzero raw image data");
  make_zero(&images[0]);
  write_dirty(&images[1], SUPERBLOCK_GUARD_SIZE as u64, &[0x5A]);
  reject(&cfg, &images, &meta_li, "nonzero raw image data");

  // Duplicate device via hard link, missing second mount, and unmounted directory target.
  fs::remove_file(&images[1]).unwrap();
  make_zero(&images[0]);
  fs::hard_link(&images[0], &images[1]).unwrap();
  reject(&cfg, &images, &meta_li, "duplicate");
  fs::remove_file(&images[1]).unwrap();
  reject(&cfg, &images, &meta_li, "unavailable");
  // A target preloaded as a raw file but later replaced by a directory must be rejected.
  make_zero(&images[1]);
  let stale_cache = RawDevCache::preload(&cfg.node.nvme_li);
  fs::remove_file(&images[1]).unwrap();
  fs::create_dir(&images[1]).unwrap();
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    match boot_node_obj_with_cache(&cfg, roles, 0, &stop, Some(&stale_cache)).await {
      Err(error) => assert!(
        error.to_string().contains("changed to a directory"),
        "{error}"
      ),
      Ok(_) => panic!("raw target replaced by directory must refuse boot"),
    }
  }));
  reject(&cfg, &images, &meta_li, "cannot mix");

  // Initialize dual 32 MiB drives and write a live probe object before fault checks.
  fs::remove_dir(&images[1]).unwrap();
  make_zero(&images[1]);
  let probe_key = ObjKey::parse("ul1_49/probe").unwrap();
  let probe_val = b"ul1_49-raw-ok";
  let cache = RawDevCache::preload(&cfg.node.nvme_li);
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (store, handles) = boot_node_obj_with_cache(&cfg, roles, 0, &stop, Some(&cache))
      .await
      .expect("init clean dual 32 MiB images");
    store
      .expect("obj store")
      .put(&probe_key, probe_val, PutCond::if_absent())
      .await
      .expect("put probe before fault checks");
    stop.trigger();
    drop(handles);
  }));

  // Bound rejections preserve all disk bytes and catalogs before clean reopen readback.
  let img0_clean = fs::read(&images[0]).unwrap();
  let img1_clean = fs::read(&images[1]).unwrap();
  let saved_li = [dir.join("saved-0"), dir.join("saved-1")];
  fs::rename(&meta_li[0], &saved_li[0]).unwrap();
  fs::rename(&meta_li[1], &saved_li[1]).unwrap();
  fs::create_dir_all(&meta_li[0]).unwrap();
  fs::create_dir_all(&meta_li[1]).unwrap();
  reject(&cfg, &images, &meta_li, "missing catalog binding");

  fs::remove_dir(&meta_li[0]).unwrap();
  fs::remove_dir(&meta_li[1]).unwrap();
  fs::rename(&saved_li[1], &meta_li[0]).unwrap();
  fs::rename(&saved_li[0], &meta_li[1]).unwrap();
  reject(
    &cfg,
    &images,
    &meta_li,
    "raw group path differs from bound catalog",
  );

  fs::rename(&meta_li[0], &saved_li[1]).unwrap();
  fs::rename(&meta_li[1], &meta_li[0]).unwrap();
  fs::rename(&saved_li[1], &meta_li[1]).unwrap();
  write_dirty(&images[0], SUPERBLOCK_SLOT_OFFSETS[1], &[0x5E; 4096]);
  reject(&cfg, &images, &meta_li, "offline superblock repair");

  fs::write(&images[0], &img1_clean).unwrap();
  reject(&cfg, &images, &meta_li, "cluster UUID mismatch");

  let mut wrong_vol = img0_clean.clone();
  let mut foreign_sb =
    Superblock::decode_slot(&wrong_vol[SUPERBLOCK_SLOT_OFFSETS[0] as usize..], 0).unwrap();
  foreign_sb.vol_uuid[0] ^= 1;
  for (slot_idx, &slot_off) in SUPERBLOCK_SLOT_OFFSETS.iter().enumerate() {
    let off = slot_off as usize;
    wrong_vol[off..off + 256].copy_from_slice(&foreign_sb.to_bytes_for_copy(slot_idx as u16));
  }
  fs::write(&images[0], &wrong_vol).unwrap();
  reject(&cfg, &images, &meta_li, "volume UUID mismatch");
  fs::write(&images[0], &img0_clean).unwrap();
  let reopen_cache = RawDevCache::preload(&cfg.node.nvme_li);
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (store, handles) = boot_node_obj_with_cache(&cfg, roles, 0, &stop, Some(&reopen_cache))
      .await
      .expect("reopen clean dual 32 MiB images after counterexamples");
    let got = store
      .expect("obj store")
      .get(&probe_key)
      .await
      .expect("readback probe object");
    assert_eq!(got.data, probe_val);
    stop.trigger();
    drop(handles);
  }));

  // Unauthorized blank volume: prepare_new, CLI raw-init target, and direct RawBlockVol open.
  let unauth = dir.join("unauth");
  fs::create_dir_all(&unauth).unwrap();
  let blank_imgs = [unauth.join("u0.img"), unauth.join("u1.img")];
  let blank_metas = [unauth.join("obj-core-0"), unauth.join("obj-core-0-d1")];
  make_zero(&blank_imgs[0]);
  make_zero(&blank_imgs[1]);
  rt.block_on(Box::pin(async {
    assert!(
      PreparedRawVolumes::prepare_new(
        [0x11; 16],
        [
          (
            DiskCfg::new(&blank_metas[0]),
            blank_imgs[0].clone(),
            1,
            RAW_BYTES
          ),
          (
            DiskCfg::new(&blank_metas[1]),
            blank_imgs[1].clone(),
            2,
            RAW_BYTES
          ),
        ],
      )
      .await
      .is_err()
    );
    let raw_vol = RawBlockVol::open(&blank_imgs[0]).await.unwrap();
    let res =
      DiskObjStore::open_with_vol_and_seg(DiskCfg::new(&blank_metas[0]), raw_vol, 64 * 1024).await;
    assert!(res.is_err());
  }));
  let file_cfg = FileCfg {
    data_dir: Some(unauth.display().to_string()),
    worker_core_cnt: Some(1),
    role_li: Some(vec!["obj".into()]),
    node: Some(NodeFileCfg {
      nvme_li: Some(
        blank_imgs
          .iter()
          .map(|path| NvmeFileCfg {
            path: path.display().to_string(),
            ..Default::default()
          })
          .collect(),
      ),
      ..Default::default()
    }),
    ..Default::default()
  };
  let matches = configure_cmd(Command::new("anydbd"))
    .try_get_matches_from([
      "anydbd",
      "--pg-enabled",
      "false",
      "--roles",
      "obj",
      "--init-raw-cluster",
      "0102030405060708090a0b0c0d0e0f10",
      "--init-raw-device",
      "259:0:33554432",
      "--init-raw-device",
      "259:1:33554432",
    ])
    .unwrap();
  #[cfg(target_os = "linux")]
  {
    let unauth_cfg = build_cfg(&matches, file_cfg).expect("raw-init cli builds on linux");
    reject(&unauth_cfg, &blank_imgs, &blank_metas, "raw");
  }
  #[cfg(not(target_os = "linux"))]
  {
    match build_cfg(&matches, file_cfg) {
      Err(err) => assert!(err.to_string().contains("Linux block devices"), "{err}"),
      Ok(_) => panic!("raw-init cli must fail outside linux"),
    }
  }
  for idx in 0..2 {
    assert!(!blank_metas[idx].exists());
    let bytes = fs::read(&blank_imgs[idx]).unwrap();
    assert_eq!(bytes.len() as u64, RAW_BYTES);
    assert!(bytes.iter().all(|&b| b == 0));
  }
  fs::remove_dir_all(&dir).unwrap();
}

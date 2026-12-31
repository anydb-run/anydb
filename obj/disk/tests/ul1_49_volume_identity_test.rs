//! UL1_49 raw volume identity prechecks: reject unclaimed, dirty, duplicate, and
//! unauthorized targets with zero disk writes and preserve authorized recovery.

use std::{
  collections::BTreeMap,
  env,
  error::Error,
  fmt::Display,
  fs::{self, File, OpenOptions},
  io::{Seek, SeekFrom, Write},
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_DIR, DiskCfg, DiskObjStore, PreparedRawVolumes,
  seg_proto::{SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_OFFSETS},
  vol::RawBlockVol,
};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};

const RAW_BYTES: u64 = 32 * 1024 * 1024;
const MARK_OFFSET: u64 = 524_288;
const SEG_BYTES: u64 = 64 * 1024;
static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn temp_root(tag: &str) -> Result<CleanDir, Box<dyn Error>> {
  let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
  let stamp = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |dur| dur.as_nanos());
  let root = env::temp_dir().join(format!(
    "anydb-ul1-49-{tag}-{}-{stamp}-{seq}",
    process::id()
  ));
  if root.exists() {
    return Err(format!("temp root exists: {}", root.display()).into());
  }
  fs::create_dir_all(&root)?;
  Ok(CleanDir(root))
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

fn targets(metas: &[PathBuf; 2], images: &[PathBuf; 2]) -> [(DiskCfg, PathBuf); 2] {
  [
    (DiskCfg::new(&metas[0]), images[0].clone()),
    (DiskCfg::new(&metas[1]), images[1].clone()),
  ]
}

#[hio::test]
async fn ul1_49_dirty_marker_at_524288_with_missing_drive_is_rejected_without_writes()
-> Result<(), Box<dyn Error>> {
  assert_eq!(MARK_OFFSET, SUPERBLOCK_GUARD_SIZE as u64);
  let root = temp_root("dirty-missing")?;
  let images = [root.0.join("a.img"), root.0.join("b.img")];
  let metas = [root.0.join("meta-a"), root.0.join("meta-b")];
  make_zero_image(&images[0])?;
  write_at(&images[0], MARK_OFFSET, &[0xA5])?;

  let before = snapshot_tree(&root.0)?;
  let res = PreparedRawVolumes::prepare(targets(&metas, &images))
    .await
    .map(|_| ());
  require_err(res, "prepare dirty marker missing drive", "")?;
  assert_untouched(
    "dirty marker missing drive",
    &before,
    &snapshot_tree(&root.0)?,
  )?;

  let res = DiskObjStore::open_raw(DiskCfg::new(&metas[0]), &images[0]).await;
  require_err(res, "open_raw dirty marker", "nonzero raw image data")?;
  assert_untouched("dirty marker open_raw", &before, &snapshot_tree(&root.0)?)?;

  make_zero_image(&images[1])?;
  let before = snapshot_tree(&root.0)?;
  let res = match PreparedRawVolumes::prepare(targets(&metas, &images)).await {
    Ok(prepared) => prepared.open().await.map(|_| ()),
    Err(err) => Err(err),
  };
  require_err(
    res,
    "prepare open dirty marker pair",
    "nonzero raw image data",
  )?;
  assert_untouched("dirty marker pair", &before, &snapshot_tree(&root.0)?)?;
  Ok(())
}

#[hio::test]
async fn ul1_49_initialized_volume_with_empty_catalog_dirs_is_not_claimed()
-> Result<(), Box<dyn Error>> {
  let root = temp_root("claimed")?;
  let images = [root.0.join("a.img"), root.0.join("b.img")];
  let metas = [root.0.join("meta-a"), root.0.join("meta-b")];
  for image in &images {
    make_zero_image(image)?;
  }
  let key = ObjKey::parse("ul1-49/initialized")?;
  let stores = PreparedRawVolumes::prepare(targets(&metas, &images))
    .await?
    .open()
    .await?;
  for (idx, store) in stores.iter().enumerate() {
    store
      .put(&key, &[idx as u8 + 1], PutCond::if_absent())
      .await?;
  }
  drop(stores);

  let saved = [root.0.join("saved-a"), root.0.join("saved-b")];
  fs::rename(&metas[0], &saved[0])?;
  fs::rename(&metas[1], &saved[1])?;
  fs::create_dir(&metas[0])?;
  fs::create_dir(&metas[1])?;
  let before = snapshot_tree(&root.0)?;
  let res = PreparedRawVolumes::prepare(targets(&metas, &images))
    .await
    .map(|_| ());
  require_err(
    res,
    "prepare initialized empty dirs",
    "missing catalog binding",
  )?;
  assert_untouched("initialized empty dirs", &before, &snapshot_tree(&root.0)?)?;

  let res = DiskObjStore::open_raw(DiskCfg::new(&metas[0]), &images[0]).await;
  require_err(
    res,
    "open_raw initialized empty dir",
    "missing catalog binding",
  )?;
  assert_untouched(
    "initialized empty dir open_raw",
    &before,
    &snapshot_tree(&root.0)?,
  )?;

  fs::remove_dir(&metas[0])?;
  fs::remove_dir(&metas[1])?;
  fs::rename(&saved[0], &metas[0])?;
  fs::rename(&saved[1], &metas[1])?;
  let reopened = PreparedRawVolumes::prepare(targets(&metas, &images))
    .await?
    .open()
    .await?;
  for (idx, store) in reopened.iter().enumerate() {
    let got = store.get(&key).await?;
    assert_eq!(got.data, vec![idx as u8 + 1]);
  }
  Ok(())
}

#[hio::test]
async fn ul1_49_mismatched_binding_and_corrupt_replica_refuse_without_repair()
-> Result<(), Box<dyn Error>> {
  let root = temp_root("mismatch")?;
  let images = [root.0.join("a.img"), root.0.join("b.img")];
  let metas = [root.0.join("meta-a"), root.0.join("meta-b")];
  for image in &images {
    make_zero_image(image)?;
  }
  let stores = PreparedRawVolumes::prepare(targets(&metas, &images))
    .await?
    .open()
    .await?;
  for (idx, store) in stores.iter().enumerate() {
    let key = ObjKey::parse(&format!("ul1-49/v{idx}"))?;
    store.put(&key, b"bound", PutCond::if_absent()).await?;
  }
  drop(stores);

  let bind0 = metas[0].join(CATALOG_DIR).join("vol_bind.bin");
  let bind1 = metas[1].join(CATALOG_DIR).join("vol_bind.bin");
  fs::copy(&bind1, &bind0)?;
  write_at(&images[0], SUPERBLOCK_SLOT_OFFSETS[1], &[0x5E; 4096])?;

  let before = snapshot_tree(&root.0)?;
  let res = PreparedRawVolumes::prepare(targets(&metas, &images))
    .await
    .map(|_| ());
  require_err(res, "prepare mismatched binding", "raw group path differs")?;
  assert_untouched(
    "mismatched binding corrupt replica",
    &before,
    &snapshot_tree(&root.0)?,
  )?;

  let res = DiskObjStore::open_raw(DiskCfg::new(&metas[0]), &images[0]).await;
  require_err(
    res,
    "open_raw mismatched binding corrupt replica",
    "mismatch",
  )?;
  assert_untouched(
    "mismatched binding corrupt replica open_raw",
    &before,
    &snapshot_tree(&root.0)?,
  )?;
  Ok(())
}

#[hio::test]
async fn ul1_49_duplicate_device_and_missing_mount_preserve_every_target()
-> Result<(), Box<dyn Error>> {
  let root = temp_root("duplicate")?;
  let images = [root.0.join("a.img"), root.0.join("b.img")];
  let metas = [root.0.join("meta-a"), root.0.join("meta-b")];
  make_zero_image(&images[0])?;
  fs::hard_link(&images[0], &images[1])?;
  let before = snapshot_tree(&root.0)?;
  let res = PreparedRawVolumes::prepare(targets(&metas, &images))
    .await
    .map(|_| ());
  require_err(res, "prepare duplicate device", "duplicate")?;
  assert_untouched("duplicate device", &before, &snapshot_tree(&root.0)?)?;

  fs::remove_file(&images[1])?;
  let before = snapshot_tree(&root.0)?;
  let res = PreparedRawVolumes::prepare(targets(&metas, &images))
    .await
    .map(|_| ());
  require_err(res, "prepare missing mount", "")?;
  assert_untouched("missing mount", &before, &snapshot_tree(&root.0)?)?;
  Ok(())
}

#[hio::test]
async fn ul1_49_unauthorized_blank_images_refuse_initialization_without_writes()
-> Result<(), Box<dyn Error>> {
  let root = temp_root("unauthorized")?;
  let images = [root.0.join("a.img"), root.0.join("b.img")];
  let metas = [root.0.join("meta-a"), root.0.join("meta-b")];
  for image in &images {
    make_zero_image(image)?;
  }

  let before = snapshot_tree(&root.0)?;
  let res = PreparedRawVolumes::prepare_new(
    [0x11; 16],
    [
      (DiskCfg::new(&metas[0]), images[0].clone(), 1, RAW_BYTES),
      (DiskCfg::new(&metas[1]), images[1].clone(), 2, RAW_BYTES),
    ],
  )
  .await
  .map(|_| ());
  require_err(res, "prepare_new regular images", "")?;
  assert_untouched(
    "unauthorized prepare_new",
    &before,
    &snapshot_tree(&root.0)?,
  )?;

  let raw = RawBlockVol::open(&images[0]).await?;
  let res = DiskObjStore::open_with_vol_and_seg(DiskCfg::new(&metas[0]), raw, SEG_BYTES).await;
  require_err(res, "direct blank open", "initialization refused")?;
  assert_untouched(
    "unauthorized direct open",
    &before,
    &snapshot_tree(&root.0)?,
  )?;
  assert!(!metas[0].exists());
  assert!(!metas[1].exists());
  Ok(())
}

#[hio::test]
async fn ul1_49_authorized_blank_images_initialize_and_reopen_same_identity()
-> Result<(), Box<dyn Error>> {
  let root = temp_root("positive")?;
  let images = [root.0.join("a.img"), root.0.join("b.img")];
  let metas = [root.0.join("meta-a"), root.0.join("meta-b")];
  for image in &images {
    make_zero_image(image)?;
  }
  let key = ObjKey::parse("ul1-49/recover")?;
  let stores = PreparedRawVolumes::prepare(targets(&metas, &images))
    .await?
    .open()
    .await?;
  let mut identities = Vec::new();
  for (idx, store) in stores.iter().enumerate() {
    assert!(store.formatted_here());
    identities.push((store.cluster_uuid(), store.vol_uuid()));
    store
      .put(&key, &[0x30 + idx as u8], PutCond::if_absent())
      .await?;
  }
  drop(stores);

  let binds = [
    fs::read(metas[0].join(CATALOG_DIR).join("vol_bind.bin"))?,
    fs::read(metas[1].join(CATALOG_DIR).join("vol_bind.bin"))?,
  ];
  let reopened = PreparedRawVolumes::prepare(targets(&metas, &images))
    .await?
    .open()
    .await?;
  for (idx, store) in reopened.iter().enumerate() {
    assert!(!store.formatted_here());
    assert_eq!((store.cluster_uuid(), store.vol_uuid()), identities[idx]);
    let got = store.get(&key).await?;
    assert_eq!(got.data, vec![0x30 + idx as u8]);
  }
  drop(reopened);
  assert_eq!(
    fs::read(metas[0].join(CATALOG_DIR).join("vol_bind.bin"))?,
    binds[0]
  );
  assert_eq!(
    fs::read(metas[1].join(CATALOG_DIR).join("vol_bind.bin"))?,
    binds[1]
  );
  Ok(())
}

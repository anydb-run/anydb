//! Regression tests for LR2_38 D10: offline raw volume superblock and WAL tail repair.

use std::{
  env,
  error::Error,
  fs::{self, File, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_WAL_FILE, DiskCfg, PreparedRawVolumes, repair_raw_offline,
  seg_proto::{SUPERBLOCK_SLOT_COUNT, SUPERBLOCK_SLOT_OFFSETS, Superblock},
};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};

type TestResult = Result<(), Box<dyn Error>>;

const RAW_BYTES: u64 = 20 * 1024 * 1024;
const TORN_WAL_PREFIX: &[u8] = b"CWAL\x04\x00";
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
    "anydb-lr2-38-d10-{tag}-{}-{stamp}-{seq}",
    process::id()
  ));
  if root.exists() {
    return Err(format!("temp root exists: {}", root.display()).into());
  }
  fs::create_dir_all(&root)?;
  Ok(CleanDir(root))
}

fn create_image_pair(root: &Path) -> Result<[(DiskCfg, PathBuf); 2], Box<dyn Error>> {
  let targets = [
    (DiskCfg::new(root.join("a")), root.join("a.img")),
    (DiskCfg::new(root.join("b")), root.join("b.img")),
  ];
  for (_, path) in &targets {
    let file = File::create(path)?;
    file.set_len(RAW_BYTES)?;
    file.sync_all()?;
  }
  Ok(targets)
}

async fn init_pair(
  targets: [(DiskCfg, PathBuf); 2],
  key: &ObjKey,
) -> Result<Vec<[u8; 16]>, Box<dyn Error>> {
  let stores = PreparedRawVolumes::prepare(targets).await?.open().await?;
  let mut ids = Vec::with_capacity(stores.len());
  for (idx, store) in stores.iter().enumerate() {
    store
      .put(key, &[idx as u8 + 10], PutCond::if_absent())
      .await?;
    ids.push(store.vol_uuid());
  }
  drop(stores);
  Ok(ids)
}

fn corrupt_sb_slots(path: &Path, slots: &[usize]) -> Result<(), Box<dyn Error>> {
  let mut image = fs::read(path)?;
  for &slot in slots {
    let off = SUPERBLOCK_SLOT_OFFSETS[slot] as usize;
    image[off] ^= 1;
  }
  fs::write(path, image)?;
  Ok(())
}

fn assert_all_slots_clean(path: &Path, expected_vol_uuid: [u8; 16]) -> TestResult {
  let image = fs::read(path)?;
  let mut seq = None;
  let mut checksum = None;
  for (idx, &slot_off) in SUPERBLOCK_SLOT_OFFSETS.iter().enumerate() {
    let start = slot_off as usize;
    let sb = Superblock::decode_slot(&image[start..start + 256], idx as u16)?;
    assert_eq!(sb.vol_uuid, expected_vol_uuid);
    if let Some(prev_seq) = seq {
      assert_eq!(sb.seq.get(), prev_seq);
    } else {
      seq = Some(sb.seq.get());
    }
    if let Some(prev_sum) = checksum {
      assert_eq!(sb.checksum, prev_sum);
    } else {
      checksum = Some(sb.checksum);
    }
  }
  assert_eq!(SUPERBLOCK_SLOT_COUNT, 4);
  Ok(())
}

#[hio::test]
async fn offline_repair_restores_2_of_4_superblock_and_truncates_torn_wal() -> TestResult {
  let root = temp_root("recover")?;
  let targets = create_image_pair(&root.0)?;
  let key = ObjKey::parse("lr2-38/d10-value")?;
  let ids = init_pair(targets.clone(), &key).await?;

  // Corrupt 2 of 4 superblock slots on drive 1 while keeping slots 0 and 1 intact.
  corrupt_sb_slots(&targets[1].1, &[2, 3])?;
  let degraded_image = fs::read(&targets[1].1)?;

  // Append a partial torn WAL header to drive 1's catalog WAL.
  let wal_path = targets[1].0.root.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
  let original_wal_len = fs::metadata(&wal_path)?.len();
  {
    let mut wal = OpenOptions::new().append(true).open(&wal_path)?;
    wal.write_all(TORN_WAL_PREFIX)?;
    wal.sync_all()?;
  }
  let torn_wal_bytes = fs::read(&wal_path)?;
  assert_eq!(
    torn_wal_bytes.len() as u64,
    original_wal_len + TORN_WAL_PREFIX.len() as u64
  );

  // UL1_49 contract: read-only prepare must still refuse and leave files untouched.
  assert!(PreparedRawVolumes::prepare(targets.clone()).await.is_err());
  assert_eq!(fs::read(&targets[1].1)?, degraded_image);
  assert_eq!(fs::read(&wal_path)?, torn_wal_bytes);

  // Offline repair restores all 4/4 superblock slots and truncates only the torn tail.
  let report = repair_raw_offline(targets.clone()).await?;
  assert_eq!(report.sb_repaired, 2);
  assert_eq!(report.wal_truncated_bytes, TORN_WAL_PREFIX.len() as u64);
  assert_eq!(report.volumes.len(), 2);
  assert_eq!(report.volumes[0].sb_repaired_slots, 0);
  assert_eq!(report.volumes[0].wal_truncated_bytes, 0);
  assert_eq!(report.volumes[1].sb_repaired_slots, 2);
  assert_eq!(
    report.volumes[1].wal_truncated_bytes,
    TORN_WAL_PREFIX.len() as u64
  );
  assert_all_slots_clean(&targets[1].1, ids[1])?;
  assert_eq!(fs::metadata(&wal_path)?.len(), original_wal_len);

  // Repeated offline repair is an idempotent no-op.
  let second = repair_raw_offline(targets.clone()).await?;
  assert_eq!(second.sb_repaired, 0);
  assert_eq!(second.wal_truncated_bytes, 0);

  // Normal prepare/open now succeeds and preserves all persisted objects.
  let stores = PreparedRawVolumes::prepare(targets).await?.open().await?;
  for (idx, store) in stores.iter().enumerate() {
    assert_eq!(store.vol_uuid(), ids[idx]);
    assert_eq!(store.get(&key).await?.data, [idx as u8 + 10]);
  }
  Ok(())
}

#[hio::test]
async fn offline_repair_refuses_below_quorum_superblocks_without_writes() -> TestResult {
  let root = temp_root("no-quorum")?;
  let targets = create_image_pair(&root.0)?;
  let key = ObjKey::parse("lr2-38/d10-no-quorum")?;
  let _ids = init_pair(targets.clone(), &key).await?;

  // Corrupt 3 of 4 superblock slots on drive 1 so no quorum remains.
  corrupt_sb_slots(&targets[1].1, &[1, 2, 3])?;

  // Also append torn bytes to drive 0's WAL to prove preflight fails before any write.
  let wal0 = targets[0].0.root.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
  let wal1 = targets[1].0.root.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
  {
    let mut wal = OpenOptions::new().append(true).open(&wal0)?;
    wal.write_all(TORN_WAL_PREFIX)?;
    wal.sync_all()?;
  }

  let before_img0 = fs::read(&targets[0].1)?;
  let before_img1 = fs::read(&targets[1].1)?;
  let before_wal0 = fs::read(&wal0)?;
  let before_wal1 = fs::read(&wal1)?;

  assert!(repair_raw_offline(targets.clone()).await.is_err());

  assert_eq!(fs::read(&targets[0].1)?, before_img0);
  assert_eq!(fs::read(&targets[1].1)?, before_img1);
  assert_eq!(fs::read(&wal0)?, before_wal0);
  assert_eq!(fs::read(&wal1)?, before_wal1);
  Ok(())
}

#[hio::test]
async fn offline_repair_refuses_identity_mismatch_without_writes() -> TestResult {
  let root = temp_root("identity-mismatch")?;
  let targets = create_image_pair(&root.0)?;
  let key = ObjKey::parse("lr2-38/d10-identity")?;
  let _ids = init_pair(targets.clone(), &key).await?;

  // Swap device paths against bound catalogs (UL1_49 mismatch).
  let swapped = [
    (targets[0].0.clone(), targets[1].1.clone()),
    (targets[1].0.clone(), targets[0].1.clone()),
  ];
  corrupt_sb_slots(&targets[0].1, &[2])?;
  let before_img0 = fs::read(&targets[0].1)?;
  let before_img1 = fs::read(&targets[1].1)?;

  assert!(repair_raw_offline(swapped).await.is_err());

  assert_eq!(fs::read(&targets[0].1)?, before_img0);
  assert_eq!(fs::read(&targets[1].1)?, before_img1);
  Ok(())
}

#[hio::test]
async fn offline_repair_refuses_blank_unbound_volume_without_writes() -> TestResult {
  let root = temp_root("unbound")?;
  let img_path = root.0.join("blank.img");
  let meta_root = root.0.join("meta");
  let file = File::create(&img_path)?;
  file.set_len(RAW_BYTES)?;
  file.sync_all()?;

  assert!(
    repair_raw_offline([(DiskCfg::new(&meta_root), img_path.clone())])
      .await
      .is_err()
  );
  assert!(!meta_root.exists());
  assert_eq!(fs::metadata(&img_path)?.len(), RAW_BYTES);
  Ok(())
}

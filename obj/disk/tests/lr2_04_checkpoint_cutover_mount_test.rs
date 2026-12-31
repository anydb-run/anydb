//! Regression tests for LR2_04: unconditional `checkpoint_lsn` skip boundary on mount.
//!
//! Covers crash windows where the manifest advanced ahead of the witness tuple or WAL
//! cutover so already-checkpointed WAL frames are neither re-applied nor left untruncated.

use core::error::Error;
use std::{
  env::temp_dir,
  fs,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{CATALOG_DIR, CATALOG_WAL_FILE, DiskCfg, DiskObjStore, SyncPolicy};
use anydb_spi_obj::{ChecksumAlg, ObjKey, ObjStore, PutCond};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-lr2-04-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn synced_cfg(root: PathBuf) -> DiskCfg {
  DiskCfg {
    root,
    block_byte: 4096,
    sync_policy: SyncPolicy::SyncData,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

struct SavedWitnessAndWal {
  wal: Vec<u8>,
  wit0: Option<Vec<u8>>,
  wit1: Option<Vec<u8>>,
}

fn save_witness_and_wal(root: &Path) -> Result<SavedWitnessAndWal, Box<dyn Error>> {
  let cat = root.join(CATALOG_DIR);
  let wal = fs::read(cat.join(CATALOG_WAL_FILE))?;
  let read_opt = |name: &str| -> Result<Option<Vec<u8>>, Box<dyn Error>> {
    let p = cat.join(name);
    if p.exists() {
      Ok(Some(fs::read(p)?))
    } else {
      Ok(None)
    }
  };
  Ok(SavedWitnessAndWal {
    wal,
    wit0: read_opt("catalog.wit.0")?,
    wit1: read_opt("catalog.wit.1")?,
  })
}

fn restore_witness_and_wal(root: &Path, snap: &SavedWitnessAndWal) -> TestResult {
  let cat = root.join(CATALOG_DIR);
  fs::write(cat.join(CATALOG_WAL_FILE), &snap.wal)?;
  for (name, data) in [("catalog.wit.0", &snap.wit0), ("catalog.wit.1", &snap.wit1)] {
    let p = cat.join(name);
    match data {
      Some(bytes) => fs::write(p, bytes)?,
      None => {
        let _ = fs::remove_file(p);
      }
    }
  }
  Ok(())
}

fn wal_len(root: &Path) -> Result<u64, Box<dyn Error>> {
  Ok(fs::metadata(root.join(CATALOG_DIR).join(CATALOG_WAL_FILE))?.len())
}

#[test]
fn lr2_04_stale_nonzero_witness_skips_checkpointed_records() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("stale-nonzero"));
    let cfg = synced_cfg(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k1 = ObjKey::parse("lr2_04/k1")?;
    let k2 = ObjKey::parse("lr2_04/k2")?;
    let k3 = ObjKey::parse("lr2_04/k3")?;
    let k4 = ObjKey::parse("lr2_04/k4")?;

    store.put(&k1, b"v1", PutCond::if_absent()).await?;
    store.put(&k2, b"v2", PutCond::if_absent()).await?;
    store.put(&k3, b"v3", PutCond::if_absent()).await?;
    let snap = save_witness_and_wal(&dir.0)?;
    assert!(!snap.wal.is_empty());

    // Advance manifest checkpoint_lsn past k1..k3, then simulate crash leaving old wit+wal.
    store.checkpoint_catalog().await?;
    drop(store);
    restore_witness_and_wal(&dir.0, &snap)?;

    let reopened = DiskObjStore::open(cfg.clone()).await?;
    assert_eq!(reopened.get(&k1).await?.data, b"v1");
    assert_eq!(reopened.get(&k2).await?.data, b"v2");
    assert_eq!(reopened.get(&k3).await?.data, b"v3");
    reopened.put(&k4, b"v4", PutCond::if_absent()).await?;
    reopened.checkpoint_catalog().await?;
    drop(reopened);

    let final_store = DiskObjStore::open(cfg).await?;
    assert_eq!(final_store.get(&k1).await?.data, b"v1");
    assert_eq!(final_store.get(&k4).await?.data, b"v4");
    Ok(())
  }))
}

#[test]
fn lr2_04_zero_witness_truncates_wal_up_to_manifest_checkpoint_lsn() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("zero-wit-special"));
    let cfg = synced_cfg(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k1 = ObjKey::parse("lr2_04/z1")?;
    let k2 = ObjKey::parse("lr2_04/z2")?;
    let k3 = ObjKey::parse("lr2_04/z3")?;

    store.put(&k1, b"one", PutCond::if_absent()).await?;
    store.checkpoint_catalog().await?;
    let wit_cp1 = save_witness_and_wal(&dir.0)?;

    // Append records past checkpoint 1 (so max_wal_lsn > w[2]), snapshot that WAL.
    store.put(&k2, b"two", PutCond::if_absent()).await?;
    let wal_before_cp2 = save_witness_and_wal(&dir.0)?;
    assert!(!wal_before_cp2.wal.is_empty());

    // Checkpoint 2 advances manifest checkpoint_lsn past k2, then restore wit_cp1 + old WAL.
    store.checkpoint_catalog().await?;
    drop(store);
    restore_witness_and_wal(
      &dir.0,
      &SavedWitnessAndWal {
        wal: wal_before_cp2.wal,
        wit0: wit_cp1.wit0,
        wit1: wit_cp1.wit1,
      },
    )?;

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(
      wal_len(&dir.0)?,
      0,
      "mount special branch must truncate WAL when max_wal_lsn <= checkpoint_lsn"
    );
    assert_eq!(reopened.get(&k1).await?.data, b"one");
    assert_eq!(reopened.get(&k2).await?.data, b"two");
    reopened.put(&k3, b"three", PutCond::if_absent()).await?;
    assert_eq!(reopened.get(&k3).await?.data, b"three");
    Ok(())
  }))
}

#[test]
fn lr2_04_deleted_key_not_resurrected_by_stale_wal_below_checkpoint_lsn() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("no-resurrect"));
    let cfg = synced_cfg(dir.0.clone());
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k1 = ObjKey::parse("lr2_04/del")?;

    store.put(&k1, b"ephemeral", PutCond::if_absent()).await?;
    let wal_with_put = save_witness_and_wal(&dir.0)?;

    store.checkpoint_catalog().await?;
    let wit_cp1 = save_witness_and_wal(&dir.0)?;

    store.delete(&k1, Default::default()).await?;
    store.checkpoint_catalog().await?;
    drop(store);

    // Replay with wit_cp1 (wal_len = 0, old checkpoint_lsn) and WAL containing the old put.
    restore_witness_and_wal(
      &dir.0,
      &SavedWitnessAndWal {
        wal: wal_with_put.wal,
        wit0: wit_cp1.wit0,
        wit1: wit_cp1.wit1,
      },
    )?;

    let reopened = DiskObjStore::open(cfg).await?;
    assert!(
      reopened.catalog_entry(&k1).await?.is_none(),
      "stale WAL put below manifest checkpoint_lsn must not resurrect deleted key"
    );
    assert_eq!(wal_len(&dir.0)?, 0);
    Ok(())
  }))
}

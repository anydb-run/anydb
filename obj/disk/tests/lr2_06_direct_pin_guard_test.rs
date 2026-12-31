//! Regression tests for LR2_06: direct-transfer handles keep segment pins alive until drop.

use core::error::Error;
use std::{
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{DirectBypassReason, DirectTransferPlan, DiskCfg, DiskObjStore};
use anydb_spi_obj::{CodecKind, DirectTransferProbe, ObjKey, ObjStore, ObjStreamStore, PutCond};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn temp_root() -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-lr2-06-disk-{}-{nanos}", process::id()))
}

#[test]
fn lr2_06_direct_plan_and_probe_hold_seg_pin_until_drop() -> TestResult {
  let dir = CleanDir(temp_root());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(DiskCfg::new(dir.0.clone())).await?;
    let raw_key = ObjKey::parse("lr2_06/raw")?;
    let raw_data: Vec<u8> = (0..(96 * 1024))
      .map(|i| ((i * 29 + 5) & 0xff) as u8)
      .collect();
    store
      .put(
        &raw_key,
        &raw_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;

    let lz4_key = ObjKey::parse("lr2_06/lz4")?;
    store
      .put(
        &lz4_key,
        &vec![b'Z'; 64 * 1024],
        PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
      )
      .await?;

    let empty_key = ObjKey::parse("lr2_06/empty")?;
    store
      .put(
        &empty_key,
        b"",
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;

    assert_eq!(store.pin_table().pin_count(0, 0), 0);

    // plan_direct_transfer keeps SegPinGuard alive inside DirectTransferPlan::Direct.
    let plan = store.plan_direct_transfer(&raw_key, None).await?;
    assert!(matches!(plan, DirectTransferPlan::Direct { .. }));
    assert_eq!(store.pin_table().pin_count(0, 0), 1);
    let plan_clone = plan.clone();
    assert_eq!(store.pin_table().pin_count(0, 0), 2);
    drop(plan_clone);
    assert_eq!(store.pin_table().pin_count(0, 0), 1);
    drop(plan);
    assert_eq!(store.pin_table().pin_count(0, 0), 0);

    // probe_direct_transfer keeps SegPinGuard alive inside PinnedDirectFile until last clone drops.
    let DirectTransferProbe::Direct { file, len, .. } =
      store.probe_direct_transfer(&raw_key, None).await?
    else {
      return Err("expected Direct probe for Raw object".into());
    };
    assert_eq!(len, raw_data.len() as u64);
    assert_eq!(store.pin_table().pin_count(0, 0), 1);
    let file_clone = file.clone();
    assert_eq!(store.pin_table().pin_count(0, 0), 1);
    drop(file);
    assert_eq!(store.pin_table().pin_count(0, 0), 1);
    drop(file_clone);
    assert_eq!(store.pin_table().pin_count(0, 0), 0);

    // Bypass paths release the pin immediately.
    assert!(matches!(
      store.probe_direct_transfer(&lz4_key, None).await?,
      DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::CompressedCodec(CodecKind::Lz4Fast),
        ..
      }
    ));
    assert_eq!(store.pin_table().pin_count(0, 0), 0);

    assert!(matches!(
      store.probe_direct_transfer(&empty_key, None).await?,
      DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::EmptyRange,
        ..
      }
    ));
    assert_eq!(store.pin_table().pin_count(0, 0), 0);

    Ok(())
  }))
}

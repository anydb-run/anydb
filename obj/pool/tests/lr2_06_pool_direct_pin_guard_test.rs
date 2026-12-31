//! Regression tests for LR2_06: pool direct-transfer probes hold both extent and segment pins.

use core::{error::Error, future::Future};
use std::{
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, single_drive_profile,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, DirectBypassReason, DirectTransferProbe, ListPage, ListPageReq, ObjData,
  ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq,
  StreamPutInit,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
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
  temp_dir().join(format!("anydb-lr2-06-pool-{}-{nanos}", process::id()))
}

#[derive(Clone)]
struct RcDiskDrive {
  inner: Rc<DiskObjStore>,
}

impl ObjStore for RcDiskDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for RcDiskDrive {
  type PinnedFile = <DiskObjStore as ObjStreamStore>::PinnedFile;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    self.inner.probe_direct_transfer(key, range).await
  }
}

#[test]
fn lr2_06_pool_probe_holds_extent_and_seg_pins_until_drop() -> TestResult {
  let dir = CleanDir(temp_root());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let disk = Rc::new(DiskObjStore::open(DiskCfg::new(dir.0.join("disk"))).await?);
    let drive = RcDiskDrive {
      inner: Rc::clone(&disk),
    };
    let cfg = vec![PoolCfg::new(
      PoolId(10),
      single_drive_profile(4096),
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: vec![DriveSpec::new("d0", drive)],
      }],
    )];
    let cluster = PoolCluster::open(MemObjStore::new(), ClusterCfg::default(), cfg).await?;

    let raw_key = ObjKey::parse("lr2_06/raw-96k")?;
    let raw_data: Vec<u8> = (0..(96 * 1024))
      .map(|i| ((i * 19 + 7) & 0xff) as u8)
      .collect();
    cluster
      .put_ec(
        &raw_key,
        &raw_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;

    let lz4_key = ObjKey::parse("lr2_06/lz4-64k")?;
    cluster
      .put_ec(
        &lz4_key,
        &vec![b'A'; 64 * 1024],
        PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
      )
      .await?;

    let empty_key = ObjKey::parse("lr2_06/empty")?;
    cluster
      .put_ec(
        &empty_key,
        b"",
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;

    assert_eq!(cluster.active_extent_pin_cnt(), 0);
    assert_eq!(disk.pin_table().pin_count(0, 0), 0);

    // Both ExtentPinGuard and SegPinGuard stay held until the last clone of `file` drops.
    let DirectTransferProbe::Direct {
      file, len, bitrot, ..
    } = cluster.probe_direct_transfer_drive(&raw_key, None).await?
    else {
      return Err("expected Direct probe for 96 KiB Raw object".into());
    };
    assert!(bitrot.is_none());
    assert_eq!(len, raw_data.len() as u64);
    assert_eq!(cluster.active_extent_pin_cnt(), 1);
    assert_eq!(disk.pin_table().pin_count(0, 0), 1);

    let file_clone = file.clone();
    assert_eq!(cluster.active_extent_pin_cnt(), 1);
    assert_eq!(disk.pin_table().pin_count(0, 0), 1);
    drop(file);
    assert_eq!(cluster.active_extent_pin_cnt(), 1);
    assert_eq!(disk.pin_table().pin_count(0, 0), 1);
    drop(file_clone);
    assert_eq!(cluster.active_extent_pin_cnt(), 0);
    assert_eq!(disk.pin_table().pin_count(0, 0), 0);

    // Bypass paths release both guards immediately.
    assert!(matches!(
      cluster.probe_direct_transfer_drive(&lz4_key, None).await?,
      DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::CompressedCodec(CodecKind::Lz4Fast),
        ..
      }
    ));
    assert_eq!(cluster.active_extent_pin_cnt(), 0);
    assert_eq!(disk.pin_table().pin_count(0, 0), 0);

    assert!(matches!(
      cluster
        .probe_direct_transfer_drive(&empty_key, None)
        .await?,
      DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::EmptyRange,
        ..
      }
    ));
    assert_eq!(cluster.active_extent_pin_cnt(), 0);
    assert_eq!(disk.pin_table().pin_count(0, 0), 0);

    Ok(())
  }))
}

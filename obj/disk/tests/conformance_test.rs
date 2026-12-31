use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::conformance::{
  verify_obj_store, verify_obj_stream_store, verify_small_obj_limit,
};
use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy};
use anydb_spi_obj::ChecksumAlg;
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  env::temp_dir().join(format!(
    "anydb-obj-disk-conf-{tag}-{}-{nanos}",
    process::id()
  ))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn disk_store_passes_obj_store_conformance() {
  let dir = CleanDir(temp_root("default"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(DiskCfg::new(dir.0.clone()))
      .await
      .unwrap();
    verify_obj_store(&store).await.unwrap();
    verify_small_obj_limit(&store).await.unwrap();
    verify_obj_stream_store(&store).await.unwrap();
  }));
}

#[test]
fn disk_store_small_block_sync_all_passes_conformance() {
  let dir = CleanDir(temp_root("sync"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4,
      sync_policy: SyncPolicy::SyncAll,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open(cfg).await.unwrap();
    verify_obj_store(&store).await.unwrap();
    verify_small_obj_limit(&store).await.unwrap();
    verify_obj_stream_store(&store).await.unwrap();
  }));
}

#[test]
fn mem_vs_disk_differential_boundary_probe() {
  use anydb_mock_obj::MemObjStore;
  use anydb_spi_obj::{
    MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq,
  };
  use anydb_spi_type::Epoch;

  let dir = CleanDir(temp_root("diff-probe"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mem = MemObjStore::new();
    let disk = DiskObjStore::open(DiskCfg::new(dir.0.clone())).await.unwrap();

    // 1. Exact MAX_SMALL_OBJ_BYTE (4 MiB) put + get + head parity, and +1 rejection parity.
    let k_max = ObjKey::parse("diff/max_small").unwrap();
    let max_payload = vec![0xA5_u8; MAX_SMALL_OBJ_BYTE];
    let m_meta = mem.put(&k_max, &max_payload, PutCond::overwrite()).await.unwrap();
    let d_meta = disk.put(&k_max, &max_payload, PutCond::overwrite()).await.unwrap();
    assert_eq!(m_meta.size_byte, MAX_SMALL_OBJ_BYTE as u64);
    assert_eq!(d_meta.size_byte, MAX_SMALL_OBJ_BYTE as u64);
    assert_eq!(m_meta.checksum, d_meta.checksum);
    assert_eq!(mem.get(&k_max).await.unwrap().data.len(), MAX_SMALL_OBJ_BYTE);
    assert_eq!(disk.get(&k_max).await.unwrap().data.len(), MAX_SMALL_OBJ_BYTE);

    let k_over = ObjKey::parse("diff/over_small").unwrap();
    let over_payload = vec![0x5A_u8; MAX_SMALL_OBJ_BYTE + 1];
    assert!(matches!(
      mem.put(&k_over, &over_payload, PutCond::overwrite()).await,
      Err(ObjErr::PayloadTooLarge { limit: MAX_SMALL_OBJ_BYTE, actual }) if actual == MAX_SMALL_OBJ_BYTE + 1
    ));
    assert!(matches!(
      disk.put(&k_over, &over_payload, PutCond::overwrite()).await,
      Err(ObjErr::PayloadTooLarge { limit: MAX_SMALL_OBJ_BYTE, actual }) if actual == MAX_SMALL_OBJ_BYTE + 1
    ));

    // 2. Empty object (0-byte) put, head, get, get_stream, and range_read parity.
    let k_empty = ObjKey::parse("diff/empty").unwrap();
    let m_em = mem.put(&k_empty, b"", PutCond::overwrite()).await.unwrap();
    let d_em = disk.put(&k_empty, b"", PutCond::overwrite()).await.unwrap();
    assert_eq!(m_em.size_byte, 0);
    assert_eq!(d_em.size_byte, 0);
    assert_eq!(m_em.checksum, d_em.checksum);
    assert_eq!(mem.head(&k_empty).await.unwrap().size_byte, 0);
    assert_eq!(disk.head(&k_empty).await.unwrap().size_byte, 0);
    assert!(mem.get(&k_empty).await.unwrap().data.is_empty());
    assert!(disk.get(&k_empty).await.unwrap().data.is_empty());

    let mut m_chunks = 0_usize;
    let m_stream_bytes = mem
      .get_stream(StreamGetReq::new(k_empty.clone()), |_| {
        m_chunks += 1;
        async { Ok(()) }
      })
      .await
      .unwrap();
    let mut d_chunks = 0_usize;
    let d_stream_bytes = disk
      .get_stream(StreamGetReq::new(k_empty.clone()), |_| {
        d_chunks += 1;
        async { Ok(()) }
      })
      .await
      .unwrap();
    assert_eq!((m_stream_bytes, m_chunks), (0, 0));
    assert_eq!((d_stream_bytes, d_chunks), (0, 0));

    // Range read on empty object: both len=0 and len=1 return InvalidRange.
    for spec in [RangeSpec { off: 0, len: 0 }, RangeSpec { off: 0, len: 1 }] {
      assert!(matches!(mem.range_read(&k_empty, spec).await, Err(ObjErr::InvalidRange)));
      assert!(matches!(disk.range_read(&k_empty, spec).await, Err(ObjErr::InvalidRange)));
    }

    // 3. range_read error precedence: NotFound > InvalidRange (including u64::MAX overflow).
    let k_missing = ObjKey::parse("diff/missing").unwrap();
    for spec in [
      RangeSpec { off: 0, len: 0 },
      RangeSpec { off: u64::MAX, len: u32::MAX },
    ] {
      assert!(matches!(mem.range_read(&k_missing, spec).await, Err(ObjErr::NotFound)));
      assert!(matches!(disk.range_read(&k_missing, spec).await, Err(ObjErr::NotFound)));
    }
    for spec in [
      RangeSpec { off: u64::MAX, len: 1 },
      RangeSpec { off: 0, len: 0 },
    ] {
      assert!(matches!(mem.range_read(&k_max, spec).await, Err(ObjErr::InvalidRange)));
      assert!(matches!(disk.range_read(&k_max, spec).await, Err(ObjErr::InvalidRange)));
    }

    // 4. fence_epoch(0) parity: rejected on unfenced scope, while PutCond::fence(_, Epoch(0)) succeeds.
    assert!(matches!(
      mem.fence_epoch("diff-scope", Epoch(0)).await,
      Err(ObjErr::StaleEpoch { expected, actual }) if expected == Epoch(1) && actual == Epoch(0)
    ));
    assert!(matches!(
      disk.fence_epoch("diff-scope", Epoch(0)).await,
      Err(ObjErr::StaleEpoch { expected, actual }) if expected == Epoch(1) && actual == Epoch(0)
    ));
    let k_f0 = ObjKey::parse("diff/fence0").unwrap();
    assert_eq!(
      mem.put(&k_f0, b"ok", PutCond::fence("diff-scope", Epoch(0))).await.unwrap().epoch,
      Epoch(0)
    );
    assert_eq!(
      disk.put(&k_f0, b"ok", PutCond::fence("diff-scope", Epoch(0))).await.unwrap().epoch,
      Epoch(0)
    );
  }));
}

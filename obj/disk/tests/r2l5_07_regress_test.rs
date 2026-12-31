//! R2L5_07 regression tests: ranged `get_stream` checksum check on `<= 128 KiB` `Raw`
//! objects, cached-FD flush and multi-chunk `DirSegVol::discard`, and explicit propagation of
//! superblock I/O errors during `probe_dir_seg_bytes`.

use std::{
  cell::RefCell,
  env::temp_dir,
  fs::{self, Permissions},
  os::unix::fs::PermissionsExt,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  DiskCfg, DiskObjStore, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE, vol::DirSegVol,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, RangeSpec,
  StreamGetReq, VolStore,
};

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-r2l5-07-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir {
  path: PathBuf,
  chmod_restore: Option<PathBuf>,
}

impl CleanDir {
  fn new(path: PathBuf) -> Self {
    Self {
      path,
      chmod_restore: None,
    }
  }
}

impl Drop for CleanDir {
  fn drop(&mut self) {
    if let Some(p) = &self.chmod_restore {
      let _ = fs::set_permissions(p, Permissions::from_mode(0o644));
    }
    let _ = fs::remove_dir_all(&self.path);
  }
}

#[hio::test]
async fn r2l5_07_small_raw_ranged_get_stream_catches_bitflip() {
  let dir = CleanDir::new(temp_root("raw-stream-flip"));
  let seg_bytes = 4 * 1024 * 1024_u64;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096).unwrap();
  let cfg = DiskCfg {
    root: dir.path.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  let store = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), seg_bytes)
    .await
    .unwrap();

  // 32 KiB <= 128 KiB: Raw entry uses whole-record + entry checksum without block trailer.
  let payload: Vec<u8> = (0..32 * 1024)
    .map(|i| ((i * 41 + 7) & 0xff) as u8)
    .collect();
  let key = ObjKey::parse("r2l5_07/raw-32k").unwrap();
  store
    .put(
      &key,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();

  let ok_buf: Rc<RefCell<Vec<u8>>> = Rc::new(RefCell::new(Vec::new()));
  let req_ok = StreamGetReq {
    key: key.clone(),
    range: Some(RangeSpec { off: 0, len: 1024 }),
    chunk_byte: 4096,
    max_inflight: 4,
  };
  let read_len = store
    .get_stream(req_ok, |chunk| {
      let out = Rc::clone(&ok_buf);
      async move {
        out.borrow_mut().extend_from_slice(&chunk);
        Ok(())
      }
    })
    .await
    .unwrap();
  assert_eq!(read_len, 1024);
  assert_eq!(*ok_buf.borrow(), payload[..1024]);

  // Flip 1 bit outside [0..1024) inside the 32 KiB payload.
  let entry = store.catalog_entry(&key).await.unwrap().unwrap();
  let payload_abs = SUPERBLOCK_GUARD_SIZE as u64
    + (entry.vol_id - 1) * seg_bytes
    + entry.offset
    + 32
    + u64::from(entry.key_len);
  let flip_abs = payload_abs + 20 * 1024 + 17;
  let page_off = (flip_abs / 4096) * 4096;
  let mut page = vec![0_u8; 4096];
  mem.read_at(page_off, &mut page).await.unwrap();
  page[(flip_abs - page_off) as usize] ^= 0x04;
  mem.write_at(page_off, &page).await.unwrap();

  let bad_buf: Rc<RefCell<Vec<u8>>> = Rc::new(RefCell::new(Vec::new()));
  let req_bad = StreamGetReq {
    key,
    range: Some(RangeSpec { off: 0, len: 1024 }),
    chunk_byte: 4096,
    max_inflight: 4,
  };
  let err = store
    .get_stream(req_bad, |chunk| {
      let out = Rc::clone(&bad_buf);
      async move {
        out.borrow_mut().extend_from_slice(&chunk);
        Ok(())
      }
    })
    .await
    .unwrap_err();
  assert!(
    matches!(err, ObjErr::Corrupt { .. }),
    "expected ObjErr::Corrupt after bitflip, got {err:?}"
  );
  assert!(bad_buf.borrow().is_empty());
}

#[hio::test]
async fn r2l5_07_dir_seg_vol_cached_flush_and_multi_64k_discard() {
  let dir = CleanDir::new(temp_root("dir-flush-discard"));
  let seg_bytes = 256 * 1024;
  let vol = DirSegVol::open(&dir.path, 4096, seg_bytes, seg_bytes * 4)
    .await
    .unwrap();

  let pattern = vec![0xAA_u8; seg_bytes as usize];
  assert_eq!(vol.write_at(0, &pattern).await.unwrap(), seg_bytes as usize);
  assert_eq!(vol.file_open_cnt(), 1);
  vol.flush().await.unwrap();
  assert_eq!(vol.file_open_cnt(), 1);

  vol.discard(32 * 1024, 160 * 1024).await.unwrap();

  let mut check = vec![0_u8; seg_bytes as usize];
  assert_eq!(
    vol.read_at(0, &mut check).await.unwrap(),
    seg_bytes as usize
  );
  assert!(check[..32 * 1024].iter().all(|&b| b == 0xAA));
  assert!(check[32 * 1024..192 * 1024].iter().all(|&b| b == 0));
  assert!(check[192 * 1024..].iter().all(|&b| b == 0xAA));
}

#[hio::test]
async fn r2l5_07_probe_dir_seg_bytes_propagates_permission_denied() {
  let mut dir = CleanDir::new(temp_root("perm-denied"));
  let cfg = DiskCfg {
    root: dir.path.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  {
    let store = DiskObjStore::open(cfg.clone()).await.unwrap();
    let key = ObjKey::parse("r2l5_07/perm").unwrap();
    store
      .put(&key, b"payload", PutCond::if_absent())
      .await
      .unwrap();
  }

  let seg0 = dir.path.join("segments").join("seg_000000.dat");
  fs::set_permissions(&seg0, Permissions::from_mode(0o000)).unwrap();
  dir.chmod_restore = Some(seg0.clone());

  let perm_err_kind = fs::File::open(&seg0).err().map(|e| e.kind());
  let res = DiskObjStore::open(cfg).await;
  match perm_err_kind {
    Some(want_kind) => match res {
      Err(ObjErr::Io(io_err)) => assert_eq!(io_err.kind(), want_kind),
      Ok(_) => panic!("expected DiskObjStore::open to propagate permission error"),
      Err(other) => panic!("expected ObjErr::Io({want_kind:?}), got {other:?}"),
    },
    // Running as root bypasses `0o000`, so the open must succeed cleanly.
    None => assert!(res.is_ok(), "root open failed: {:?}", res.err()),
  }
}

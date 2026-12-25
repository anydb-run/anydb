//! O06 acceptance tests: bounded-memory `ObjStreamStore` stripe/chunk streaming,
//! zero parity reads on healthy paths, degraded data-only recovery, and range parity.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, PoolId, SetId};

#[derive(Clone)]
struct SpyDrive {
  inner: MemObjStore,
  put_keys: Rc<RefCell<Vec<String>>>,
  get_keys: Rc<RefCell<Vec<String>>>,
  range_keys: Rc<RefCell<Vec<String>>>,
  online: Rc<Cell<bool>>,
}

impl SpyDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      put_keys: Rc::new(RefCell::new(Vec::new())),
      get_keys: Rc::new(RefCell::new(Vec::new())),
      range_keys: Rc::new(RefCell::new(Vec::new())),
      online: Rc::new(Cell::new(true)),
    }
  }

  fn clear_logs(&self) {
    self.put_keys.borrow_mut().clear();
    self.get_keys.borrow_mut().clear();
    self.range_keys.borrow_mut().clear();
  }
}

impl ObjStore for SpyDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if !self.online.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    self.put_keys.borrow_mut().push(key.as_str().to_owned());
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if !self.online.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    self.get_keys.borrow_mut().push(key.as_str().to_owned());
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if !self.online.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    self.range_keys.borrow_mut().push(key.as_str().to_owned());
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

type SpyClusterParts = (PoolCluster<SpyDrive, SpyDrive>, Vec<SpyDrive>, SpyDrive);

fn make_spy_cluster() -> SpyClusterParts {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let drives: Vec<SpyDrive> = (0..6).map(|_| SpyDrive::new()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("o06-d{i}"), d.clone()))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  let meta = SpyDrive::new();
  let cluster = PoolCluster::with_meta_store(meta.clone(), ClusterCfg::default());
  let ticket = cluster.preflight_expand(cfg).unwrap();
  cluster.commit_expand(ticket).unwrap();
  (cluster, drives, meta)
}

fn make_cluster() -> (PoolCluster<SpyDrive, MemObjStore>, Vec<SpyDrive>) {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let drives: Vec<SpyDrive> = (0..6).map(|_| SpyDrive::new()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("o06-d{i}"), d.clone()))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  let cluster = PoolCluster::with_meta_store(MemObjStore::new(), ClusterCfg::default());
  let ticket = cluster.preflight_expand(cfg).unwrap();
  cluster.commit_expand(ticket).unwrap();
  (cluster, drives)
}

#[hio::test]
async fn o06_stream_writes_incrementally_and_healthy_reads_skip_parity() {
  let (cluster, drives) = make_cluster();
  // 2.5 logical chunks => forces 3 chunks streamed incrementally without full buffering.
  let total_len = DEFAULT_HOT_CHUNK_BYTE * 2 + 64 * 1024;
  let payload: Vec<u8> = (0..total_len).map(|i| ((i * 13 + 7) % 251) as u8).collect();

  let key = ObjKey::parse("o06/stream-big").unwrap();
  let chunk_step = 128 * 1024_usize;
  let mut cursor = 0_usize;
  let saw_early_flush = Rc::new(Cell::new(false));
  let saw_early_ref = Rc::clone(&saw_early_flush);
  let d0 = drives[0].clone();

  let mut init = StreamPutInit::new(key.clone(), PutCond::if_absent().with_codec(CodecKind::Raw));
  init.chunk_byte = chunk_step;
  init.checksum_alg = ChecksumAlg::Crc32c;

  let meta = cluster
    .put_stream(init, || {
      let next_slice = if cursor >= payload.len() {
        None
      } else {
        let end = (cursor + chunk_step).min(payload.len());
        let piece = payload[cursor..end].to_vec();
        cursor = end;
        if cursor > DEFAULT_HOT_CHUNK_BYTE + chunk_step && !d0.put_keys.borrow().is_empty() {
          saw_early_ref.set(true);
        }
        Some(piece)
      };
      async move { Ok(next_slice) }
    })
    .await
    .unwrap();
  assert_eq!(meta.size_byte, total_len as u64);
  assert!(
    saw_early_flush.get(),
    "put_stream must flush first chunk shards before stream reaches EOF"
  );

  // Healthy full get_stream: zero reads against parity drives (d4, d5).
  for d in &drives {
    d.clear_logs();
  }
  let mut out = Vec::with_capacity(total_len);
  let got_len = cluster
    .get_stream(StreamGetReq::new(key.clone()), |chunk| {
      out.extend_from_slice(&chunk);
      async { Ok(()) }
    })
    .await
    .unwrap();
  assert_eq!(got_len, total_len as u64);
  assert_eq!(out, payload);
  assert!(
    drives[4].get_keys.borrow().is_empty() && drives[5].get_keys.borrow().is_empty(),
    "healthy get_stream must read 0 parity shards"
  );

  // Healthy raw single-chunk range stream also skips parity drives and matches byte-for-byte.
  let small_key = ObjKey::parse("o06/raw-small").unwrap();
  let small_payload: Vec<u8> = (0..16_384).map(|i| (i % 199) as u8).collect();
  cluster
    .put(&small_key, &small_payload, PutCond::if_absent())
    .await
    .unwrap();
  for d in &drives {
    d.clear_logs();
  }
  let range = RangeSpec {
    off: 333,
    len: 5000,
  };
  let mut range_out = Vec::new();
  let mut req = StreamGetReq::new(small_key.clone());
  req.range = Some(range);
  req.chunk_byte = 1024;
  let r_len = cluster
    .get_stream(req, |chunk| {
      range_out.extend_from_slice(&chunk);
      async { Ok(()) }
    })
    .await
    .unwrap();
  assert_eq!(r_len, 5000);
  assert_eq!(range_out, small_payload[333..5333]);
  assert!(drives[4].range_keys.borrow().is_empty());
  assert!(drives[5].range_keys.borrow().is_empty());

  // Degraded get_stream and range_read with 2 data drives offline still reconstruct cleanly.
  drives[0].online.set(false);
  drives[2].online.set(false);
  let mut degraded_out = Vec::new();
  cluster
    .get_stream(StreamGetReq::new(key.clone()), |chunk| {
      degraded_out.extend_from_slice(&chunk);
      async { Ok(()) }
    })
    .await
    .unwrap();
  assert_eq!(degraded_out, payload);

  let degraded_range = cluster.range_read(&small_key, range).await.unwrap();
  assert_eq!(degraded_range, small_payload[333..5333]);
}

#[hio::test]
async fn o06_stream_error_leaves_zero_committed_metadata() {
  let (cluster, _) = make_cluster();
  let key = ObjKey::parse("o06/abort").unwrap();
  let mut init = StreamPutInit::new(key.clone(), PutCond::if_absent());
  init.chunk_byte = 4096;
  let mut step = 0_u8;
  let res = cluster
    .put_stream(init, || {
      step += 1;
      async move {
        if step == 1 {
          Ok(Some(vec![0xab; 1024]))
        } else {
          Err(ObjErr::Cancelled)
        }
      }
    })
    .await;
  assert!(matches!(res, Err(ObjErr::Cancelled)));
  assert!(matches!(cluster.head(&key).await, Err(ObjErr::NotFound)));
}

#[hio::test]
async fn os1_02_raw_range_get_stream_reads_metadata_only_once() {
  let (cluster, _drives, meta) = make_spy_cluster();
  let key = ObjKey::parse("os1_02/meta-once").unwrap();
  let total_len = DEFAULT_HOT_CHUNK_BYTE * 3;
  let payload: Vec<u8> = (0..total_len).map(|i| (i * 19 % 251) as u8).collect();
  cluster
    .put(
      &key,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  meta.clear_logs();

  let mut out = Vec::with_capacity(total_len);
  let mut req = StreamGetReq::new(key);
  req.range = Some(RangeSpec {
    off: 0,
    len: total_len as u32,
  });
  req.chunk_byte = DEFAULT_HOT_CHUNK_BYTE / 2;
  let got = cluster
    .get_stream(req, |chunk| {
      out.extend_from_slice(&chunk);
      async { Ok(()) }
    })
    .await
    .unwrap();

  assert_eq!(got, total_len as u64);
  assert_eq!(out, payload);
  assert_eq!(
    meta.get_keys.borrow().len(),
    1,
    "Raw range get_stream must resolve object metadata once instead of per window"
  );
}

#[hio::test]
async fn os1_02_raw_range_get_stream_pins_version_against_concurrent_overwrite() {
  let (cluster, _drives, meta) = make_spy_cluster();
  let key = ObjKey::parse("os1_02/pin-ver").unwrap();
  let total_len = DEFAULT_HOT_CHUNK_BYTE * 3;
  let v1 = vec![0x11_u8; total_len];
  let v2 = vec![0x22_u8; total_len];

  cluster
    .put(&key, &v1, PutCond::if_absent().with_codec(CodecKind::Raw))
    .await
    .unwrap();
  meta.clear_logs();

  let mut out = Vec::with_capacity(total_len);
  let overwrote = Rc::new(Cell::new(false));
  let mut req = StreamGetReq::new(key.clone());
  req.range = Some(RangeSpec {
    off: 0,
    len: total_len as u32,
  });
  req.chunk_byte = DEFAULT_HOT_CHUNK_BYTE;

  let cluster_ref = &cluster;
  let key_ref = &key;
  let v2_ref = &v2;
  let meta_ref = &meta;
  let overwrote_ref = Rc::clone(&overwrote);
  let got = cluster
    .get_stream(req, |chunk| {
      out.extend_from_slice(&chunk);
      let did_overwrite = overwrote_ref.replace(true);
      async move {
        if !did_overwrite {
          cluster_ref
            .put(
              key_ref,
              v2_ref,
              PutCond::overwrite().with_codec(CodecKind::Raw),
            )
            .await?;
          meta_ref.clear_logs();
        }
        Ok(())
      }
    })
    .await
    .unwrap();

  assert_eq!(got, total_len as u64);
  assert_eq!(
    meta.get_keys.borrow().len(),
    0,
    "pinned get_stream must not re-query metadata after concurrent overwrite"
  );
  assert_eq!(out, v1, "streamed windows must not tear across overwrite");
}

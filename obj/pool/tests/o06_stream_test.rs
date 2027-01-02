//! O06 acceptance tests: bounded-memory `ObjStreamStore` stripe/chunk streaming,
//! zero parity reads on healthy paths, degraded data-only recovery, and range parity.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, ExtentKeyCodec, PoolCfg,
  PoolCluster,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use ihash::hash64;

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

type SpyClusterParts = (PoolCluster<SpyDrive, SpyDrive>, Vec<SpyDrive>, SpyDrive);

async fn make_spy_cluster() -> SpyClusterParts {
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
  cluster.commit_expand_persisted(ticket).await.unwrap();
  (cluster, drives, meta)
}

async fn make_cluster() -> (PoolCluster<SpyDrive, MemObjStore>, Vec<SpyDrive>) {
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
  cluster.commit_expand_persisted(ticket).await.unwrap();
  (cluster, drives)
}

#[hio::test]
async fn o06_stream_writes_incrementally_and_healthy_reads_skip_parity() {
  let (cluster, drives) = make_cluster().await;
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
  let (cluster, _) = make_cluster().await;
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
  let (cluster, _drives, meta) = make_spy_cluster().await;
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
  let (cluster, _drives, meta) = make_spy_cluster().await;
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

#[hio::test]
async fn o06_zq1_02_put_stream_flushes_stripes_before_eof_and_cancels_cleanly() {
  let (cluster, drives, meta) = make_spy_cluster().await;
  let key = ObjKey::parse("o06/zq1-early").unwrap();
  let step_byte = 128 * 1024_usize;
  let total_len = DEFAULT_HOT_CHUNK_BYTE * 2 + 16 * 1024;
  let payload: Vec<u8> = (0..total_len).map(|i| ((i * 7 + 3) % 251) as u8).collect();

  let cursor = Rc::new(Cell::new(0_usize));
  let saw_pre_eof_flush = Rc::new(Cell::new(false));
  let max_unflushed = Rc::new(Cell::new(0_usize));
  let flushed_cnt = Rc::new(Cell::new(0_usize));

  let mut init = StreamPutInit::new(key.clone(), PutCond::if_absent().with_codec(CodecKind::Raw));
  init.chunk_byte = step_byte;
  init.checksum_alg = ChecksumAlg::Crc32c;

  let c_ref = Rc::clone(&cursor);
  let flush_ref = Rc::clone(&saw_pre_eof_flush);
  let buf_ref = Rc::clone(&max_unflushed);
  let fcnt_ref = Rc::clone(&flushed_cnt);
  let d0 = drives[0].clone();
  let meta_ref = meta.clone();
  let payload_ref = &payload;

  let res_meta = cluster
    .put_stream(init, || {
      let cur = c_ref.get();
      let d0 = d0.clone();
      let meta_ref = meta_ref.clone();
      let flush_ref = Rc::clone(&flush_ref);
      let buf_ref = Rc::clone(&buf_ref);
      let fcnt_ref = Rc::clone(&fcnt_ref);
      let next_piece = if cur >= payload_ref.len() {
        None
      } else {
        let end = (cur + step_byte).min(payload_ref.len());
        c_ref.set(end);
        Some(payload_ref[cur..end].to_vec())
      };
      async move {
        let early_hash = hash64(b"o06/zq1-early");
        let shards = d0
          .put_keys
          .borrow()
          .iter()
          .filter(|k| {
            ExtentKeyCodec::decode_shard_key(k.as_str())
              .is_some_and(|(ext, ..)| ext.obj_hash == early_hash)
          })
          .count();
        if shards > fcnt_ref.get() {
          fcnt_ref.set(shards);
        }
        let unflushed = cur.saturating_sub(shards * DEFAULT_HOT_CHUNK_BYTE);
        if unflushed > buf_ref.get() {
          buf_ref.set(unflushed);
        }
        if cur == DEFAULT_HOT_CHUNK_BYTE * 2 {
          assert!(
            shards >= 2,
            "first 2 chunks must flush to drive 0 before final tail chunk is supplied"
          );
          assert!(
            !meta_ref
              .put_keys
              .borrow()
              .iter()
              .any(|k| k.contains("o06/zq1-early")),
            "catalog must never publish uncommitted entries before EOF"
          );
          flush_ref.set(true);
        }
        Ok(next_piece)
      }
    })
    .await
    .unwrap();
  assert_eq!(res_meta.size_byte, total_len as u64);
  assert!(saw_pre_eof_flush.get());
  assert!(
    max_unflushed.get() <= DEFAULT_HOT_CHUNK_BYTE,
    "unflushed buffer {} exceeded single chunk window {DEFAULT_HOT_CHUNK_BYTE}",
    max_unflushed.get()
  );

  // Cancelling after chunk 0 already flushed must leave NotFound and reclaim orphaned shards via GC.
  for d in &drives {
    d.clear_logs();
  }
  meta.clear_logs();
  let cancel_key = ObjKey::parse("o06/zq1-cancel").unwrap();
  let mut cancel_init = StreamPutInit::new(
    cancel_key.clone(),
    PutCond::if_absent().with_codec(CodecKind::Raw),
  );
  cancel_init.chunk_byte = step_byte;
  let cancel_cur = Rc::new(Cell::new(0_usize));
  let cc_ref = Rc::clone(&cancel_cur);
  let d0_cancel = drives[0].clone();
  let cancel_res = cluster
    .put_stream(cancel_init, || {
      let cur = cc_ref.get();
      let d0_cancel = d0_cancel.clone();
      cc_ref.set(cur + step_byte);
      async move {
        if cur == DEFAULT_HOT_CHUNK_BYTE {
          let cancel_hash = hash64(b"o06/zq1-cancel");
          let landed = d0_cancel
            .put_keys
            .borrow()
            .iter()
            .filter(|k| {
              ExtentKeyCodec::decode_shard_key(k.as_str())
                .is_some_and(|(ext, ..)| ext.obj_hash == cancel_hash)
            })
            .count();
          assert_eq!(
            landed, 1,
            "chunk 0 must flush to drive 0 before abort triggers"
          );
          return Err(ObjErr::Cancelled);
        }
        Ok(Some(vec![0xCD_u8; step_byte]))
      }
    })
    .await;
  assert!(matches!(cancel_res, Err(ObjErr::Cancelled)));
  assert!(matches!(
    cluster.head(&cancel_key).await,
    Err(ObjErr::NotFound)
  ));
  assert!(
    !meta
      .put_keys
      .borrow()
      .iter()
      .any(|k| !k.starts_with("sys/pool/gc/") && k.contains("o06/zq1-cancel")),
    "cancelled stream must never commit catalog metadata"
  );
  // All chunk 0 shards were written synchronously before cancel, so pass 1 reclaims all shards
  // and deletes the intent directly; pass 2 must find the GC queue empty.
  let gc1 = cluster.run_gc_pass(64).await.unwrap();
  assert_eq!(gc1.reclaimed_intents, 1);
  assert_eq!(gc1.deleted_shards, drives.len());
  assert_eq!(cluster.run_gc_pass(64).await.unwrap().scanned, 0);
}

#[hio::test]
async fn o06_zq1_02_get_stream_cancel_stops_subsequent_chunk_reads() {
  let (cluster, drives) = make_cluster().await;
  let key = ObjKey::parse("o06/zq1-read-cancel").unwrap();
  let total_len = DEFAULT_HOT_CHUNK_BYTE * 3;
  let payload: Vec<u8> = (0..total_len).map(|i| ((i * 11 + 5) % 251) as u8).collect();
  cluster
    .put(
      &key,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();

  for d in &drives {
    d.clear_logs();
  }
  let seen = Rc::new(Cell::new(0_usize));
  let seen_ref = Rc::clone(&seen);
  let mut req = StreamGetReq::new(key.clone());
  req.chunk_byte = DEFAULT_HOT_CHUNK_BYTE / 2;
  let full_res = cluster
    .get_stream(req, |_| {
      let n = seen_ref.get();
      seen_ref.set(n + 1);
      async move {
        if n == 0 {
          Ok(())
        } else {
          Err(ObjErr::Cancelled)
        }
      }
    })
    .await;
  assert!(matches!(full_res, Err(ObjErr::Cancelled)));
  assert_eq!(seen.get(), 2);
  assert_eq!(
    drives[0].get_keys.borrow().len(),
    1,
    "cancelling during chunk 0 must not read chunks 1 or 2 from drive"
  );

  for d in &drives {
    d.clear_logs();
  }
  let mut range_req = StreamGetReq::new(key);
  range_req.range = Some(RangeSpec {
    off: 0,
    len: total_len as u32,
  });
  range_req.chunk_byte = DEFAULT_HOT_CHUNK_BYTE / 2;
  let range_res = cluster
    .get_stream(range_req, |_| async { Err(ObjErr::Cancelled) })
    .await;
  assert!(matches!(range_res, Err(ObjErr::Cancelled)));
  assert_eq!(
    drives[0].range_keys.borrow().len(),
    1,
    "cancelling raw range stream on chunk 0 must read only 1 window"
  );
}

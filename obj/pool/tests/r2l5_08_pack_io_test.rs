//! R2L5_08 regression tests: bounded concurrent needle reads in `compact_packed_volume`,
//! checked `u32` narrowing on single-chunk `orig_len`, and tombstone cleanup error propagation.

use std::{cell::Cell, future::poll_fn, rc::Rc, task::Poll};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, MIN_PACKED_ITEM_BYTES, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use crc32c_simd::crc32c;
use ec_stripe::EcProfile;
use icode::{Decode, Encode};

#[derive(Clone)]
struct ConcurrentTrackDrive {
  inner: MemObjStore,
  in_flight: Rc<Cell<usize>>,
  max_in_flight: Rc<Cell<usize>>,
  yield_on_range: Rc<Cell<bool>>,
}

impl ConcurrentTrackDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      in_flight: Rc::new(Cell::new(0)),
      max_in_flight: Rc::new(Cell::new(0)),
      yield_on_range: Rc::new(Cell::new(false)),
    }
  }
}

#[path = "support/pack_stream.rs"]
mod pack_stream;
pack_stream::impl_pack_stream!(ConcurrentTrackDrive);

impl ObjStore for ConcurrentTrackDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let cur = self.in_flight.get() + 1;
    self.in_flight.set(cur);
    if cur > self.max_in_flight.get() {
      self.max_in_flight.set(cur);
    }
    if self.yield_on_range.get() {
      let mut yielded = false;
      poll_fn(|cx| {
        if yielded {
          Poll::Ready(())
        } else {
          yielded = true;
          cx.waker().wake_by_ref();
          Poll::Pending
        }
      })
      .await;
    }
    let res = self.inner.range_read(key, range).await;
    self.in_flight.set(self.in_flight.get() - 1);
    res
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

#[derive(Clone)]
struct FaultMetaStore {
  inner: MemObjStore,
  fail_delete: Rc<Cell<bool>>,
}

impl FaultMetaStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      fail_delete: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for FaultMetaStore {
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
    if self.fail_delete.get() {
      return Err(ObjErr::Backend("injected meta delete fault".into()));
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Encode, Decode)]
struct WireChunkRow {
  raw_len: u32,
  stored_len: u32,
  stored_crc32c: u32,
  flags: u8,
}

#[derive(Encode, Decode)]
struct WireObjEntry {
  pool_id: u32,
  set_id: u32,
  etag: u64,
  checksum_alg: u8,
  checksum_val: u32,
  epoch: u64,
  chunks: Vec<WireChunkRow>,
  inline_data: Option<Vec<u8>>,
  chunk_tiers: Option<Vec<(u16, u32)>>,
}

struct TestEnv {
  cluster: PoolCluster<ConcurrentTrackDrive, FaultMetaStore>,
  drives: Vec<ConcurrentTrackDrive>,
  meta: FaultMetaStore,
}

async fn make_cluster() -> TestEnv {
  let profile = EcProfile::new(2, 1, 512).unwrap();
  let drives: Vec<ConcurrentTrackDrive> = (0..3).map(|_| ConcurrentTrackDrive::new()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("r2l5-08-d{i}"), d.clone()))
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
  let meta = FaultMetaStore::new();
  let cluster = PoolCluster::with_meta_store(meta.clone(), ClusterCfg::default());
  let ticket = cluster.preflight_expand(cfg).unwrap();
  cluster.commit_expand_persisted(ticket).await.unwrap();
  TestEnv {
    cluster,
    drives,
    meta,
  }
}

#[hio::test]
async fn r2l5_08_compact_packed_volume_64_needles_bounded_concurrent() {
  let TestEnv {
    cluster, drives, ..
  } = make_cluster().await;
  let needle_cnt = 64_u64;
  let needle_len = MIN_PACKED_ITEM_BYTES;
  let items: Vec<(u64, Vec<u8>)> = (0..needle_cnt)
    .map(|idx| {
      let byte = ((idx * 37 + 11) % 251) as u8;
      (1000 + idx, vec![byte; needle_len])
    })
    .collect();
  let item_refs: Vec<(u64, &[u8])> = items.iter().map(|(id, p)| (*id, p.as_slice())).collect();

  let old_pack = ObjKey::parse("pack/r2l5_08_old").unwrap();
  cluster
    .put_ec_packed_batch(&old_pack, 200, &item_refs, PutCond::if_absent())
    .await
    .unwrap();

  let live_ids: Vec<u64> = (0..needle_cnt).map(|idx| 1000 + idx).collect();
  for d in &drives {
    d.in_flight.set(0);
    d.max_in_flight.set(0);
    d.yield_on_range.set(true);
  }

  let new_pack = ObjKey::parse("pack/r2l5_08_new").unwrap();
  let compacted = cluster
    .compact_packed_volume(&old_pack, &new_pack, 202, &live_ids, PutCond::if_absent())
    .await
    .unwrap()
    .unwrap();
  assert!(compacted.size_byte > 0);

  for d in &drives {
    d.yield_on_range.set(false);
  }

  let peak_per_drive_max = drives
    .iter()
    .map(|d| d.max_in_flight.get())
    .max()
    .unwrap_or(0);
  assert!(
    peak_per_drive_max > 1 && peak_per_drive_max <= 16,
    "expected bounded concurrent needle reads in 2..=16, got max_in_flight={peak_per_drive_max}"
  );

  for idx in 0..needle_cnt {
    let byte = ((idx * 37 + 11) % 251) as u8;
    let got = cluster
      .get_ec_packed_needle(&new_pack, 1000 + idx)
      .await
      .unwrap();
    assert_eq!(got.len(), needle_len);
    assert!(got.iter().all(|&b| b == byte));
  }
}

#[hio::test]
async fn r2l5_08_rejects_orig_len_u32_overflow_without_truncation() {
  let TestEnv { cluster, meta, .. } = make_cluster().await;
  let key = ObjKey::parse("r2l5_08/overflow_len").unwrap();
  let payload = vec![0x5a_u8; MIN_PACKED_ITEM_BYTES];
  cluster
    .put_ec(&key, &payload, PutCond::if_absent())
    .await
    .unwrap();

  let meta_key = ObjKey::parse(&format!("sys/pool/obj/{}", key.as_str())).unwrap();
  let raw_entry = meta.get(&meta_key).await.unwrap();
  assert!(raw_entry.data.len() > 112);
  assert_eq!(&raw_entry.data[..4], b"POBJ");
  let ver = u16::from_le_bytes([raw_entry.data[4], raw_entry.data[5]]);
  assert_eq!(ver, 5);

  const OBJ_HEAD_LEN: usize = 112;
  const OBJ_HEAD_CRC_OFF: usize = 108;
  let body = &raw_entry.data[OBJ_HEAD_LEN..];
  let mut entry: WireObjEntry = icode::decode_exact(body).unwrap();
  entry.chunks.clear();
  entry.inline_data = None;
  entry.chunk_tiers = None;
  let encoded_body = icode::encode(&entry);
  let body_len = u32::try_from(encoded_body.len()).unwrap();
  let body_crc = crc32c(&encoded_body);

  let mut patched = Vec::with_capacity(OBJ_HEAD_LEN + encoded_body.len());
  patched.extend_from_slice(&raw_entry.data[..OBJ_HEAD_LEN]);
  // ObjHeadV5: orig_len at offset 24..32, body_len at 88..92, body_crc at 92..96, head_crc at 108..112.
  patched[24..32].copy_from_slice(&(u64::from(u32::MAX) + 1).to_le_bytes());
  patched[88..92].copy_from_slice(&body_len.to_le_bytes());
  patched[92..96].copy_from_slice(&body_crc.to_le_bytes());
  let head_crc = crc32c(&patched[..OBJ_HEAD_CRC_OFF]);
  patched[OBJ_HEAD_CRC_OFF..OBJ_HEAD_LEN].copy_from_slice(&head_crc.to_le_bytes());
  patched.extend_from_slice(&encoded_body);

  meta
    .put(&meta_key, &patched, PutCond::overwrite())
    .await
    .unwrap();

  let err = cluster
    .range_read_ec(&key, RangeSpec { off: 0, len: 1 })
    .await
    .unwrap_err();
  assert!(matches!(
    err,
    PoolErr::Obj(ObjErr::Corrupt {
      expected: u32::MAX,
      actual: 0
    })
  ));
}

#[hio::test]
async fn r2l5_08_tombstone_delete_propagates_meta_delete_error() {
  let TestEnv { cluster, meta, .. } = make_cluster().await;
  let key = ObjKey::parse("r2l5_08/tombstone_err").unwrap();
  let payload = vec![0x33_u8; MIN_PACKED_ITEM_BYTES];
  cluster
    .put_ec(&key, &payload, PutCond::if_absent())
    .await
    .unwrap();

  meta.fail_delete.set(true);
  let first_err = cluster.delete_ec(&key).await.unwrap_err();
  assert!(matches!(first_err, PoolErr::Obj(ObjErr::Backend(_))));

  let second_err = cluster.delete_ec(&key).await.unwrap_err();
  assert!(matches!(second_err, PoolErr::Obj(ObjErr::Backend(_))));

  meta.fail_delete.set(false);
  assert!(!cluster.delete_ec(&key).await.unwrap());
}

#[hio::test]
async fn r2l5_08_rejects_legacy_topo_and_entry_frames() {
  let TestEnv {
    cluster,
    drives,
    meta,
  } = make_cluster().await;
  let key = ObjKey::parse("r2l5_08/legacy_reject").unwrap();
  let payload = vec![0x42_u8; MIN_PACKED_ITEM_BYTES];
  cluster
    .put_ec(&key, &payload, PutCond::if_absent())
    .await
    .unwrap();

  let entry_key = ObjKey::parse(&format!("sys/pool/obj/{}", key.as_str())).unwrap();
  for legacy_ver in [1_u16, 2, 3, 4] {
    let mut legacy_entry = Vec::from(*b"POBJ");
    legacy_entry.extend_from_slice(&legacy_ver.to_le_bytes());
    legacy_entry.extend_from_slice(&[0_u8; 102]);
    let head_crc = crc32c(&legacy_entry[..108]);
    legacy_entry.extend_from_slice(&head_crc.to_le_bytes());
    meta
      .put(&entry_key, &legacy_entry, PutCond::overwrite())
      .await
      .unwrap();

    let err = cluster.get_ec(&key).await.unwrap_err();
    assert!(
      matches!(
        err,
        PoolErr::Obj(ObjErr::Corrupt {
          expected: 5,
          actual
        }) if actual == u32::from(legacy_ver)
      ),
      "legacy POBJ v{legacy_ver} must be rejected, got {err:?}"
    );
  }

  let head_key = ObjKey::parse("sys/pool/topo/head").unwrap();
  for legacy_ver in [1_u16, 2, 3, 4] {
    let mut legacy_topo = Vec::from(*b"PTOP");
    legacy_topo.extend_from_slice(&legacy_ver.to_le_bytes());
    legacy_topo.extend_from_slice(&[0_u8; 18]);
    let crc = crc32c(&legacy_topo);
    legacy_topo.extend_from_slice(&crc.to_le_bytes());
    meta
      .put(&head_key, &legacy_topo, PutCond::overwrite())
      .await
      .unwrap();

    let drive_li = drives
      .iter()
      .enumerate()
      .map(|(i, d)| DriveSpec::new(format!("r2l5-08-d{i}"), d.clone()))
      .collect();
    let cfg = PoolCfg::new(
      PoolId(1),
      EcProfile::new(2, 1, 512).unwrap(),
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li,
      }],
    );
    let open_err = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg])
      .await
      .err()
      .expect("legacy PTOP must be rejected on open");
    assert!(
      matches!(open_err, PoolErr::Obj(ObjErr::Corrupt { .. })),
      "expected Corrupt for legacy PTOP v{legacy_ver}, got {open_err:?}"
    );
  }
}

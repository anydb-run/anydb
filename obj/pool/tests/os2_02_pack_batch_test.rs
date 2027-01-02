//! OS2_02 layer-2 tests: exact pack-needle locator export, 1-hop verified needle
//! reads, sub-range needle reads without full-volume amplification, compaction ref
//! updates, and bounds/corruption rejection.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, ExtentKeyCodec, MAX_PACKED_ITEM_BYTES,
  MIN_PACKED_ITEM_BYTES, PackedNeedleRef, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PackSealResult, PackWriteItem, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use ihash::hash64;

type RangeLog = Rc<RefCell<Vec<(String, RangeSpec)>>>;

#[derive(Clone)]
struct RecordingDrive {
  inner: MemObjStore,
  range_calls: RangeLog,
  range_bytes: Rc<Cell<usize>>,
  get_calls: Rc<RefCell<Vec<String>>>,
}

impl RecordingDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      range_calls: Rc::new(RefCell::new(Vec::new())),
      range_bytes: Rc::new(Cell::new(0)),
      get_calls: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn clear(&self) {
    self.range_calls.borrow_mut().clear();
    self.range_bytes.set(0);
    self.get_calls.borrow_mut().clear();
  }

  async fn raw_get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn raw_put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }
}

#[path = "support/pack_stream.rs"]
mod pack_stream;
pack_stream::impl_pack_stream!(RecordingDrive);

impl ObjStore for RecordingDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_calls.borrow_mut().push(key.as_str().to_owned());
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self
      .range_calls
      .borrow_mut()
      .push((key.as_str().to_owned(), range));
    let bytes = self.inner.range_read(key, range).await?;
    self.range_bytes.set(self.range_bytes.get() + bytes.len());
    Ok(bytes)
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

async fn make_cluster() -> (
  PoolCluster<RecordingDrive, MemObjStore>,
  Vec<RecordingDrive>,
) {
  let profile = EcProfile::new(4, 2, 4096).unwrap();
  let drives: Vec<RecordingDrive> = (0..6).map(|_| RecordingDrive::new()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("os2-d{i}"), d.clone()))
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

fn make_payload(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|i| seed.wrapping_add((i % 251) as u8).wrapping_mul(31))
    .collect()
}

#[hio::test]
async fn os2_02_accumulator_and_batch_export_exact_needle_offsets_and_range_reads() {
  let (cluster, drives) = make_cluster().await;
  let payloads = [
    make_payload(1, MIN_PACKED_ITEM_BYTES + 13),
    make_payload(2, 64 * 1024 + 7),
    make_payload(3, 128 * 1024 - 19),
    make_payload(4, 32 * 1024 + 3),
  ];
  let ids = [11_u64, 22, 33, 44];

  let items: Vec<(u64, &[u8])> = ids
    .iter()
    .zip(&payloads)
    .map(|(&id, payload)| (id, payload.as_slice()))
    .collect();
  let pack_key = ObjKey::parse("os2/pack-700").unwrap();
  let sealed = cluster
    .put_ec_packed_batch_with_refs(&pack_key, 700, &items, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(sealed.pack_id, 700);
  let expected_live: u64 = payloads.iter().map(|p| p.len() as u64).sum();
  assert_eq!(sealed.live_bytes, expected_live);
  assert_eq!(sealed.needles.len(), payloads.len());
  assert_eq!(sealed.needles[0].offset, 0);

  let mut prev_end = 0_u64;
  for (idx, (&nref, payload)) in sealed.needles.iter().zip(&payloads).enumerate() {
    assert_eq!(nref.blob_id, ids[idx]);
    assert_eq!(nref.pack_id, 700);
    assert_eq!(nref.len, payload.len() as u32);
    assert_eq!(nref.offset % 64, 0, "needle offset must remain 64B aligned");
    assert!(nref.offset >= prev_end);
    prev_end = nref.offset + 16 + u64::from(nref.len);
  }

  for d in &drives {
    d.clear();
  }
  // 1-hop read via cached PackedNeedleRef must not issue full-shard GET or extra index reads.
  let got_2 = cluster
    .get_ec_packed_needle_at(&pack_key, sealed.needles[2])
    .await
    .unwrap();
  assert_eq!(got_2, payloads[2]);
  assert_eq!(
    drives
      .iter()
      .map(|d| d.get_calls.borrow().len())
      .sum::<usize>(),
    0
  );
  let direct_range_bytes: usize = drives.iter().map(|d| d.range_bytes.get()).sum();
  assert!(
    direct_range_bytes < sealed.meta.size_byte as usize,
    "1-hop needle read must avoid full-pack read amplification"
  );

  // Sub-range reads via both cached ref and blob_id lookup.
  for d in &drives {
    d.clear();
  }
  let sub = RangeSpec {
    off: 1024 + 5,
    len: 4096 + 17,
  };
  let slice_at = cluster
    .range_read_ec_packed_needle_at(&pack_key, sealed.needles[1], sub)
    .await
    .unwrap();
  assert_eq!(
    slice_at,
    payloads[1][sub.off as usize..sub.off as usize + sub.len as usize]
  );
  let slice_by_id = cluster
    .range_read_ec_packed_needle(&pack_key, ids[1], sub)
    .await
    .unwrap();
  assert_eq!(slice_by_id, slice_at);
  assert_eq!(
    drives
      .iter()
      .map(|d| d.get_calls.borrow().len())
      .sum::<usize>(),
    0
  );

  // Exact tail sub-range succeeds, while tail-crossing requests are rejected with InvalidRange.
  let tail_off = payloads[3].len() as u64 - 500;
  let tail = cluster
    .range_read_ec_packed_needle_at(
      &pack_key,
      sealed.needles[3],
      RangeSpec {
        off: tail_off,
        len: 500,
      },
    )
    .await
    .unwrap();
  assert_eq!(tail, payloads[3][tail_off as usize..]);
  assert!(matches!(
    cluster
      .range_read_ec_packed_needle_at(
        &pack_key,
        sealed.needles[3],
        RangeSpec {
          off: tail_off,
          len: 4096,
        },
      )
      .await,
    Err(PoolErr::Obj(ObjErr::InvalidRange))
  ));

  // Out-of-bounds range is rejected cleanly.
  assert!(matches!(
    cluster
      .range_read_ec_packed_needle_at(
        &pack_key,
        sealed.needles[0],
        RangeSpec {
          off: payloads[0].len() as u64 + 1,
          len: 16,
        },
      )
      .await,
    Err(PoolErr::Obj(ObjErr::InvalidRange))
  ));

  // Absent blob_id with an offset larger than existing needles must report NotFound (not InvalidRange).
  assert!(matches!(
    cluster
      .range_read_ec_packed_needle(
        &pack_key,
        999_999,
        RangeSpec {
          off: MAX_PACKED_ITEM_BYTES as u64,
          len: 64,
        },
      )
      .await,
    Err(PoolErr::Obj(ObjErr::NotFound))
  ));
}

#[hio::test]
async fn os2_02_compact_packed_volume_with_refs_updates_offsets_and_rejects_corruption() {
  let (cluster, drives) = make_cluster().await;
  let n1 = make_payload(10, 24 * 1024);
  let n2 = make_payload(20, 40 * 1024);
  let n3 = make_payload(30, 36 * 1024);
  let old_key = ObjKey::parse("os2/pack-old").unwrap();

  let old_sealed = cluster
    .put_ec_packed_batch_with_refs(
      &old_key,
      800,
      &[(101, &n1), (102, &n2), (103, &n3)],
      PutCond::if_absent(),
    )
    .await
    .unwrap();
  assert_eq!(old_sealed.needles.len(), 3);
  let old_103 = old_sealed.needles[2];

  // Compact retaining 101 and 103; 103 must shift earlier with updated pack_id & offset.
  let new_key = ObjKey::parse("os2/pack-new").unwrap();
  let new_sealed = cluster
    .compact_packed_volume_with_refs(&old_key, &new_key, 801, &[101, 103], PutCond::if_absent())
    .await
    .unwrap()
    .expect("surviving needles must emit new pack");
  assert_eq!(new_sealed.pack_id, 801);
  assert_eq!(new_sealed.live_bytes, (n1.len() + n3.len()) as u64);
  assert_eq!(new_sealed.needles.len(), 2);
  let new_103 = new_sealed.needles[1];
  assert_eq!(new_103.blob_id, 103);
  assert_eq!(new_103.pack_id, 801);
  assert_eq!(new_103.len, n3.len() as u32);
  assert!(new_103.offset < old_103.offset);

  assert_eq!(
    cluster
      .get_ec_packed_needle_at(&new_key, new_103)
      .await
      .unwrap(),
    n3
  );
  assert_eq!(
    cluster
      .range_read_ec_packed_needle_at(
        &new_key,
        new_103,
        RangeSpec {
          off: 512,
          len: 1024
        }
      )
      .await
      .unwrap(),
    n3[512..1536]
  );
  assert!(matches!(
    cluster.get_ec_packed_needle(&old_key, 101).await,
    Err(PoolErr::Obj(ObjErr::NotFound))
  ));

  // Bounds & corrupt-ref checks on get_ec_packed_needle_at.
  assert!(matches!(
    cluster
      .get_ec_packed_needle_at(
        &new_key,
        PackedNeedleRef {
          offset: new_sealed.meta.size_byte,
          ..new_103
        },
      )
      .await,
    Err(PoolErr::Obj(ObjErr::Corrupt { .. }))
  ));
  assert!(matches!(
    cluster
      .get_ec_packed_needle_at(
        &new_key,
        PackedNeedleRef {
          len: new_103.len.saturating_sub(1),
          ..new_103
        },
      )
      .await,
    Err(PoolErr::Obj(ObjErr::Corrupt { .. }))
  ));

  // Corrupt payload on data shard 0 triggers CRC mismatch on 1-hop read & sub-range read.
  let mut corrupted_shard = None;
  let page = drives[0]
    .list_page(&ListPageReq::prefix("", 64))
    .await
    .unwrap();
  let new_hash = hash64(new_key.as_str().as_bytes());
  if let Some(item) = page.item_li.into_iter().find(|m| {
    ExtentKeyCodec::decode_shard_key(m.key.as_str())
      .is_some_and(|(ext, ..)| ext.obj_hash == new_hash)
  }) {
    let mut data = drives[0].raw_get(&item.key).await.unwrap().data;
    if data.len() > 32 {
      data[24] ^= 0xff;
      drives[0]
        .raw_put(&item.key, &data, PutCond::overwrite())
        .await
        .unwrap();
      corrupted_shard = Some(item.key);
    }
  }
  assert!(corrupted_shard.is_some());
  assert!(matches!(
    cluster
      .range_read_ec_packed_needle_at(
        &new_key,
        new_sealed.needles[0],
        RangeSpec { off: 0, len: 64 },
      )
      .await,
    Err(PoolErr::Obj(ObjErr::Corrupt { .. }))
  ));

  // Empty live set compaction retires the pack cleanly without creating an empty pack.
  let dead_key = ObjKey::parse("os2/pack-empty").unwrap();
  assert!(
    cluster
      .compact_packed_volume_with_refs(&new_key, &dead_key, 802, &[], PutCond::if_absent())
      .await
      .unwrap()
      .is_none()
  );
  assert!(matches!(
    cluster.get_ec_packed_needle(&new_key, 101).await,
    Err(PoolErr::Obj(ObjErr::NotFound))
  ));
}

async fn exercise_obj_store_pack_api<S: ObjStore>(store: &S) {
  let p1 = make_payload(11, MIN_PACKED_ITEM_BYTES + 128);
  let p2 = make_payload(22, 64 * 1024);
  let p3 = make_payload(33, MAX_PACKED_ITEM_BYTES);
  let pack_key = ObjKey::parse("os2/spi/pack-1").unwrap();
  let items = [
    PackWriteItem {
      blob_id: 1,
      data: &p1,
    },
    PackWriteItem {
      blob_id: 2,
      data: &p2,
    },
    PackWriteItem {
      blob_id: 3,
      data: &p3,
    },
  ];
  let sealed: PackSealResult = store
    .put_packed_batch(&pack_key, 501, &items, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(sealed.pack_id, 501);
  assert_eq!(sealed.live_bytes, (p1.len() + p2.len() + p3.len()) as u64);
  assert_eq!(sealed.needles.len(), 3);
  assert_eq!(
    store
      .get_packed_needle_at(&pack_key, sealed.needles[0])
      .await
      .unwrap(),
    p1
  );
  assert_eq!(
    store
      .range_read_packed_needle_at(
        &pack_key,
        sealed.needles[2],
        RangeSpec { off: 100, len: 512 }
      )
      .await
      .unwrap(),
    p3[100..612].to_vec()
  );

  let compact_key = ObjKey::parse("os2/spi/pack-2").unwrap();
  let compacted = store
    .compact_packed_volume(&pack_key, &compact_key, 502, &[1, 3], PutCond::if_absent())
    .await
    .unwrap()
    .expect("live needles remain");
  assert_eq!(compacted.pack_id, 502);
  assert_eq!(compacted.needles.len(), 2);
  assert_eq!(
    store
      .get_packed_needle_at(&compact_key, compacted.needles[1])
      .await
      .unwrap(),
    p3
  );
  assert!(matches!(
    store
      .get_packed_needle_at(&pack_key, sealed.needles[0])
      .await,
    Err(ObjErr::NotFound)
  ));

  let empty_key = ObjKey::parse("os2/spi/pack-empty").unwrap();
  assert!(
    store
      .compact_packed_volume(&compact_key, &empty_key, 503, &[], PutCond::if_absent())
      .await
      .unwrap()
      .is_none()
  );
}

#[hio::test]
async fn os2_02_obj_store_trait_pack_works_without_stream_store() {
  // 1+2 pool over plain MemObjStore (which does not implement ObjStreamStore).
  let profile = EcProfile::new(1, 2, 4096).unwrap();
  let drives: Vec<MemObjStore> = (0..3).map(|_| MemObjStore::new()).collect();
  let drive_li = drives
    .into_iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("unary-d{i}"), d))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(2),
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

  exercise_obj_store_pack_api(&cluster).await;

  // Verify > 4 MiB shard boundary chunks cleanly across unary `put` calls without `ObjStreamStore`.
  let big_needles: Vec<Vec<u8>> = (0..5_u8)
    .map(|i| make_payload(100 + i, MAX_PACKED_ITEM_BYTES))
    .collect();
  let items: Vec<PackWriteItem<'_>> = big_needles
    .iter()
    .enumerate()
    .map(|(i, buf)| PackWriteItem {
      blob_id: (i as u64) + 10,
      data: buf.as_slice(),
    })
    .collect();
  let multi_key = ObjKey::parse("os2/spi/pack-multichunk").unwrap();
  let sealed = cluster
    .put_packed_batch(&multi_key, 601, &items, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(sealed.needles.len(), 5);
  for (buf, needle) in big_needles.iter().zip(sealed.needles.iter()) {
    assert_eq!(
      cluster
        .get_packed_needle_at(&multi_key, *needle)
        .await
        .unwrap(),
      *buf
    );
    assert_eq!(
      cluster
        .range_read_packed_needle_at(
          &multi_key,
          *needle,
          RangeSpec {
            off: 256 * 1024,
            len: 4096,
          },
        )
        .await
        .unwrap(),
      buf[256 * 1024..256 * 1024 + 4096].to_vec()
    );
  }
}

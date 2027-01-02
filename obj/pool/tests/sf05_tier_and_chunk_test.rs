//! SF05 & G00 regression tests: 3-tier boundaries (`<=16KiB`, `16KiB..=1MiB`, `>1MiB`),
//! inline small-object path (`0` shard fan-out), `chunk_limit % stripe_byte == 0`,
//! 1 KiB short-tail amplification <= 2x + degraded tail range read, and G00 flag reservation.

use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, ExtentKeyCodec, MAX_INLINE_ITEM_BYTES,
  MAX_PACKED_ITEM_BYTES, MIN_PACKED_ITEM_BYTES, ObjStorageTier, PoolCfg, PoolCluster, PoolErr,
  chunk_limit_for_profile, classify_obj_tier,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamClass, StreamGetReq,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use crc32c_simd::crc32c;
use ec_stripe::EcProfile;
use ihash::hash64;

#[derive(Clone)]
struct FaultDrive {
  inner: MemObjStore,
  put_cnt: Rc<Cell<usize>>,
  fail_reads: Rc<Cell<bool>>,
}

impl FaultDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      put_cnt: Rc::new(Cell::new(0)),
      fail_reads: Rc::new(Cell::new(false)),
    }
  }
}

#[path = "support/pack_stream.rs"]
mod pack_stream;
pack_stream::impl_pack_stream!(FaultDrive);

impl ObjStore for FaultDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.put_cnt.set(self.put_cnt.get() + 1);
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if self.fail_reads.get() {
      return Err(ObjErr::Backend("drive read disabled".into()));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if self.fail_reads.get() {
      return Err(ObjErr::Backend("drive range disabled".into()));
    }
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

struct PoolEnv {
  meta: MemObjStore,
  cluster: PoolCluster<FaultDrive, MemObjStore>,
  drives: Vec<FaultDrive>,
  cfgs: Vec<PoolCfg<FaultDrive>>,
}

async fn make_pool(stripe_byte: u32) -> PoolEnv {
  let meta = MemObjStore::new();
  let profile = EcProfile::new(4, 2, stripe_byte).unwrap();
  let drives: Vec<FaultDrive> = (0..6).map(|_| FaultDrive::new()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("sf05-d{i}"), d.clone()))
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
  let cluster = PoolCluster::with_meta_store(meta.clone(), ClusterCfg::default());
  let ticket = cluster.preflight_expand(cfg.clone()).unwrap();
  cluster.commit_expand_persisted(ticket).await.unwrap();
  PoolEnv {
    meta,
    cluster,
    drives,
    cfgs: vec![cfg],
  }
}

#[test]
fn sf05_three_tier_boundaries_and_dynamic_chunk_limit() {
  assert_eq!(MAX_INLINE_ITEM_BYTES, 16 * 1024);
  assert_eq!(MIN_PACKED_ITEM_BYTES, 16 * 1024 + 1);
  assert_eq!(MAX_PACKED_ITEM_BYTES, 1024 * 1024);

  assert_eq!(classify_obj_tier(0), ObjStorageTier::Inline);
  assert_eq!(classify_obj_tier(16 * 1024), ObjStorageTier::Inline);
  assert_eq!(classify_obj_tier(16 * 1024 + 1), ObjStorageTier::Packed);
  assert_eq!(classify_obj_tier(1024 * 1024), ObjStorageTier::Packed);
  assert_eq!(
    classify_obj_tier(1024 * 1024 + 1),
    ObjStorageTier::ErasureCoded
  );

  for stripe_byte in [4096_u32, 192 * 1024, 256 * 1024, 384 * 1024, 512 * 1024] {
    let p = EcProfile::new(4, 2, stripe_byte).unwrap();
    for sc in [
      StreamClass::Journal,
      StreamClass::Fresh,
      StreamClass::ColdRepack,
    ] {
      let limit = chunk_limit_for_profile(p, sc);
      assert_eq!(
        limit % (stripe_byte as usize),
        0,
        "chunk_limit {limit} not divisible by stripe_byte {stripe_byte} for {sc:?}"
      );
      assert!(limit >= stripe_byte as usize);
    }
  }
}

#[hio::test]
async fn sf05_tiered_inline_and_1kib_ec_amplification_with_degraded_tail_range() {
  let PoolEnv {
    meta,
    cluster,
    drives,
    cfgs: pool_cfgs,
  } = make_pool(256 * 1024).await;

  // 1. <= 16 KiB via put_tiered stores inline with 0 EC drive puts and full CRUD/stream parity.
  let small_key = ObjKey::parse("sf05/inline-1k").unwrap();
  let small_data: Vec<u8> = (0..1024).map(|i| ((i * 23 + 5) & 0xff) as u8).collect();
  let small_meta = cluster
    .put_tiered(&small_key, &small_data, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(small_meta.size_byte, 1024);
  let total_drive_puts: usize = drives.iter().map(|d| d.put_cnt.get()).sum();
  assert_eq!(
    total_drive_puts, 0,
    "inline <= 16 KiB must write 0 EC shards"
  );
  assert_eq!(cluster.get_ec(&small_key).await.unwrap(), small_data);
  assert_eq!(
    cluster
      .range_read_ec(&small_key, RangeSpec { off: 100, len: 250 })
      .await
      .unwrap(),
    small_data[100..350]
  );
  let mut streamed = Vec::new();
  cluster
    .get_stream(StreamGetReq::new(small_key.clone()), |c| {
      streamed.extend_from_slice(&c);
      async { Ok(()) }
    })
    .await
    .unwrap();
  assert_eq!(streamed, small_data);
  let st = cluster.storage_stats();
  assert_eq!(st.live_obj_cnt, 1);
  assert_eq!(st.logical_bytes, 1024);
  assert_eq!(st.physical_shard_bytes, 1024);

  // ObjStore::put must route <= 16 KiB through the inline path with zero shard writes.
  let routed_key = ObjKey::parse("sf05/objstore-put-1k").unwrap();
  let routed_meta = cluster
    .put(&routed_key, &small_data, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(routed_meta.size_byte, 1024);
  assert_eq!(
    drives.iter().map(|d| d.put_cnt.get()).sum::<usize>(),
    0,
    "ObjStore::put <= 16 KiB must write 0 EC shards"
  );
  assert_eq!(cluster.get_ec(&routed_key).await.unwrap(), small_data);

  // Also test put_ec_packed_batch accepting <= 16 KiB into blob_pack cleanly.
  let pack_key = ObjKey::parse("sf05/small-pack").unwrap();
  let sealed = cluster
    .put_ec_packed_batch(&pack_key, 7, &[(1, &small_data)], PutCond::if_absent())
    .await
    .unwrap();
  assert!(sealed.size_byte >= small_data.len() as u64);
  assert_eq!(
    cluster.get_ec_packed_needle(&pack_key, 1).await.unwrap(),
    small_data
  );

  // 2. Direct EC write of 1 KiB under 4+2 (256 KiB stripe) writes 6 * 256 B = 1536 B (1.5x <= 2x).
  let prev_puts: usize = drives.iter().map(|d| d.put_cnt.get()).sum();
  let ec_small_key = ObjKey::parse("sf05/ec-1k").unwrap();
  cluster
    .put_ec(
      &ec_small_key,
      &small_data,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  assert_eq!(
    drives.iter().map(|d| d.put_cnt.get()).sum::<usize>() - prev_puts,
    6
  );
  let mut ec_phys = 0_usize;
  let small_hash = hash64(b"sf05/ec-1k");
  for d in &drives {
    let page = d.list_page(&ListPageReq::prefix("", 1024)).await.unwrap();
    for item in page.item_li {
      if ExtentKeyCodec::decode_shard_key(item.key.as_str())
        .is_some_and(|(ext, ..)| ext.obj_hash == small_hash)
      {
        ec_phys += d.get(&item.key).await.unwrap().data.len();
      }
    }
  }
  assert_eq!(
    ec_phys, 1536,
    "1 KiB 4+2 short tail must take 1536 B (1.5x)"
  );

  // Degraded range_read on the 1 KiB short tail stripe when data drive 0 is offline.
  drives[0].fail_reads.set(true);
  let sub = cluster
    .range_read_ec(&ec_small_key, RangeSpec { off: 200, len: 600 })
    .await
    .unwrap();
  assert_eq!(sub, small_data[200..800]);
  drives[0].fail_reads.set(false);

  // 3. Reopen PoolCluster over persisted V4/V2 catalog preserves inline & EC stats and data.
  let meta_copy = meta.clone();
  let _ = PoolCluster::open(meta_copy.clone(), ClusterCfg::default(), pool_cfgs.clone())
    .await
    .unwrap();
  let reopened = PoolCluster::open(meta_copy, ClusterCfg::default(), pool_cfgs)
    .await
    .unwrap();
  assert_eq!(reopened.get_ec(&small_key).await.unwrap(), small_data);
  assert_eq!(reopened.get_ec(&ec_small_key).await.unwrap(), small_data);

  // 4. Verify G00 reserved fields: tampering stripe_flags (ENCRYPTED) or topo incompat_flags fails with Protocol.
  let entry_key = ObjKey::parse("sys/pool/obj/sf05/ec-1k").unwrap();
  let mut entry_bytes = meta.get(&entry_key).await.unwrap().data;
  assert_eq!(entry_bytes[6], 1, "expected POOL_ALG_EC_SIMD = 1");
  assert_eq!(&entry_bytes[10..12], &[0, 0], "expected incompat_flags = 0");
  assert_eq!(entry_bytes[12], 0, "expected stripe_flags = 0 in Phase 1");
  entry_bytes[12] = 0x01; // ENCRYPTED bit
  let body_len = u32::from_le_bytes(entry_bytes[88..92].try_into().unwrap()) as usize;
  let body_crc = crc32c(&entry_bytes[112..112 + body_len]);
  entry_bytes[92..96].copy_from_slice(&body_crc.to_le_bytes());
  let head_crc = crc32c(&entry_bytes[..108]);
  entry_bytes[108..112].copy_from_slice(&head_crc.to_le_bytes());
  meta
    .put(&entry_key, &entry_bytes, PutCond::overwrite())
    .await
    .unwrap();
  let entry_err = reopened.get_ec(&ec_small_key).await.unwrap_err();
  assert!(
    matches!(entry_err, PoolErr::Obj(ObjErr::Protocol(_))),
    "expected Protocol error for unknown stripe_flags, got {entry_err:?}"
  );

  let topo_key = ObjKey::parse("sys/pool/topo/head").unwrap();
  let mut topo_bytes = meta.get(&topo_key).await.unwrap().data;
  assert_eq!(topo_bytes[24], 1, "expected POOL_ALG_EC_SIMD = 1");
  assert_eq!(&topo_bytes[10..12], &[0, 0], "expected incompat_flags = 0");
  topo_bytes[10] = 0x01;
  let hdr_crc = crc32c(&topo_bytes[..20]);
  topo_bytes[20..24].copy_from_slice(&hdr_crc.to_le_bytes());
  meta
    .put(&topo_key, &topo_bytes, PutCond::overwrite())
    .await
    .unwrap();
  let err = match PoolCluster::open(
    meta,
    ClusterCfg::default(),
    Vec::<PoolCfg<FaultDrive>>::new(),
  )
  .await
  {
    Ok(_) => panic!("expected incompatible pool metadata rejection"),
    Err(err) => err,
  };
  assert!(
    matches!(err, PoolErr::Obj(ObjErr::Protocol(_))),
    "expected Protocol error for unknown G00 incompat_flags, got {err:?}"
  );
}

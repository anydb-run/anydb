//! GV4_30 regression tests: fixed POBJ header prefix probes match full entry decoding
//! and reject any corrupted header bit.

use core::{cell::RefCell, error::Error as StdError, fmt::Debug};
use std::{rc::Rc, time::Duration};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, MAX_INLINE_ITEM_BYTES, PoolCfg,
  PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use crc32c_simd::crc32c;
use ec_stripe::EcProfile;
use icode::{Decode, Encode};

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

const OBJ_HEAD_LEN: usize = 112;
const OBJ_ENTRY_PREFIX: &str = "sys/pool/obj/";

#[derive(Clone, Default)]
struct CountingMetaStore {
  inner: MemObjStore,
  range_calls: Rc<RefCell<Vec<(String, u64, u32)>>>,
  get_calls: Rc<RefCell<Vec<String>>>,
}

impl CountingMetaStore {
  fn new() -> Self {
    Self::default()
  }

  fn reset(&self) {
    self.range_calls.borrow_mut().clear();
    self.get_calls.borrow_mut().clear();
  }

  fn range_calls_for(&self, key: &str) -> Vec<(u64, u32)> {
    self
      .range_calls
      .borrow()
      .iter()
      .filter_map(|(call_key, off, len)| (call_key == key).then_some((*off, *len)))
      .collect()
  }

  fn get_calls_for(&self, key: &str) -> usize {
    self
      .get_calls
      .borrow()
      .iter()
      .filter(|call_key| call_key.as_str() == key)
      .count()
  }
}

impl ObjStore for CountingMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let obj = self.inner.get(key).await?;
    self.get_calls.borrow_mut().push(key.as_str().to_owned());
    Ok(obj)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let bytes = self.inner.range_read(key, range).await?;
    self
      .range_calls
      .borrow_mut()
      .push((key.as_str().to_owned(), range.off, range.len));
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

fn make_pool(drives: &[MemObjStore]) -> PoolCfg<MemObjStore> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(idx, drive)| DriveSpec::new(format!("gv4-30-d{idx}"), drive.clone()))
    .collect();
  PoolCfg::new(
    PoolId(1),
    EcProfile::new(2, 1, 512).unwrap(),
    10,
    vec![ErasureSetCfg {
      set_id: SetId(1),
      drive_li,
    }],
  )
}

fn entry_key(key: &ObjKey) -> String {
  format!("{OBJ_ENTRY_PREFIX}{}", key.as_str())
}

fn assert_corrupt<T: Debug>(res: Result<T, PoolErr>, ctx: &str) {
  match res {
    Ok(value) => panic!("{ctx}: expected Corrupt, got {value:?}"),
    Err(err) => assert!(
      matches!(err, PoolErr::Obj(ObjErr::Corrupt { .. })),
      "{ctx}: expected Corrupt, got {err:?}"
    ),
  }
}

#[derive(Debug, PartialEq, Encode, Decode)]
struct MirrorChunkRow {
  raw_len: u32,
  stored_len: u32,
  stored_crc32c: u32,
  flags: u8,
}

#[derive(Debug, PartialEq, Encode, Decode)]
struct MirrorBodyV1 {
  pool_id: u32,
  set_id: u32,
  etag: u64,
  checksum_alg: u8,
  checksum_val: u32,
  epoch: u64,
  chunks: Vec<MirrorChunkRow>,
  inline_data: Option<Vec<u8>>,
  chunk_tiers: Option<Vec<(u16, u32)>>,
}

#[derive(Debug, PartialEq, Encode, Decode)]
struct MirrorBodyV2 {
  pool_id: u32,
  set_id: u32,
  etag: u64,
  checksum_alg: u8,
  checksum_val: u32,
  epoch: u64,
  chunks: Vec<MirrorChunkRow>,
  inline_data: Option<Vec<u8>>,
  chunk_tiers: Option<Vec<(u16, u32)>>,
  key_version: u32,
}

#[hio::test]
async fn gv4_30_prefix_head_matches_full_decode_for_four_entry_kinds() -> TestResult {
  let meta = CountingMetaStore::new();
  let drives: Vec<MemObjStore> = (0..3).map(|_| MemObjStore::new()).collect();
  let cluster = PoolCluster::open(
    meta.clone(),
    ClusterCfg::default(),
    vec![make_pool(&drives)],
  )
  .await?;

  let small_key = ObjKey::parse("gv4_30/inline-small")?;
  let small_payload = b"small inline object".to_vec();
  let small_meta = cluster
    .put_inline(&small_key, &small_payload, PutCond::if_absent())
    .await?;

  let large_key = ObjKey::parse("gv4_30/inline-large")?;
  let large_payload: Vec<u8> = (0..MAX_INLINE_ITEM_BYTES)
    .map(|i| ((i * 31 + 5) & 0xff) as u8)
    .collect();
  let large_meta = cluster
    .put_inline(&large_key, &large_payload, PutCond::if_absent())
    .await?;

  let ec_key = ObjKey::parse("gv4_30/ec-chunked")?;
  let ec_payload: Vec<u8> = (0..DEFAULT_HOT_CHUNK_BYTE * 2 + 4096)
    .map(|i| ((i * 7 + 3) & 0xff) as u8)
    .collect();
  let ec_meta = cluster
    .put_ec(
      &ec_key,
      &ec_payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await?;

  let pack_key = ObjKey::parse("gv4_30/pack-volume")?;
  let needle_a = vec![0x41_u8; 500];
  let needle_b = vec![0x42_u8; 900];
  let pack_meta = cluster
    .put_ec_packed_batch(
      &pack_key,
      1,
      &[(1, &needle_a), (2, &needle_b)],
      PutCond::if_absent(),
    )
    .await?;

  cluster.flush_storage_stats().await?;
  let expected_stats = cluster.storage_stats();
  assert_eq!(expected_stats.live_obj_cnt, 3);
  assert_eq!(
    expected_stats.logical_bytes,
    (small_payload.len() + large_payload.len() + ec_payload.len()) as u64
  );
  assert_eq!(expected_stats.stored_bytes, expected_stats.logical_bytes);
  assert!(expected_stats.physical_shard_bytes > expected_stats.stored_bytes);
  assert_eq!(expected_stats.pack_total_bytes, pack_meta.size_byte);
  assert_eq!(
    expected_stats.pack_live_bytes,
    (needle_a.len() + needle_b.len()) as u64
  );

  meta.reset();
  let reconciled = cluster
    .reconcile_storage_stats_paged(64, Duration::ZERO)
    .await?;
  assert_eq!(reconciled, expected_stats);

  for key in [&small_key, &large_key, &ec_key, &pack_key] {
    let raw_key = entry_key(key);
    assert_eq!(
      meta.range_calls_for(&raw_key),
      vec![(0, OBJ_HEAD_LEN as u32)],
      "prefix probe for {raw_key}"
    );
  }
  assert_eq!(meta.get_calls_for(&entry_key(&small_key)), 0);
  assert_eq!(meta.get_calls_for(&entry_key(&large_key)), 0);
  assert_eq!(meta.get_calls_for(&entry_key(&ec_key)), 0);
  assert_eq!(meta.get_calls_for(&entry_key(&pack_key)), 1);

  let small_full = cluster.head_ec(&small_key).await?;
  assert_eq!(small_full.version, small_meta.version);
  assert_eq!(small_full.size_byte, small_payload.len() as u64);
  assert_eq!(cluster.get_ec(&small_key).await?, small_payload);

  let large_full = cluster.head_ec(&large_key).await?;
  assert_eq!(large_full.version, large_meta.version);
  assert_eq!(large_full.size_byte, large_payload.len() as u64);
  assert_eq!(cluster.get_ec(&large_key).await?, large_payload);

  let ec_full = cluster.head_ec(&ec_key).await?;
  assert_eq!(ec_full.version, ec_meta.version);
  assert_eq!(ec_full.size_byte, ec_payload.len() as u64);
  assert_eq!(cluster.get_ec(&ec_key).await?, ec_payload);

  let pack_full = cluster.head_ec(&pack_key).await?;
  assert_eq!(pack_full.version, pack_meta.version);
  assert_eq!(pack_full.size_byte, pack_meta.size_byte);
  assert_eq!(cluster.get_ec_packed_needle(&pack_key, 1).await?, needle_a);
  assert_eq!(cluster.get_ec_packed_needle(&pack_key, 2).await?, needle_b);
  Ok(())
}

#[hio::test]
async fn gv4_30_flipping_any_fixed_header_bit_is_corrupt_for_both_paths() -> TestResult {
  let meta = CountingMetaStore::new();
  let drives: Vec<MemObjStore> = (0..3).map(|_| MemObjStore::new()).collect();
  let cluster = PoolCluster::open(
    meta.clone(),
    ClusterCfg::default(),
    vec![make_pool(&drives)],
  )
  .await?;

  let key = ObjKey::parse("gv4_30/flip-bit")?;
  let payload = b"header corruption probe payload".to_vec();
  cluster
    .put_inline(&key, &payload, PutCond::if_absent())
    .await?;
  let raw_key = entry_key(&key);
  let raw_entry = meta.inner.get(&ObjKey::parse(&raw_key)?).await?;
  let original = raw_entry.data.clone();
  assert!(original.len() > OBJ_HEAD_LEN + 4);

  for bit in 0..OBJ_HEAD_LEN * 8 {
    let mut corrupted = original.clone();
    corrupted[bit / 8] ^= 1 << (bit % 8);
    meta
      .inner
      .put(
        &ObjKey::parse(&raw_key)?,
        &corrupted,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;

    let full = cluster.head_ec(&key).await;
    assert_corrupt(full, &format!("full decode bit {bit}"));
    let prefix = cluster
      .reconcile_storage_stats_paged(64, Duration::ZERO)
      .await;
    assert_corrupt(prefix, &format!("prefix decode bit {bit}"));
  }

  meta
    .inner
    .put(
      &ObjKey::parse(&raw_key)?,
      &original,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await?;
  assert_eq!(cluster.get_ec(&key).await?, payload);
  Ok(())
}

#[hio::test]
async fn gv4_30_rejects_trailing_unknown_icode_fields_and_keeps_valid_prefix_consistent()
-> TestResult {
  let meta = CountingMetaStore::new();
  let drives: Vec<MemObjStore> = (0..3).map(|_| MemObjStore::new()).collect();
  let cluster = PoolCluster::open(
    meta.clone(),
    ClusterCfg::default(),
    vec![make_pool(&drives)],
  )
  .await?;

  let key = ObjKey::parse("gv4_30/evolved-body")?;
  let payload: Vec<u8> = (0..DEFAULT_HOT_CHUNK_BYTE + 4096)
    .map(|i| ((i * 11 + 7) & 0xff) as u8)
    .collect();
  let put_meta = cluster
    .put_ec(
      &key,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await?;
  cluster.flush_storage_stats().await?;
  let expected_stats = cluster.storage_stats();

  let raw_key = entry_key(&key);
  let raw_entry = meta.inner.get(&ObjKey::parse(&raw_key)?).await?;
  let raw = raw_entry.data;
  assert_eq!(&raw[..4], b"POBJ");
  assert!(raw.len() > OBJ_HEAD_LEN);
  let body = &raw[OBJ_HEAD_LEN..];
  let v1: MirrorBodyV1 = icode::decode_exact(body)?;
  let v2 = MirrorBodyV2 {
    pool_id: v1.pool_id,
    set_id: v1.set_id,
    etag: v1.etag,
    checksum_alg: v1.checksum_alg,
    checksum_val: v1.checksum_val,
    epoch: v1.epoch,
    chunks: v1.chunks,
    inline_data: v1.inline_data,
    chunk_tiers: v1.chunk_tiers,
    key_version: 7,
  };
  let evolved_body = icode::encode(&v2);
  assert!(evolved_body.len() > body.len());
  let mut evolved = raw[..OBJ_HEAD_LEN].to_vec();
  let evolved_len = u32::try_from(evolved_body.len()).unwrap_or(u32::MAX);
  let evolved_crc = crc32c(&evolved_body);
  evolved[88..92].copy_from_slice(&evolved_len.to_le_bytes());
  evolved[92..96].copy_from_slice(&evolved_crc.to_le_bytes());
  let head_crc = crc32c(&evolved[..108]);
  evolved[108..112].copy_from_slice(&head_crc.to_le_bytes());
  evolved.extend_from_slice(&evolved_body);
  meta
    .inner
    .put(
      &ObjKey::parse(&raw_key)?,
      &evolved,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await?;

  assert_corrupt(
    cluster.get_ec(&key).await,
    "strict decode_exact must reject trailing unknown fields",
  );

  // Also reject trailing garbage beyond body_len.
  let mut with_trailing = raw.clone();
  with_trailing.push(0xaa);
  meta
    .inner
    .put(
      &ObjKey::parse(&raw_key)?,
      &with_trailing,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await?;
  assert_corrupt(
    cluster.get_ec(&key).await,
    "strict decode must reject trailing bytes",
  );

  // Reject empty or truncated EncodedObjEntry binary body even when POBJ header/body CRCs are recomputed.
  for trunc_len in [0_usize, 1, raw.len().saturating_sub(OBJ_HEAD_LEN + 1)] {
    let mut trunc = Vec::with_capacity(OBJ_HEAD_LEN + trunc_len);
    trunc.extend_from_slice(&raw[..OBJ_HEAD_LEN + trunc_len]);
    let body_slice = &trunc[OBJ_HEAD_LEN..];
    let body_len = u32::try_from(body_slice.len()).unwrap_or(u32::MAX);
    let body_crc = crc32c(body_slice);
    trunc[88..92].copy_from_slice(&body_len.to_le_bytes());
    trunc[92..96].copy_from_slice(&body_crc.to_le_bytes());
    let head_crc = crc32c(&trunc[..108]);
    trunc[108..112].copy_from_slice(&head_crc.to_le_bytes());
    meta
      .inner
      .put(
        &ObjKey::parse(&raw_key)?,
        &trunc,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    assert_corrupt(
      cluster.get_ec(&key).await,
      "strict decode_exact must reject empty or truncated EncodedObjEntry body",
    );
  }

  // Restore valid entry and verify prefix probe + full decode stay consistent.
  meta
    .inner
    .put(
      &ObjKey::parse(&raw_key)?,
      &raw,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await?;
  meta.reset();
  let reconciled = cluster
    .reconcile_storage_stats_paged(64, Duration::ZERO)
    .await?;
  assert_eq!(reconciled, expected_stats);
  assert_eq!(
    meta.range_calls_for(&raw_key),
    vec![(0, OBJ_HEAD_LEN as u32)],
    "prefix path must issue one short range read"
  );
  assert_eq!(meta.get_calls_for(&raw_key), 0);

  assert_eq!(cluster.get_ec(&key).await?, payload);
  let head = cluster.head_ec(&key).await?;
  assert_eq!(head.version, put_meta.version);
  assert_eq!(head.size_byte, payload.len() as u64);
  assert_eq!(head.etag, put_meta.etag);
  assert_eq!(head.checksum, put_meta.checksum);
  let loc = cluster.locator_async(&key).await?.expect("live locator");
  assert_eq!(loc.version, put_meta.version);
  assert_eq!(loc.orig_len, payload.len() as u64);
  Ok(())
}

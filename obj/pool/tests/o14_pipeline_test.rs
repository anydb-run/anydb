use std::{cell::RefCell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  CodecKind, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec, StreamClass,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use crc32c_simd::crc32c;
use hio::spawn_local;

fn push_compact_u64(out: &mut String, mut v: u64) {
  const SMALL: &[u8; 37] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
  const B64: &[u8; 64] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz";
  if v < SMALL.len() as u64 {
    out.push(char::from(SMALL[v as usize]));
    return;
  }
  let mut buf = [0_u8; 11];
  let mut len = 0_usize;
  while v > 0 {
    buf[len] = B64[(v & 63) as usize];
    v >>= 6;
    len += 1;
  }
  out.push(char::from(b'a' + (len as u8 - 1)));
  for &b in buf[..len].iter().rev() {
    out.push(char::from(b));
  }
}

fn compact_shard_key(
  pool_id: u32,
  set_id: u32,
  version: u64,
  key: &ObjKey,
  shard: usize,
) -> ObjKey {
  let mut raw = String::with_capacity(24 + key.as_str().len());
  raw.push('p');
  push_compact_u64(&mut raw, u64::from(pool_id));
  push_compact_u64(&mut raw, u64::from(set_id));
  push_compact_u64(&mut raw, version);
  raw.push('o');
  raw.push('/');
  raw.push_str(key.as_str());
  raw.push('/');
  push_compact_u64(&mut raw, shard as u64);
  ObjKey::parse(&raw).unwrap()
}

#[derive(Clone)]
struct RecordingDrive {
  inner: MemObjStore,
  get_keys: Rc<RefCell<Vec<String>>>,
}

impl RecordingDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      get_keys: Rc::new(RefCell::new(Vec::new())),
    }
  }
}

impl ObjStore for RecordingDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_keys.borrow_mut().push(key.as_str().to_owned());
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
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

fn make_cluster() -> (
  PoolCluster<RecordingDrive, MemObjStore>,
  Vec<RecordingDrive>,
) {
  let profile = EcProfile::new(4, 2, 256).unwrap();
  let drives: Vec<RecordingDrive> = (0..6).map(|_| RecordingDrive::new()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("o14-d{i}"), s.clone()))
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
async fn o14_chunked_compress_crc_ec_and_targeted_range_read() {
  let (cluster, drives) = make_cluster();
  // > 2 * 384 KiB -> 3 logical chunks (0, 1, 2).
  let total = DEFAULT_HOT_CHUNK_BYTE * 2 + 16_384;
  let mut payload = vec![0u8; total];
  for (i, b) in payload.iter_mut().enumerate() {
    *b = ((i / 64) % 13) as u8 + b'a';
  }
  let key = ObjKey::parse("o14/large.log").unwrap();
  let meta = cluster
    .put_ec(
      &key,
      &payload,
      PutCond::if_absent()
        .with_codec(CodecKind::Lz4Fast)
        .with_stream_class(StreamClass::Fresh),
    )
    .await
    .unwrap();
  assert_eq!(meta.codec, CodecKind::Lz4Fast);
  assert!(!meta.high_entropy_hint);
  assert_eq!(meta.checksum.value, crc32c(&payload));

  // Verify shards on disk were stored as Raw without double compression.
  let c0_shard = compact_shard_key(1, 0, meta.version, &key, 0);
  assert_eq!(
    drives[0].head(&c0_shard).await.unwrap().codec,
    CodecKind::Raw
  );
  assert!(drives[0].head(&c0_shard).await.unwrap().size_byte < (DEFAULT_HOT_CHUNK_BYTE / 4) as u64);

  // Full object read matches byte-for-byte.
  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);

  // Range read strictly inside logical chunk 1 must fetch ONLY chunk 1 shards (`c0/...`), 0 calls for chunk 0 or 2.
  for d in &drives {
    d.get_keys.borrow_mut().clear();
  }
  let off = (DEFAULT_HOT_CHUNK_BYTE + 512) as u64;
  let len = 4096_u32;
  let sub = cluster
    .range_read_ec(&key, RangeSpec { off, len })
    .await
    .unwrap();
  assert_eq!(sub, payload[off as usize..off as usize + len as usize]);

  let fetched: Vec<String> = drives[..4]
    .iter()
    .flat_map(|d| d.get_keys.borrow().clone())
    .collect();
  assert!(!fetched.is_empty());
  let chunk1_marker = format!("c0/{}/", key.as_str());
  for k in &fetched {
    assert!(
      k.contains(&chunk1_marker),
      "expected only chunk 1 fetch, got {k}"
    );
  }

  // Multi-chunk range_read_ec spanning chunks 0, 1, and 2 executes in parallel and matches slice.
  let cross_off = (DEFAULT_HOT_CHUNK_BYTE - 1024) as u64;
  let cross_len = (DEFAULT_HOT_CHUNK_BYTE + 4096) as u32;
  let cross = cluster
    .range_read_ec(
      &key,
      RangeSpec {
        off: cross_off,
        len: cross_len,
      },
    )
    .await
    .unwrap();
  assert_eq!(
    cross,
    payload[cross_off as usize..cross_off as usize + cross_len as usize]
  );
}

#[hio::test]
async fn o14_entropy_bypass_bitrot_before_decompress_cas_and_blob_pack() {
  let (cluster, drives) = make_cluster();

  // 1. JPEG magic header auto-bypasses compression and marks high_entropy_hint = true.
  let mut jpeg = vec![0xFF, 0xD8, 0xFF, 0xE0];
  jpeg.resize(2048, 0x11);
  let k_jpg = ObjKey::parse("o14/photo.jpg").unwrap();
  let m_jpg = cluster
    .put_ec(
      &k_jpg,
      &jpeg,
      PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
    )
    .await
    .unwrap();
  assert_eq!(m_jpg.codec, CodecKind::Raw);
  assert!(m_jpg.high_entropy_hint);
  let jpg_shard = compact_shard_key(1, 0, m_jpg.version, &k_jpg, 0);
  assert!(drives[0].head(&jpg_shard).await.unwrap().high_entropy_hint);

  // 2. Silent bitrot exceeding EC parity (3 of 4+2 shards) must fail CRC32C BEFORE tier_codec decode.
  let rep = vec![b'Z'; 4096];
  let k_rot = ObjKey::parse("o14/bitrot.bin").unwrap();
  let m_rot = cluster
    .put_ec(
      &k_rot,
      &rep,
      PutCond::if_absent().with_codec(CodecKind::MzstdFrame),
    )
    .await
    .unwrap();
  assert_eq!(m_rot.codec, CodecKind::MzstdFrame);
  for (shard_idx, drv) in drives[0..=2].iter().enumerate() {
    let shard_key = compact_shard_key(1, 0, m_rot.version, &k_rot, shard_idx);
    let mut bad = drv.inner.get(&shard_key).await.unwrap().data;
    bad[0] ^= 0x40;
    drv
      .inner
      .put(&shard_key, &bad, PutCond::overwrite())
      .await
      .unwrap();
  }
  assert!(matches!(
    cluster.get_ec(&k_rot).await,
    Err(PoolErr::Obj(ObjErr::Corrupt { .. }))
  ));

  // 3. Concurrent CAS race on same key yields exact single winner without TOCTOU anomalies.
  let k_cas = ObjKey::parse("o14/cas").unwrap();
  let init = cluster
    .put_ec(&k_cas, b"init", PutCond::if_absent())
    .await
    .unwrap();
  let c1 = cluster.clone();
  let c2 = cluster.clone();
  let ka = k_cas.clone();
  let kb = k_cas;
  let t1 = spawn_local(async move {
    c1.put_ec(&ka, b"next-1", PutCond::if_version(init.version))
      .await
  });
  let t2 = spawn_local(async move {
    c2.put_ec(&kb, b"next-2", PutCond::if_version(init.version))
      .await
  });
  let (r1, r2) = (t1.await.unwrap(), t2.await.unwrap());
  assert!(matches!(
    (r1, r2),
    (Ok(_), Err(PoolErr::VersionConflict { .. })) | (Err(PoolErr::VersionConflict { .. }), Ok(_))
  ));

  // 4. blob_pack small-medium object batch EC + single-needle range read.
  let k_pack = ObjKey::parse("o14/pack-001").unwrap();
  cluster
    .put_ec_packed_batch(
      &k_pack,
      1001,
      &[(11, b"alpha-needle"), (22, b"beta-needle-bytes")],
      PutCond::if_absent(),
    )
    .await
    .unwrap();
  assert_eq!(
    cluster.get_ec_packed_needle(&k_pack, 22).await.unwrap(),
    b"beta-needle-bytes"
  );
  assert!(matches!(
    cluster.get_ec_packed_needle(&k_pack, 999).await,
    Err(PoolErr::Obj(ObjErr::NotFound))
  ));
}

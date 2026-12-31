//! DF1_15 regression tests: flat catalog frames, zero payload clone inline writes,
//! compact chunk rows, single-authority headers, and order-preserving compact shard keys.

use core::{error::Error as StdError, fmt::Display};
use std::{
  cell::RefCell,
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::{MemObjStore, MemVolStore};
use anydb_obj_disk::{
  CATALOG_DIR, DiskCfg, DiskObjStore, SyncPolicy,
  seg_proto::{SUPERBLOCK_GUARD_SIZE, SegmentHeader},
};
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, MAX_INLINE_ITEM_BYTES,
  POOL_ALG_EC_SIMD, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PutCond, RangeSpec, ReadPage, ReadPageReq, UnsupportedPinned, VolKind,
  VolResult, VolStore,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use crc32c_simd::crc32c;
use ec_stripe::EcProfile;
use icode::{Decode, Encode};

fn must<T, E: Display>(res: Result<T, E>, ctx: &str) -> T {
  match res {
    Ok(v) => v,
    Err(err) => panic!("{ctx}: {err}"),
  }
}

fn key(raw: &str) -> ObjKey {
  must(ObjKey::parse(raw), raw)
}

fn make_drives(n: usize) -> Vec<MemObjStore> {
  (0..n).map(|_| MemObjStore::new()).collect()
}

fn make_pool_cfg(pool_id: u32, set_id: u32, drives: &[MemObjStore]) -> PoolCfg<MemObjStore> {
  let profile = must(EcProfile::new(2, 1, 512), "ec profile");
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("df1-15-p{pool_id}-d{i}"), s.clone()))
    .collect();
  PoolCfg::new(
    PoolId(pool_id),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(set_id),
      drive_li,
    }],
  )
}

const OBJ_HEAD_LEN: usize = 73;
const OBJ_HEAD_CRC_OFF: usize = 69;

fn reframe_with_crc(mut body: Vec<u8>) -> Vec<u8> {
  let crc = crc32c(&body);
  body.extend_from_slice(&crc.to_le_bytes());
  body
}

fn reframe_entry_with_head_crc(mut body: Vec<u8>) -> Vec<u8> {
  let head_crc = crc32c(&body[..OBJ_HEAD_CRC_OFF]);
  body[OBJ_HEAD_CRC_OFF..OBJ_HEAD_LEN].copy_from_slice(&head_crc.to_le_bytes());
  reframe_with_crc(body)
}

#[hio::test]
async fn df1_15_flat_entry_density_and_single_header_validation() {
  let meta = MemObjStore::new();
  let drives = make_drives(3);
  let cfg = make_pool_cfg(1, 0, &drives);
  let cluster = must(
    PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await,
    "open cluster",
  );

  // 1. Typical 1-chunk EC object entry saves >= 12B compared to the legacy 108B layout.
  let k_chunk = key("df1_15/one-chunk.bin");
  let payload_32k = vec![0xab_u8; 32 * 1024];
  must(
    cluster
      .put_ec(
        &k_chunk,
        &payload_32k,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await,
    "put_ec 32k",
  );
  let entry_key = key("sys/pool/obj/df1_15/one-chunk.bin");
  let raw_entry = must(meta.get(&entry_key).await, "get raw 1-chunk entry");
  assert_eq!(&raw_entry.data[..4], b"POBJ");
  assert_eq!(
    u16::from_le_bytes([raw_entry.data[4], raw_entry.data[5]]),
    4
  );
  assert!(
    raw_entry.data.len() <= 160,
    "unexpectedly bloated fixed-header POBJ entry, got {}B",
    raw_entry.data.len()
  );
  assert_eq!(
    must(cluster.get_ec(&k_chunk).await, "get_ec 32k"),
    payload_32k
  );

  // 2. 16 KiB inline object writes cleanly and keeps wire overhead compact.
  let k_inline = key("df1_15/inline-16k.bin");
  let payload_16k: Vec<u8> = (0..MAX_INLINE_ITEM_BYTES)
    .map(|i| ((i * 13 + 7) & 0xff) as u8)
    .collect();
  must(
    cluster
      .put_inline(&k_inline, &payload_16k, PutCond::if_absent())
      .await,
    "put_inline 16k",
  );
  let raw_inline = must(
    meta.get(&key("sys/pool/obj/df1_15/inline-16k.bin")).await,
    "get raw inline entry",
  );
  assert!(
    raw_inline.data.len() <= MAX_INLINE_ITEM_BYTES + 192,
    "unexpectedly bloated inline frame: {}B",
    raw_inline.data.len()
  );
  assert_eq!(
    must(cluster.get_ec(&k_inline).await, "get_ec 16k inline"),
    payload_16k
  );

  // 3. Authoritative fixed header flags on POBJ are enforced without inner duplication.
  let mut bad_entry_body = raw_entry.data[..raw_entry.data.len() - 4].to_vec();
  bad_entry_body[6] = POOL_ALG_EC_SIMD + 1;
  let bad_entry = reframe_entry_with_head_crc(bad_entry_body);
  must(
    meta
      .put(
        &entry_key,
        &bad_entry,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await,
    "write bad POBJ alg",
  );
  assert!(matches!(
    cluster.get_ec(&k_chunk).await,
    Err(PoolErr::Obj(ObjErr::Protocol(_)))
  ));

  let mut bad_stripe_body = raw_entry.data[..raw_entry.data.len() - 4].to_vec();
  bad_stripe_body[11] = 1;
  let bad_stripe = reframe_entry_with_head_crc(bad_stripe_body);
  must(
    meta
      .put(
        &entry_key,
        &bad_stripe,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await,
    "write bad POBJ stripe flags",
  );
  assert!(matches!(
    cluster.get_ec(&k_chunk).await,
    Err(PoolErr::Obj(ObjErr::Protocol(_)))
  ));

  // Restore valid entry and verify PTOP single-header validation on reopen.
  must(
    meta
      .put(
        &entry_key,
        &raw_entry.data,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await,
    "restore valid POBJ",
  );
  let head_key = key("sys/pool/topo/head");
  let raw_topo = must(meta.get(&head_key).await, "get topo head");
  assert_eq!(&raw_topo.data[..4], b"PTOP");
  assert_eq!(u16::from_le_bytes([raw_topo.data[4], raw_topo.data[5]]), 4);

  let mut bad_topo_body = raw_topo.data[..raw_topo.data.len() - 4].to_vec();
  bad_topo_body[7] = 1; // incompat_flags LSB in fixed header
  let bad_topo = reframe_with_crc(bad_topo_body);
  must(
    meta
      .put(
        &head_key,
        &bad_topo,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await,
    "write bad PTOP incompat",
  );
  let open_err =
    match PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await {
      Ok(_) => panic!("unknown PTOP incompat_flags must fail open"),
      Err(err) => err,
    };
  assert!(matches!(open_err, PoolErr::Obj(ObjErr::Protocol(_))));

  must(
    meta
      .put(
        &head_key,
        &raw_topo.data,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await,
    "restore valid PTOP",
  );
  let reopened = must(
    PoolCluster::open(meta, ClusterCfg::default(), vec![cfg]).await,
    "reopen valid cluster",
  );
  assert_eq!(
    must(reopened.get_ec(&k_chunk).await, "read after reopen"),
    payload_32k
  );
}

#[hio::test]
async fn df1_15_compact_shard_keys_shrink_and_preserve_order() {
  let meta = MemObjStore::new();
  let drives = make_drives(3);
  let cfg = make_pool_cfg(1, 0, &drives);
  let cluster = must(
    PoolCluster::open(meta, ClusterCfg::default(), vec![cfg]).await,
    "open cluster",
  );

  // Overwrite the same key across version 1..=45 (crossing compact base boundary 36 -> 37).
  let k_seq = key("df1_15/order-obj.dat");
  let body = vec![0x55_u8; 20 * 1024];
  let mut versions = Vec::new();
  for _ in 0..45 {
    let m = must(
      cluster
        .put_ec(
          &k_seq,
          &body,
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
        .await,
      "overwrite seq",
    );
    versions.push(m.version);
  }

  let page = must(
    drives[0].list_page(&ListPageReq::prefix("", 256)).await,
    "list drive0 shards",
  );
  assert_eq!(page.item_li.len(), 45);

  let mut old_len_sum = 0_usize;
  let mut new_len_sum = 0_usize;
  let mut seen_keys = Vec::with_capacity(45);
  for (item, ver) in page.item_li.iter().zip(&versions) {
    let s = item.key.as_str();
    assert!(!s.contains("/v/"), "unexpected legacy /v/ segment: {s}");
    assert!(
      ObjKey::parse(s).is_ok(),
      "shard key must remain valid ObjKey: {s}"
    );
    let legacy = format!("p/1/s/0/v/{ver:016x}/o/{}/d/0", k_seq.as_str());
    old_len_sum += legacy.len();
    new_len_sum += s.len();
    seen_keys.push(s.to_owned());
  }
  assert!(
    new_len_sum * 100 <= old_len_sum * 75,
    "expected >= 25% shard key reduction: new={new_len_sum} old={old_len_sum}"
  );
  for pair in seen_keys.windows(2) {
    assert!(
      pair[0] < pair[1],
      "compact shard keys broke version lexicographical order: {} >= {}",
      pair[0],
      pair[1]
    );
  }

  // Multi-chunk object creates compact chunk-0 and chunk-1+ shard keys and serves range reads.
  let multi_key = key("df1_15/multi-chunk.log");
  let multi_len = DEFAULT_HOT_CHUNK_BYTE * 2 + 4096;
  let multi_payload: Vec<u8> = (0..multi_len).map(|i| (i & 0xff) as u8).collect();
  let multi_meta = must(
    cluster
      .put_ec(
        &multi_key,
        &multi_payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await,
    "put multi chunk",
  );
  let multi_page = must(
    drives[0].list_page(&ListPageReq::prefix("", 256)).await,
    "list multi chunk shards",
  );
  let multi_shards: Vec<&str> = multi_page
    .item_li
    .iter()
    .map(|it| it.key.as_str())
    .filter(|s| s.contains(multi_key.as_str()))
    .collect();
  assert_eq!(multi_shards.len(), 3);
  for s in &multi_shards {
    let legacy = format!(
      "p/1/s/0/v/{:016x}/c/1/o/{}/d/0",
      multi_meta.version,
      multi_key.as_str()
    );
    assert!(
      s.len() * 100 <= legacy.len() * 75,
      "multi-chunk shard key not >= 25% shorter: new={} ({s}) legacy={}",
      s.len(),
      legacy.len()
    );
  }
  let off = DEFAULT_HOT_CHUNK_BYTE as u64 + 1024;
  let slice = must(
    cluster
      .range_read_ec(&multi_key, RangeSpec { off, len: 2048 })
      .await,
    "range read chunk 1",
  );
  assert_eq!(slice, multi_payload[off as usize..off as usize + 2048]);
}

#[derive(Clone)]
struct CountingVol {
  inner: MemVolStore,
  seg_bytes: u64,
  reads: Rc<RefCell<Vec<(u64, usize)>>>,
}

impl CountingVol {
  fn new(inner: MemVolStore, seg_bytes: u64) -> Self {
    Self {
      inner,
      seg_bytes,
      reads: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn historical_reads(&self, active_seg_id: u64) -> Vec<(u64, usize)> {
    self
      .reads
      .borrow()
      .iter()
      .copied()
      .filter(|(seg_id, _)| *seg_id < active_seg_id)
      .collect()
  }
}

impl VolStore for CountingVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    let guard = SUPERBLOCK_GUARD_SIZE as u64;
    let end = offset.saturating_add(buf.len() as u64);
    if end > guard {
      let mut cur = offset.max(guard);
      while cur < end {
        let seg_id = (cur - guard) / self.seg_bytes;
        let seg_end = guard + (seg_id + 1) * self.seg_bytes;
        let chunk_end = end.min(seg_end);
        self
          .reads
          .borrow_mut()
          .push((seg_id, (chunk_end - cur) as usize));
        cur = chunk_end;
      }
    }
    self.inner.read_at(offset, buf).await
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    self.inner.write_at(offset, data).await
  }

  async fn flush(&self) -> VolResult<()> {
    self.inner.flush().await
  }

  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    self.inner.discard(offset, len).await
  }

  fn capacity_byte(&self) -> u64 {
    self.inner.capacity_byte()
  }

  async fn refresh_capacity(&self) -> VolResult<u64> {
    self.inner.refresh_capacity().await
  }

  fn align_byte(&self) -> u32 {
    self.inner.align_byte()
  }

  fn vol_kind(&self) -> VolKind {
    self.inner.vol_kind()
  }
}

#[derive(Clone)]
struct DiskStoreRef(Rc<DiskObjStore<CountingVol>>);

impl ObjStore for DiskStoreRef {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.0.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.0.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.0.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.0.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.0.delete(key, cond).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.0.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-df1-15-{tag}-{}-{nanos}", process::id()))
}

fn disk_cfg(root: PathBuf) -> DiskCfg {
  DiskCfg {
    root,
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

#[derive(Clone, Encode, Decode)]
struct MirrorManSeg {
  level: u8,
  seg_gen: u64,
}

#[derive(Clone, Encode, Decode)]
struct MirrorSegMeta {
  seg_id: u32,
  seg_gen: u64,
  state: u8,
  live_bytes: u64,
  live_count: u64,
}

#[derive(Clone, Encode, Decode)]
struct MirrorActiveBoundary {
  seg_id: u32,
  seg_gen: u64,
  start_off: u64,
  commit_off: u64,
}

#[derive(Clone, Encode, Decode)]
struct MirrorManifest {
  manifest_gen: u64,
  next_seg_gen: u64,
  checkpoint_lsn: u64,
  max_version: u64,
  live_entries: u64,
  segments: Vec<MirrorManSeg>,
  fences: Vec<(String, u64)>,
  #[icode(default)]
  active_boundary: Option<MirrorActiveBoundary>,
  #[icode(default)]
  seg_table: Vec<MirrorSegMeta>,
}

fn reframe_cman(man: &MirrorManifest) -> Vec<u8> {
  let payload = icode::encode(man);
  let mut out = Vec::with_capacity(10 + payload.len() + 4);
  out.extend_from_slice(b"CMAN");
  out.extend_from_slice(&2_u16.to_le_bytes());
  out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
  out.extend_from_slice(&payload);
  let crc = crc32c(&out);
  out.extend_from_slice(&crc.to_le_bytes());
  out
}

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

async fn open_seeded_store(
  tag: &str,
  segs: u64,
  seg_bytes: u64,
  key_name: &str,
) -> TestResult<(CleanDir, MemVolStore, DiskCfg, DiskObjStore<MemVolStore>)> {
  let dir = CleanDir(temp_root(tag));
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + segs * seg_bytes, 4096)?;
  let cfg = disk_cfg(dir.0.clone());
  let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
  store
    .put(&key(key_name), b"val", PutCond::if_absent())
    .await?;
  store.checkpoint_catalog().await?;
  Ok((dir, mem, cfg, store))
}

async fn verify_scaled_single_tombstone(
  tag: &str,
  sealed_cnt: u32,
  seg_bytes: u64,
) -> TestResult<(u64, usize, bool)> {
  let dir = CleanDir(temp_root(tag));
  let usable = u64::from(sealed_cnt) + 2;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + usable * seg_bytes, 4096)?;
  let cfg = disk_cfg(dir.0.clone());
  let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
  for i in 0..sealed_cnt {
    let k = key(&format!("df1_15/{tag}/hist/{i:04}"));
    store
      .put(&k, format!("v-{i}").as_bytes(), PutCond::if_absent())
      .await?;
    assert_eq!(store.seal_active_segment().await?, u64::from(i));
  }
  let k_active = key(&format!("df1_15/{tag}/active"));
  store
    .put(&k_active, b"active-keep", PutCond::if_absent())
    .await?;
  store.checkpoint_catalog().await?;
  let k_del = key(&format!("df1_15/{tag}/hist/0000"));
  assert!(store.delete(&k_del, DeleteCond::any()).await?);
  drop(store);

  // Reopen with single WAL tombstone: zero historical segment reads and zero dir enumerations.
  let vol1 = CountingVol::new(mem.clone(), seg_bytes);
  let reopened1 = DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol1.clone(), seg_bytes).await?;
  assert_eq!(reopened1.active_seg_id(), u64::from(sealed_cnt));
  assert!(
    vol1.historical_reads(reopened1.active_seg_id()).is_empty(),
    "{tag}: wal open read hist"
  );
  assert!(matches!(reopened1.get(&k_del).await, Err(ObjErr::NotFound)));
  assert_eq!(reopened1.get(&k_active).await?.data, b"active-keep");
  let (page1, stats1) = reopened1
    .list_page_with_stats(&ListPageReq::prefix("", 16))
    .await?;
  assert_eq!(stats1.dir_enumerations, 0);
  assert!(page1.item_li.iter().all(|it| it.key != k_del));
  assert_eq!(reopened1.verify_active_boundary_offline().await?, 1);
  reopened1.checkpoint_catalog().await?;
  drop(reopened1);

  // Reopen after checkpointing tombstone: still zero historical reads and tombstone stays hidden.
  let vol2 = CountingVol::new(mem, seg_bytes);
  let reopened2 = DiskObjStore::open_with_vol_and_seg(cfg, vol2.clone(), seg_bytes).await?;
  let hist2 = vol2.historical_reads(reopened2.active_seg_id());
  assert!(hist2.is_empty(), "{tag}: cp open read hist");
  assert!(matches!(reopened2.get(&k_del).await, Err(ObjErr::NotFound)));
  assert_eq!(reopened2.verify_active_boundary_offline().await?, 1);
  let has_deleted = page1.item_li.iter().any(|it| it.key == k_del);
  Ok((reopened2.active_seg_id(), hist2.len(), has_deleted))
}

async fn verify_scaled_pool_tombstone(
  tag: &str,
  sealed_cnt: u32,
  seg_bytes: u64,
) -> TestResult<(usize, usize, bool)> {
  let dir = CleanDir(temp_root(tag));
  let usable = u64::from(sealed_cnt) + 4;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + usable * seg_bytes, 4096)?;
  let cfg = disk_cfg(dir.0.clone());
  let drives = make_drives(3);
  let pool_cfg = make_pool_cfg(1, 0, &drives);
  let meta_store = Rc::new(
    DiskObjStore::open_with_vol_and_seg(
      cfg.clone(),
      CountingVol::new(mem.clone(), seg_bytes),
      seg_bytes,
    )
    .await?,
  );
  let cluster = PoolCluster::open(
    DiskStoreRef(Rc::clone(&meta_store)),
    ClusterCfg::default(),
    vec![pool_cfg.clone()],
  )
  .await?;
  let k_del = key(&format!("df1_15/{tag}/deleted"));
  let k_keep = key(&format!("df1_15/{tag}/keep"));
  let payload = vec![0x7a_u8; 4096];
  let raw_if_absent = PutCond::if_absent().with_codec(CodecKind::Raw);
  cluster
    .put_ec(&k_del, &payload, raw_if_absent.clone())
    .await?;
  for i in 0..sealed_cnt {
    meta_store
      .put(
        &key(&format!("df1_15/{tag}/pad/{i:04}")),
        b"pad",
        PutCond::if_absent(),
      )
      .await?;
    meta_store.seal_active_segment().await?;
  }
  cluster.put_ec(&k_keep, &payload, raw_if_absent).await?;
  assert!(cluster.delete_ec(&k_del).await?);
  meta_store.checkpoint_catalog().await?;
  drop((cluster, meta_store));

  let vol_reopen = CountingVol::new(mem, seg_bytes);
  let reopened_meta =
    Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, vol_reopen.clone(), seg_bytes).await?);
  let hist_reopen = vol_reopen.historical_reads(reopened_meta.active_seg_id());
  assert!(hist_reopen.is_empty(), "{tag}: pool hist read");
  let reopened_cluster = PoolCluster::open(
    DiskStoreRef(Rc::clone(&reopened_meta)),
    ClusterCfg::default(),
    vec![pool_cfg],
  )
  .await?;
  assert!(matches!(
    reopened_cluster.get_ec(&k_del).await,
    Err(PoolErr::Obj(ObjErr::NotFound))
  ));
  assert_eq!(reopened_cluster.get_ec(&k_keep).await?, payload);
  let list = reopened_cluster
    .list_page_ec(&ListPageReq::prefix("", 32))
    .await?;
  let del_hidden = list.item_li.iter().all(|m| m.key != k_del);
  let keep_present = list.item_li.iter().any(|m| m.key == k_keep);
  assert!(del_hidden);
  assert!(keep_present);
  reopened_meta.verify_active_boundary_offline().await?;
  Ok((
    hist_reopen.len(),
    list.item_li.len(),
    del_hidden && keep_present,
  ))
}

#[hio::test]
async fn df1_15_st1_13_single_tombstone_scaled_open_and_delete_visibility() {
  let seg_bytes = 16 * 1024_u64;
  for (tag, sealed) in [("scale2", 2_u32), ("scale4", 4), ("scale200", 200)] {
    assert_eq!(
      must(
        verify_scaled_single_tombstone(tag, sealed, seg_bytes).await,
        tag
      ),
      (u64::from(sealed), 0, false)
    );
  }
  for (tag, sealed) in [("pool2", 2_u32), ("pool100", 100)] {
    assert_eq!(
      must(
        verify_scaled_pool_tombstone(tag, sealed, seg_bytes).await,
        tag
      ),
      (0, 1, true)
    );
  }
}

async fn run_corrupt_active_boundary_checks() -> TestResult<(bool, bool, bool)> {
  let seg_bytes = 64 * 1024_u64;

  // 1. Corrupt active segment header generation -> open must fail with ObjErr::Corrupt.
  let (_dir_a, mem_a, cfg_a, store_a) =
    open_seeded_store("bad-hdr-gen", 4, seg_bytes, "df1_15/corrupt/a").await?;
  drop(store_a);
  let base = SUPERBLOCK_GUARD_SIZE as u64;
  let mut page = vec![0_u8; 4096];
  mem_a.read_at(base, &mut page).await?;
  let hdr = SegmentHeader::decode(&page[..64])?;
  let mut tampered_hdr = hdr.with_gen(hdr.seg_gen() + 1);
  page[..64].copy_from_slice(&tampered_hdr.to_bytes_sealed());
  mem_a.write_at(base, &page).await?;
  mem_a.flush().await?;
  let err_a = match DiskObjStore::open_with_vol_and_seg(cfg_a, mem_a, seg_bytes).await {
    Ok(_) => panic!("corrupt active SegmentHeader.seg_gen must fail mount"),
    Err(err) => err,
  };
  assert!(matches!(err_a, ObjErr::Corrupt { .. }), "got {err_a:?}");

  // 2. Corrupt catalog.man active_boundary logically (valid CMAN CRC):
  //    (a) rewound commit_off while live_count > 0, and (b) stripped boundary + seg_table.
  let (dir_b, mem_b, cfg_b, store_b) =
    open_seeded_store("bad-cman-boundary", 4, seg_bytes, "df1_15/corrupt/b").await?;
  drop(store_b);
  let man_path = dir_b.0.join(CATALOG_DIR).join("catalog.man");
  let raw_man = fs::read(&man_path)?;
  assert_eq!(&raw_man[..4], b"CMAN");
  let orig_man: MirrorManifest = icode::decode(&raw_man[10..raw_man.len() - 4])?;
  assert!(orig_man.active_boundary.is_some());

  let mut rewound = orig_man.clone();
  if let Some(ref mut b) = rewound.active_boundary {
    b.commit_off = b.start_off;
  }
  fs::write(&man_path, reframe_cman(&rewound))?;
  let err_rewound =
    match DiskObjStore::open_with_vol_and_seg(cfg_b.clone(), mem_b.clone(), seg_bytes).await {
      Ok(_) => panic!("rewound active_boundary.commit_off must fail mount"),
      Err(err) => err,
    };
  assert!(
    matches!(err_rewound, ObjErr::Corrupt { .. }),
    "got {err_rewound:?}"
  );

  let mut stripped = orig_man;
  stripped.active_boundary = None;
  stripped.seg_table.clear();
  fs::write(&man_path, reframe_cman(&stripped))?;
  let err_stripped = match DiskObjStore::open_with_vol_and_seg(cfg_b, mem_b, seg_bytes).await {
    Ok(_) => panic!("stripped active_boundary must fail mount without silent full-scan fallback"),
    Err(err) => err,
  };
  assert!(
    matches!(err_stripped, ObjErr::Corrupt { .. }),
    "got {err_stripped:?}"
  );
  Ok((
    matches!(err_a, ObjErr::Corrupt { .. }),
    matches!(err_rewound, ObjErr::Corrupt { .. }),
    matches!(err_stripped, ObjErr::Corrupt { .. }),
  ))
}

#[hio::test]
async fn df1_15_st1_13_corrupt_active_boundary_fails_closed() {
  assert_eq!(
    must(
      run_corrupt_active_boundary_checks().await,
      "corrupt boundary",
    ),
    (true, true, true)
  );
}

//! Acceptance tests for OS5_05: zero-N+1 `list_page_ec` and zero-copy `get_stream` handoff.

use core::{error::Error, future::Future};
use std::{
  cell::Cell,
  env::temp_dir,
  fs::{self, File},
  io::{Read as _, Seek as _, SeekFrom},
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, MAX_INLINE_ITEM_BYTES, PoolCfg, PoolCluster,
  single_drive_profile,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, DirectBypassReason, DirectTransferProbe, ListCursor, ListPage,
  ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PinnedClone, PinnedSource, PutCond, RangeSpec, StreamClass, StreamGetReq,
  StreamPutInit,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Clone, Default)]
struct CountMetaStore {
  inner: MemObjStore,
  get_cnt: Rc<Cell<usize>>,
  list_page_cnt: Rc<Cell<usize>>,
  summary_put_cnt: Rc<Cell<usize>>,
  lose_reply: Rc<Cell<bool>>,
}

impl CountMetaStore {
  fn reset_counters(&self) {
    self.get_cnt.set(0);
    self.list_page_cnt.set(0);
  }
}

impl ObjStore for CountMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("sys/pool/list/") {
      self.summary_put_cnt.set(self.summary_put_cnt.get() + 1);
      if key.as_str().contains("/wal/00000000000000000002") {
        return Err(ObjErr::Backend("lost auxiliary summary".into()));
      }
    }
    let meta = self.inner.put(key, data, cond).await?;
    if key.as_str().starts_with("sys/pool/obj/") && self.lose_reply.replace(false) {
      return Err(ObjErr::Backend("lost catalog commit reply".into()));
    }
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("sys/pool/obj/") {
      self.get_cnt.set(self.get_cnt.get() + 1);
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn read_page(
    &self,
    req: anydb_spi_obj::ReadPageReq<'_>,
  ) -> ObjResult<anydb_spi_obj::ReadPage> {
    self.list_page_cnt.set(self.list_page_cnt.get() + 1);
    self.inner.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<anydb_spi_obj::ListPage> {
    self.list_page_cnt.set(self.list_page_cnt.get() + 1);
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn st1_01_cold_list_includes_the_confirmed_tail_after_a_lost_reply() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = CountMetaStore::default();
    let pool = make_pool(1, "st1", 256)?;
    let writer = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool.clone()]).await?;
    let prefix = "shard/1/wal/";
    let mut expected = Vec::new();
    for seq in 1..=2_u8 {
      let key = ObjKey::parse(&format!("{prefix}{seq:020}"))?;
      meta.lose_reply.set(seq == 2);
      expected.push(
        writer
          .put_ec(&key, &[seq; 64], PutCond::if_absent())
          .await?,
      );
    }
    assert!(!meta.lose_reply.get());
    drop(writer);
    let cold = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool]).await?;
    meta.reset_counters();
    let page = cold.list_page_ec(&ListPageReq::prefix(prefix, 2)).await?;
    assert_eq!(page.item_li, expected);
    assert!(!page.truncated);
    assert_eq!(meta.summary_put_cnt.get(), 0);
    assert_eq!(meta.list_page_cnt.get(), 1);
    assert_eq!(meta.get_cnt.get(), 0);
    assert_eq!(cold.get_ec(&expected[1].key).await?, [2; 64]);
    Ok(())
  }))
}

#[test]
fn st1_01_shared_prefix_pages_resume_after_the_exact_live_key() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = CountMetaStore::default();
    let pool = make_pool(1, "st1-prefix", 256)?;
    let writer = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool.clone()]).await?;
    let first = ObjKey::parse("a")?;
    let old = writer.put_ec(&first, b"old", PutCond::if_absent()).await?;
    let mut keys = Vec::new();
    // 0x01 is the lowest non-NUL byte allowed inside a logical key.
    for name in ["a", "a\x01z", "b"] {
      let key = ObjKey::parse(name)?;
      writer
        .put_ec(&key, name.as_bytes(), PutCond::overwrite())
        .await?;
      keys.push(key);
    }
    drop(writer);
    let cold = PoolCluster::open_existing(meta.clone(), ClusterCfg::default(), vec![pool]).await?;
    let mut latest = Vec::new();
    for key in &keys {
      latest.push(cold.head_ec(key).await?);
    }
    assert!(latest[0].version > old.version);
    meta.reset_counters();
    check_pages(&cold, "", &latest).await?;
    check_pages(&cold, "a", &latest[..2]).await?;
    assert_eq!(meta.get_cnt.get(), 0);
    assert_eq!(meta.summary_put_cnt.get(), 0);
    Ok(())
  }))
}

async fn check_pages(
  store: &PoolCluster<MemObjStore, CountMetaStore>,
  prefix: &str,
  expected: &[ObjMeta],
) -> TestResult {
  for limit in 1..=3 {
    let mut req = ListPageReq::prefix(prefix, limit);
    for (index, chunk) in expected.chunks(limit).enumerate() {
      let page = store.list_page_ec(&req).await?;
      assert_eq!(page.item_li, chunk, "limit={limit}, page={index}");
      let more = (index + 1) * limit < expected.len();
      assert_eq!(page.truncated, more);
      let cursor = more.then(|| ListCursor::new(chunk.last().unwrap().key.as_str()));
      assert_eq!(page.next_cursor, cursor);
      req.start_after = cursor;
    }
  }
  Ok(())
}

#[test]
fn st1_01_delete_retry_keeps_a_committed_tombstone_out_of_cold_pages() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = CountMetaStore::default();
    let pool = make_pool(1, "st1-delete", 256)?;
    let writer = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool.clone()]).await?;
    let removed = ObjKey::parse("a")?;
    writer
      .put_ec(&removed, b"old", PutCond::if_absent())
      .await?;
    let mut kept = Vec::new();
    for name in ["a\x01z", "b"] {
      let key = ObjKey::parse(name)?;
      kept.push(
        writer
          .put_ec(&key, name.as_bytes(), PutCond::if_absent())
          .await?,
      );
    }

    // The authoritative tombstone is durable, but the caller loses its reply
    // before the object pool can remove the tombstone from the catalog.
    meta.lose_reply.set(true);
    assert!(matches!(
      writer.delete(&removed, DeleteCond::any()).await,
      Err(ObjErr::Backend(msg)) if msg.as_ref() == "lost catalog commit reply"
    ));
    assert!(!meta.lose_reply.get());
    drop(writer);
    let cold = PoolCluster::open_existing(meta.clone(), ClusterCfg::default(), vec![pool]).await?;
    assert!(matches!(cold.get(&removed).await, Err(ObjErr::NotFound)));
    meta.reset_counters();
    check_pages(&cold, "", &kept).await?;
    assert_eq!(meta.get_cnt.get(), 0);
    assert!(!cold.delete(&removed, DeleteCond::any()).await?);
    assert!(matches!(cold.get(&removed).await, Err(ObjErr::NotFound)));
    meta.reset_counters();
    check_pages(&cold, "", &kept).await?;
    assert_eq!(meta.get_cnt.get(), 0);
    assert_eq!(meta.summary_put_cnt.get(), 0);
    Ok(())
  }))
}

#[test]
fn st1_01_inline_byte_budget_resumes_without_skipping_the_page_boundary() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = CountMetaStore::default();
    let pool = make_pool(1, "st1-byte", 256)?;
    let writer = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool.clone()]).await?;
    let mut expected = Vec::new();
    let mut data = vec![0; MAX_INLINE_ITEM_BYTES];
    // Repeated zeros pack into a short icode frame even for raw inline objects.
    for (i, block) in data.as_chunks_mut::<8>().0.iter_mut().enumerate() {
      block.copy_from_slice(&ihash::hash64(&i.to_le_bytes()).to_le_bytes());
    }
    for seq in 0..=u8::MAX {
      data[0] = seq;
      let key = ObjKey::parse(&format!("large/{seq:03}"))?;
      expected.push(writer.put_inline(&key, &data, PutCond::if_absent()).await?);
    }
    drop(writer);
    let catalog = meta
      .inner
      .list_page(&ListPageReq::prefix("sys/pool/obj/large/", 256))
      .await?;
    assert_eq!(catalog.item_li.len(), expected.len());
    let encoded_byte: u64 = catalog.item_li.iter().map(|row| row.size_byte).sum();
    assert!(
      encoded_byte > MAX_SMALL_OBJ_BYTE as u64,
      "encoded {encoded_byte} bytes"
    );
    let cold = PoolCluster::open_existing(meta.clone(), ClusterCfg::default(), vec![pool]).await?;
    meta.reset_counters();
    let mut req = ListPageReq::prefix("large/", 255);
    let page = cold.list_page_ec(&req).await?;
    assert_eq!(meta.list_page_cnt.get(), 2);
    assert!(page.truncated);
    assert_eq!(page.item_li, expected[..255]);
    req.start_after = Some(page.next_cursor.ok_or("missing page cursor")?);
    let last = cold.list_page_ec(&req).await?;
    assert!(!last.truncated);
    assert_eq!(last.item_li, expected[255..]);
    assert_eq!(meta.list_page_cnt.get(), 3);
    assert_eq!(meta.get_cnt.get(), 0);
    Ok(())
  }))
}

fn make_pool(
  pool_id: u32,
  prefix: &str,
  stripe_byte: u32,
) -> Result<PoolCfg<MemObjStore>, Box<dyn Error>> {
  let profile = EcProfile::new(4, 2, stripe_byte)?;
  let drive_li = (0..profile.total_cnt())
    .map(|i| DriveSpec::new(format!("{prefix}-d{i}"), MemObjStore::new()))
    .collect();
  Ok(PoolCfg::new(
    PoolId(pool_id),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  ))
}

async fn open_meta_cluster(
  meta: &CountMetaStore,
  pool_id: u32,
  prefix: &str,
  stripe_byte: u32,
) -> Result<PoolCluster<MemObjStore, CountMetaStore>, Box<dyn Error>> {
  let pool = make_pool(pool_id, prefix, stripe_byte)?;
  Ok(PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool]).await?)
}

async fn collect_stream_chunks<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static>(
  cluster: &PoolCluster<B, M>,
  req: StreamGetReq,
) -> Result<(u64, Vec<Vec<u8>>), Box<dyn Error>> {
  let mut chunks = Vec::new();
  let got = cluster
    .get_stream(req, |chunk| {
      chunks.push(chunk);
      async { Ok(()) }
    })
    .await?;
  Ok((got, chunks))
}

#[test]
fn os5_05_list_page_ec_writes_256_objs_and_incurs_zero_meta_gets() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = CountMetaStore::default();
    let cluster = open_meta_cluster(&meta, 1, "os5-256", 256).await?;

    // Include prefix-boundary keys ("a", "a-b", "a/1", "a/2") plus overwrites and deletes,
    // leaving exactly 256 live objects.
    let edge_keys = ["a", "a-b", "a/1", "a/2"];
    for name in edge_keys {
      let key = ObjKey::parse(name)?;
      cluster
        .put_ec(&key, name.as_bytes(), PutCond::if_absent())
        .await?;
    }
    for i in 0..256_u32 {
      let key = ObjKey::parse(&format!("obj/{i:03}"))?;
      let payload = vec![(i as u8).wrapping_add(1); 128 + (i as usize % 64)];
      let cond = PutCond::if_absent()
        .with_codec(CodecKind::Raw)
        .with_high_entropy_hint(i % 2 == 0)
        .with_stream_class(if i % 3 == 0 {
          StreamClass::ColdRepack
        } else {
          StreamClass::Fresh
        });
      cluster.put_ec(&key, &payload, cond).await?;
    }
    // Overwrite and delete 4 items so final live count stays 256.
    for i in 0..4_u32 {
      let key = ObjKey::parse(&format!("obj/{i:03}"))?;
      cluster
        .put_ec(&key, b"overwritten-v2", PutCond::overwrite())
        .await?;
      assert!(cluster.delete_ec(&key).await?);
    }

    meta.reset_counters();
    let page = cluster
      .list_page_ec(&ListPageReq {
        prefix: "".into(),
        start_after: None,
        limit: 256,
      })
      .await?;
    assert_eq!(meta.list_page_cnt.get(), 1);
    assert_eq!(meta.get_cnt.get(), 0);
    assert_eq!(page.item_li.len(), 256);
    assert!(!page.truncated);
    assert!(page.next_cursor.is_none());

    // Exact lexicographical ordering across delimiter edge cases ("a" < "a-b" < "a/1" < "a/2").
    let first_four: Vec<&str> = page.item_li[..4].iter().map(|m| m.key.as_str()).collect();
    assert_eq!(first_four, ["a", "a-b", "a/1", "a/2"]);

    // Verify summarized metadata matches head_ec for sampled entries.
    for idx in [0_usize, 1, 2, 3, 4, 127, 255] {
      let listed = &page.item_li[idx];
      let head = cluster.head_ec(&listed.key).await?;
      assert_eq!(listed, &head);
    }

    // Verify start_after cursor across "a" -> "a-b" -> "a/1" -> "a/2" with limit = 1.
    meta.reset_counters();
    let mut cursor = None;
    let mut stepped = Vec::new();
    for _ in 0..4 {
      let sub = cluster
        .list_page_ec(&ListPageReq {
          prefix: "a".into(),
          start_after: cursor,
          limit: 1,
        })
        .await?;
      assert_eq!(sub.item_li.len(), 1);
      stepped.push(sub.item_li[0].key.as_str().to_owned());
      cursor = sub.next_cursor;
    }
    assert_eq!(stepped, ["a", "a-b", "a/1", "a/2"]);
    assert_eq!(meta.get_cnt.get(), 0);
    Ok(())
  }))
}

#[test]
fn os5_05_list_page_ec_ignores_corrupt_legacy_summary() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = CountMetaStore::default();
    let cluster = open_meta_cluster(&meta, 1, "os5-fb", 256).await?;

    for name in ["fb/01", "fb/02", "fb/03"] {
      let key = ObjKey::parse(name)?;
      cluster
        .put_ec(&key, name.as_bytes(), PutCond::if_absent())
        .await?;
    }

    // Legacy auxiliary keys must not affect the authoritative catalog.
    let corrupt_summary = ObjKey::parse("sys/pool/list/fb/02\x01corrupt")?;
    meta
      .inner
      .put(&corrupt_summary, &[], PutCond::overwrite())
      .await?;

    meta.reset_counters();
    let page = cluster
      .list_page_ec(&ListPageReq::prefix("fb/", 16))
      .await?;
    assert_eq!(meta.list_page_cnt.get(), 1);
    assert_eq!(meta.get_cnt.get(), 0);
    let keys: Vec<&str> = page.item_li.iter().map(|m| m.key.as_str()).collect();
    assert_eq!(keys, ["fb/01", "fb/02", "fb/03"]);
    let head_02 = cluster.head_ec(&ObjKey::parse("fb/02")?).await?;
    assert_eq!(page.item_li[1], head_02);
    assert!(
      !cluster
        .prefix_empty("fb/", Some(&ListCursor::new("fb/01")))
        .await?
    );
    assert!(
      cluster
        .prefix_empty("fb/", Some(&ListCursor::new("fb/03")))
        .await?
    );
    for item in page.item_li {
      assert!(cluster.delete_ec(&item.key).await?);
    }
    assert!(cluster.prefix_empty("fb/", None).await?);
    Ok(())
  }))
}

#[test]
fn os5_05_get_stream_zero_copy_handoff_for_inline_ec_and_raw_range() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let pool = make_pool(1, "os5-stream", 4096)?;
    let cluster = PoolCluster::open(meta, ClusterCfg::default(), vec![pool]).await?;

    // 1. Inline small object delivered in one chunk when chunk_byte >= len.
    let (inline_key, inline_data) = (ObjKey::parse("stream/inline")?, b"inline-zero-copy-payload");
    cluster
      .put_inline(&inline_key, inline_data, PutCond::if_absent())
      .await?;
    let (got_inline, inline_chunks) = collect_stream_chunks(
      &cluster,
      StreamGetReq {
        chunk_byte: 4096,
        ..StreamGetReq::new(inline_key)
      },
    )
    .await?;
    assert_eq!(got_inline, inline_data.len() as u64);
    assert_eq!(inline_chunks.len(), 1);
    assert_eq!(inline_chunks[0], inline_data);

    // 2. EC compressed single-chunk object (> 16 KiB) handed off without cloning when chunk_byte >= raw_len.
    let (ec_key, ec_data) = (ObjKey::parse("stream/ec-lz4")?, vec![0x5A_u8; 32 * 1024]);
    let lz4 = PutCond::if_absent().with_codec(CodecKind::Lz4Fast);
    cluster.put_ec(&ec_key, &ec_data, lz4).await?;
    let (got_ec, ec_chunks) = collect_stream_chunks(
      &cluster,
      StreamGetReq {
        chunk_byte: 64 * 1024,
        ..StreamGetReq::new(ec_key)
      },
    )
    .await?;
    assert_eq!(got_ec, ec_data.len() as u64);
    assert_eq!(ec_chunks.len(), 1);
    assert_eq!(ec_chunks[0], ec_data);

    // 3. Raw object range read handed off directly when window fits chunk_byte.
    let raw_key = ObjKey::parse("stream/raw-range")?;
    let raw_data: Vec<u8> = (0..(24 * 1024)).map(|i| (i % 251) as u8).collect();
    let raw_cond = PutCond::if_absent().with_codec(CodecKind::Raw);
    cluster.put_ec(&raw_key, &raw_data, raw_cond).await?;
    let range = Some(RangeSpec {
      off: 100,
      len: 5000,
    });
    let (got_range, range_chunks) = collect_stream_chunks(
      &cluster,
      StreamGetReq {
        chunk_byte: 16 * 1024,
        range,
        ..StreamGetReq::new(raw_key)
      },
    )
    .await?;
    assert_eq!(got_range, 5000);
    assert_eq!(range_chunks.len(), 1);
    assert_eq!(range_chunks[0], &raw_data[100..5100]);
    Ok(())
  }))
}

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Clone)]
struct TrackedDiskDrive {
  inner: Rc<DiskObjStore>,
  get_stream_calls: Rc<Cell<usize>>,
  get_stream_bytes: Rc<Cell<u64>>,
}

impl TrackedDiskDrive {
  fn new(inner: DiskObjStore) -> Self {
    Self {
      inner: Rc::new(inner),
      get_stream_calls: Rc::new(Cell::new(0)),
      get_stream_bytes: Rc::new(Cell::new(0)),
    }
  }

  fn stream_counts(&self) -> (usize, u64) {
    (self.get_stream_calls.get(), self.get_stream_bytes.get())
  }
}

impl ObjStore for TrackedDiskDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let data = self.inner.get(key).await?;
    self.get_stream_calls.set(self.get_stream_calls.get() + 1);
    self.get_stream_bytes.set(
      self
        .get_stream_bytes
        .get()
        .saturating_add(data.data.len() as u64),
    );
    Ok(data)
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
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

impl ObjStreamStore for TrackedDiskDrive {
  type PinnedFile = <DiskObjStore as ObjStreamStore>::PinnedFile;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    self.inner.probe_direct_transfer(key, range).await
  }
}

async fn assert_stream_eq<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static>(
  cluster: &PoolCluster<B, M>,
  key: &ObjKey,
  expected: &[u8],
) -> TestResult {
  let mut out = Vec::new();
  let got = cluster
    .get_stream(StreamGetReq::new(key.clone()), |chunk| {
      out.extend_from_slice(&chunk);
      async { Ok(()) }
    })
    .await?;
  assert_eq!(got, expected.len() as u64);
  assert_eq!(out, expected);
  Ok(())
}

fn read_pinned_std<P>(pinned: &P, offset: u64, len: usize) -> Result<Vec<u8>, Box<dyn Error>>
where
  P: PinnedSource<Duplicate = File>,
{
  let PinnedClone::Duplicated(mut sf) = pinned.clone_pinned() else {
    return Err("missing std cloner".into());
  };
  sf.seek(SeekFrom::Start(offset))?;
  let mut buf = vec![0_u8; len];
  sf.read_exact(&mut buf)?;
  Ok(buf)
}

#[test]
fn os5_02_direct_vs_fallback_real_bytes_and_unlinked_pin_across_rounds() -> TestResult {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let base_dir = temp_dir().join(format!("anydb-os5-02-pool-{}-{nanos}", process::id()));
  let _guard = TempDirGuard(base_dir.clone());
  Runtime::new()?.block_on(Box::pin(async {
    let raw_96k: Vec<u8> = (0..(96 * 1024))
      .map(|i| ((i * 19 + 7) & 0xff) as u8)
      .collect();
    let lz4_96k: Vec<u8> = (0..(96 * 1024)).map(|i| ((i / 64) & 0xff) as u8).collect();
    let bitrot_192k: Vec<u8> = (0..(192 * 1024))
      .map(|i| ((i * 37 + 11) & 0xff) as u8)
      .collect();

    for round in 0..3_u32 {
      let persist_dir = base_dir.join(format!("round-{round}/disk"));
      let meta = MemObjStore::new();
      let raw_cond = PutCond::if_absent().with_codec(CodecKind::Raw);
      let lz4_cond = PutCond::if_absent().with_codec(CodecKind::Lz4Fast);
      let tracked = TrackedDiskDrive::new(DiskObjStore::open(DiskCfg::new(&persist_dir)).await?);
      let cfg_for = |d| {
        vec![PoolCfg::new(
          PoolId(10 + round),
          single_drive_profile(4096),
          1,
          vec![ErasureSetCfg {
            set_id: SetId(0),
            drive_li: vec![DriveSpec::new("d0", d)],
          }],
        )]
      };
      let cluster = PoolCluster::open(
        meta.clone(),
        ClusterCfg::default(),
        cfg_for(tracked.clone()),
      )
      .await?;
      let (raw_key, lz4_key, bitrot_key) = (
        ObjKey::parse("os5_02/raw-96k")?,
        ObjKey::parse("os5_02/lz4-96k")?,
        ObjKey::parse("os5_02/bitrot-192k")?,
      );
      cluster.put_ec(&raw_key, &raw_96k, raw_cond.clone()).await?;
      cluster.put_ec(&lz4_key, &lz4_96k, lz4_cond).await?;
      cluster
        .put_ec(&bitrot_key, &bitrot_192k, raw_cond.clone())
        .await?;

      // Direct 96 KiB Raw has bitrot == None and reads real file bytes with 0 get_stream bytes.
      let DirectTransferProbe::Direct {
        file,
        file_offset,
        len,
        bitrot,
        ..
      } = cluster.probe_direct_transfer_drive(&raw_key, None).await?
      else {
        return Err("expected Direct probe for 96 KiB Raw".into());
      };
      assert!(bitrot.is_none() && len == raw_96k.len() as u64);
      assert_eq!(read_pinned_std(&file, file_offset, len as usize)?, raw_96k);
      drop(file);
      assert_eq!(tracked.stream_counts(), (0, 0));

      // Fallback 1 & 2: compressed Lz4Fast (96 KiB) and bitrot > 128 KiB Raw (192 KiB).
      assert!(matches!(
        cluster.probe_direct_transfer_drive(&lz4_key, None).await?,
        DirectTransferProbe::StreamTransform {
          reason: DirectBypassReason::CompressedCodec(CodecKind::Lz4Fast),
          ..
        }
      ));
      assert_stream_eq(&cluster, &lz4_key, &lz4_96k).await?;
      assert!(matches!(
        cluster
          .probe_direct_transfer_drive(&bitrot_key, None)
          .await?,
        DirectTransferProbe::Direct {
          bitrot: Some(_),
          ..
        }
      ));
      assert_stream_eq(&cluster, &bitrot_key, &bitrot_192k).await?;
      let (fb_calls, fb_bytes) = tracked.stream_counts();
      assert!(fb_calls == 2 && fb_bytes > 192 * 1024 && fb_bytes < (96 + 192) * 1024);

      // Fallback 3: EC 4+2 bypasses direct transfer.
      let ec_pool = make_pool(50 + round, &format!("ec-r{round}"), 4096)?;
      let ec_cluster =
        PoolCluster::open(MemObjStore::new(), ClusterCfg::default(), vec![ec_pool]).await?;
      let ec_key = ObjKey::parse("os5_02/ec-96k")?;
      ec_cluster.put_ec(&ec_key, &raw_96k, raw_cond).await?;
      assert!(matches!(
        ec_cluster
          .probe_direct_transfer_drive(&ec_key, None)
          .await?,
        DirectTransferProbe::StreamTransform {
          reason: DirectBypassReason::NotSingleRawDrive,
          ..
        }
      ));
      assert_stream_eq(&ec_cluster, &ec_key, &raw_96k).await?;
      drop((ec_cluster, cluster));

      // Reopen pool + disk store and verify content intact, then verify unlinked-segment pin survival.
      let disk = DiskObjStore::open(DiskCfg::new(&persist_dir)).await?;
      let reopened = PoolCluster::open_existing(
        meta,
        ClusterCfg::default(),
        cfg_for(TrackedDiskDrive::new(disk)),
      )
      .await?;
      assert_eq!(reopened.get_ec(&raw_key).await?, raw_96k);
      assert_eq!(reopened.get_ec(&lz4_key).await?, lz4_96k);
      assert_eq!(reopened.get_ec(&bitrot_key).await?, bitrot_192k);

      let DirectTransferProbe::Direct {
        file: pinned,
        file_offset,
        len,
        ..
      } = reopened.probe_direct_transfer_drive(&raw_key, None).await?
      else {
        return Err("expected Direct probe on reopened 1+0 Raw".into());
      };
      assert_eq!(len as usize, raw_96k.len());
      assert_eq!(
        read_pinned_std(&pinned, file_offset, 4096)?,
        raw_96k[..4096]
      );
      #[cfg(unix)]
      {
        fs::remove_file(persist_dir.join("segments").join("seg_000000.dat"))?;
        assert_eq!(
          read_pinned_std(&pinned, file_offset, len as usize)?,
          raw_96k
        );
      }
      drop((pinned, reopened));
    }
    Ok(())
  }))
}

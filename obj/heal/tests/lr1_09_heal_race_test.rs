//! LR1_09 acceptance tests: `BitrotHealer` must abort writeback when the catalog liveness
//! callback reports the extent was replaced or deleted after shard reads.

use std::{
  cell::Cell,
  error::Error as StdError,
  future::{Future, ready},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_heal::{
  BitrotHealer, HealCfg, HealDeduplicator, HealErr, WindowHealCfg, WindowHealReq,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PinnedClone, PinnedSource, PutCond, RangeSpec, StreamGetReq,
  StreamPutInit,
};
use anydb_spi_type::Epoch;
use ec_stripe::{EcCodec, EcProfile};
use hio::Runtime;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

#[derive(Clone, Default)]
struct CountingStore {
  inner: MemObjStore,
  put_cnt: Rc<Cell<usize>>,
  put_stream_cnt: Rc<Cell<usize>>,
}

impl ObjStore for CountingStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.put_cnt.set(self.put_cnt.get() + 1);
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
    self.inner.delete(key, cond).await
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

struct DummyPinned;

impl PinnedSource for DummyPinned {
  type Duplicate = ();

  fn clone_pinned(&self) -> PinnedClone<Self::Duplicate> {
    PinnedClone::Unsupported
  }
}

impl ObjStreamStore for CountingStore {
  type PinnedFile = DummyPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.put_stream_cnt.set(self.put_stream_cnt.get() + 1);
    let mut buf = Vec::new();
    while let Some(chunk) = next_chunk().await? {
      buf.extend_from_slice(&chunk);
    }
    self.inner.put(&init.key, &buf, init.cond).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    let data = self.inner.get(&req.key).await?.data;
    let total = data.len() as u64;
    on_chunk(data).await?;
    Ok(total)
  }
}

async fn seed_4p2(
  codec: &EcCodec,
  prefix: &str,
  payload: &[u8],
) -> TestResult<(Vec<CountingStore>, Vec<ObjKey>)> {
  let shards = codec.encode(payload)?;
  let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
  let mut drives = Vec::with_capacity(shards.len());
  let mut keys = Vec::with_capacity(shards.len());
  for (idx, shard) in shards.into_iter().enumerate() {
    let drv = CountingStore::default();
    let key = ObjKey::parse(&format!("{prefix}/s{idx}"))?;
    drv.inner.put(&key, &shard, cond.clone()).await?;
    drives.push(drv);
    keys.push(key);
  }
  Ok((drives, keys))
}

#[test]
fn lr1_09_heal_windowed_aborts_put_stream_when_no_longer_live() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let profile = EcProfile::new(4, 2, 4096)?;
    let codec = EcCodec::new(profile)?;
    let payload: Vec<u8> = (0..16 * 1024).map(|i| ((i * 7) % 251) as u8).collect();
    let (drives, keys) = seed_4p2(&codec, "lr1_09/win", &payload).await?;
    drives[2].inner.delete(&keys[2], DeleteCond::any()).await?;

    let checked = Rc::new(Cell::new(false));
    let flag = Rc::clone(&checked);
    let healer = BitrotHealer::new(codec, HealCfg::default()).with_live_check(move || {
      flag.set(true);
      ready(Ok(false))
    });
    let mut req = WindowHealReq {
      drive_li: &drives,
      shard_key_li: &keys,
      orig_len: payload.len() as u64,
      stored_crc32c: None,
      generation: 1,
      resume_shard_off: 0,
    };
    let mut dedup = HealDeduplicator::new(16);
    let err = healer
      .heal_object_windowed(&mut req, WindowHealCfg::default(), &mut dedup)
      .await
      .expect_err("non-live extent must abort windowed writeback");
    assert!(matches!(err, HealErr::Obj(_)), "unexpected error: {err:?}");
    assert!(checked.get());
    assert_eq!(drives[2].put_stream_cnt.get(), 0);
    assert_eq!(drives[2].put_cnt.get(), 0);
    assert!(matches!(
      drives[2].inner.head(&keys[2]).await,
      Err(ObjErr::NotFound)
    ));
    Ok(())
  }))
}

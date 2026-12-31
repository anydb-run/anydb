//! Tests for bounded concurrent WAL segment fetching and ordered replay recovery.

use core::{cell::Cell, future::Future};
use std::{error::Error, rc::Rc, time::Duration};

use anydb_kv_format::{CodecKind, FormatErr, WalOp, encode_wal_batch_ref};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
use hio_exec::sleep;

#[derive(Clone, Default)]
struct ParallelWalObj {
  inner: MemObjStore,
  inflight: Rc<Cell<usize>>,
  peak_inflight: Rc<Cell<usize>>,
  invert_delay: Rc<Cell<bool>>,
  omit_tail_in_list: Rc<Cell<Option<u64>>>,
}

impl ParallelWalObj {
  fn wal_seq_from_key(key: &ObjKey) -> Option<u64> {
    let (_, seq_str) = key.as_str().rsplit_once("/wal/")?;
    seq_str.parse::<u64>().ok()
  }
}

impl ObjStreamStore for ParallelWalObj {
  type PinnedFile = UnsupportedPinned;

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
}

impl ObjStore for ParallelWalObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let is_wal = key.as_str().contains("/wal/");
    if is_wal {
      let cur = self.inflight.get() + 1;
      self.inflight.set(cur);
      if cur > self.peak_inflight.get() {
        self.peak_inflight.set(cur);
      }
      if self.invert_delay.get()
        && let Some(seq) = Self::wal_seq_from_key(key)
      {
        // Delay earlier sequences longer so out-of-order completion is exercised.
        let delay_ms = 26_u64.saturating_sub(seq).max(1);
        sleep(Duration::from_millis(delay_ms)).await;
      }
    }
    let res = self.inner.get(key).await;
    if is_wal {
      self.inflight.set(self.inflight.get().saturating_sub(1));
    }
    res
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
    let mut page = self.inner.list_page(req).await?;
    if let Some(omit_seq) = self.omit_tail_in_list.get() {
      let suffix = format!("/wal/{omit_seq:020}");
      page.item_li.retain(|m| !m.key.as_str().ends_with(&suffix));
    }
    Ok(page)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn seed_wal_seg(obj: &ParallelWalObj, shard_id: u64, seq: u64) -> Result<(), Box<dyn Error>> {
  let ops = vec![
    WalOp::put(b"hot".to_vec(), format!("v_{seq}").into_bytes()),
    WalOp::put(
      format!("k_{seq:02}").into_bytes(),
      format!("v_{seq}").into_bytes(),
    ),
  ];
  let payload = encode_wal_batch_ref(&[(seq, ops.as_slice())], CodecKind::Raw)?;
  let key = ObjKey::parse(&format!("shard/{shard_id}/wal/{seq:020}"))?;
  obj
    .inner
    .put(
      &key,
      &payload,
      PutCond::fence(format!("shard:{shard_id}"), Epoch(1)),
    )
    .await?;
  Ok(())
}

async fn open_shard(
  shard_id: u64,
  epoch: u64,
  obj: ParallelWalObj,
) -> Result<LsmEngine<ParallelWalObj, PlatDriver, MockHybridCache>, LsmErr> {
  let mut cfg = LsmCfg::new(shard_id, Epoch(epoch));
  cfg.scope = format!("shard:{shard_id}").into_boxed_str();
  cfg.durability = DurabilityMode::AsyncBatch;
  let cache = MockHybridCache::new(MockCacheCfg::default());
  LsmEngine::open_with_cache(cfg, obj, cache).await
}

#[hio::test]
async fn parallel_wal_fetch_replays_strictly_in_sequence_order() -> Result<(), Box<dyn Error>> {
  let obj = ParallelWalObj::default();
  obj.invert_delay.set(true);
  for seq in 1_u64..=24 {
    seed_wal_seg(&obj, 71, seq).await?;
  }

  let eng = open_shard(71, 2, obj.clone()).await?;
  let peak = obj.peak_inflight.get();
  assert!(
    peak > 1 && peak <= 16,
    "expected bounded concurrency in 2..=16, got {peak}"
  );
  assert_eq!(eng.durable_wal_seq(), 24);
  assert_eq!(eng.get(b"hot").await?, Some(b"v_24".to_vec()));
  for seq in 1_u64..=24 {
    let key = format!("k_{seq:02}");
    let val = format!("v_{seq}").into_bytes();
    assert_eq!(eng.get(key.as_bytes()).await?, Some(val));
  }
  Ok(())
}

#[hio::test]
async fn parallel_wal_fetch_preserves_gap_and_verify_absent_errors() -> Result<(), Box<dyn Error>> {
  // 1. Sequence gap between listed WAL segments still surfaces WalSequence.
  let gap_obj = ParallelWalObj::default();
  seed_wal_seg(&gap_obj, 72, 1).await?;
  seed_wal_seg(&gap_obj, 72, 3).await?;
  let gap_res = open_shard(72, 2, gap_obj).await;
  assert!(matches!(
    gap_res,
    Err(LsmErr::WalSequence {
      expected: 2,
      actual: 3
    })
  ));

  // 2. Omitted tail segment in listing is still caught by verify_absent.
  let omit_obj = ParallelWalObj::default();
  omit_obj.omit_tail_in_list.set(Some(3));
  seed_wal_seg(&omit_obj, 73, 1).await?;
  seed_wal_seg(&omit_obj, 73, 2).await?;
  seed_wal_seg(&omit_obj, 73, 3).await?;
  let omit_res = open_shard(73, 2, omit_obj).await;
  assert!(matches!(
    omit_res,
    Err(LsmErr::Format(FormatErr::InvalidBlock(_)))
  ));
  Ok(())
}

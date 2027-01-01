//! Regression tests for `QueueDispatcher::push_round` lag shedding without timer resets
//! from fast-shard queue progress.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, HealthCfg, PoolCfg, PoolCluster};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::{time::sleep, yield_now};

#[derive(Clone, Default)]
struct StaggeredStreamDrive {
  inner: MemObjStore,
  chunk_delays_ms: Rc<RefCell<Vec<u64>>>,
  stream_chunks: Rc<Cell<usize>>,
  chunk1_at: Rc<Cell<Option<Instant>>>,
  chunk4_at: Rc<Cell<Option<Instant>>>,
}

impl StaggeredStreamDrive {
  fn set_chunk_delays(&self, delays: &[u64]) {
    let mut guard = self.chunk_delays_ms.borrow_mut();
    guard.clear();
    guard.extend_from_slice(delays);
  }

  fn reset_stream_stats(&self) {
    self.stream_chunks.set(0);
    self.chunk1_at.set(None);
    self.chunk4_at.set(None);
  }
}

impl ObjStore for StaggeredStreamDrive {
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
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for StaggeredStreamDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let idx = Rc::new(Cell::new(0_usize));
    self
      .inner
      .put_stream(init, || {
        let chunk_fut = next_chunk();
        let idx = Rc::clone(&idx);
        let delays = Rc::clone(&self.chunk_delays_ms);
        let stream_chunks = Rc::clone(&self.stream_chunks);
        let chunk1_at = Rc::clone(&self.chunk1_at);
        let chunk4_at = Rc::clone(&self.chunk4_at);
        async move {
          let piece = chunk_fut.await?;
          if piece.is_some() {
            let cur = idx.get();
            idx.set(cur + 1);
            stream_chunks.set(cur + 1);
            if cur == 1 && chunk1_at.get().is_none() {
              chunk1_at.set(Some(Instant::now()));
            }
            if cur == 4 && chunk4_at.get().is_none() {
              chunk4_at.set(Some(Instant::now()));
            }
            let delay_ms = delays.borrow().get(cur).copied().unwrap_or(0);
            if delay_ms > 0 {
              sleep(Duration::from_millis(delay_ms)).await;
            }
          }
          Ok(piece)
        }
      })
      .await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

async fn make_4p2_cluster(
  slow_threshold_ms: u64,
  read_timeout_ms: u64,
) -> (
  PoolCluster<StaggeredStreamDrive, MemObjStore>,
  Vec<StaggeredStreamDrive>,
) {
  let profile = EcProfile::new(4, 2, 4096).unwrap();
  let drives: Vec<StaggeredStreamDrive> = (0..6).map(|_| StaggeredStreamDrive::default()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, drv)| DriveSpec::new(format!("sq-d{i}"), drv.clone()))
    .collect();
  let pool_cfg = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  let cluster_cfg = ClusterCfg {
    read_timeout: Duration::from_millis(read_timeout_ms),
    health: HealthCfg {
      slow_threshold: Duration::from_millis(slow_threshold_ms),
      degraded_threshold: 4,
      trip_threshold: 8,
      cooldown: Duration::from_secs(10),
    },
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::open(MemObjStore::new(), cluster_cfg, vec![pool_cfg])
    .await
    .unwrap();
  (cluster, drives)
}

fn make_pack_items(count: usize, item_len: usize, seed: u8) -> Vec<Vec<u8>> {
  let mut page = [0_u8; 4096];
  (0..count)
    .map(|idx| {
      for (off, byte) in page.iter_mut().enumerate() {
        *byte = seed.wrapping_add(((idx * 17 + off) & 0xff) as u8);
      }
      let mut out = Vec::with_capacity(item_len);
      while out.len() < item_len {
        let take = (item_len - out.len()).min(page.len());
        out.extend_from_slice(&page[..take]);
      }
      out
    })
    .collect()
}

#[hio::test]
async fn fast_shard_notify_does_not_reset_slow_shard_shed_deadline() {
  let (cluster, drives) = make_4p2_cluster(500, 2_000).await;
  let warm_payload = vec![0x3a_u8; 2048];
  for i in 0..8_u32 {
    let key = ObjKey::parse(&format!("sq/warm-{i}")).unwrap();
    cluster
      .put_ec(
        &key,
        &warm_payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
  }

  // With 0ms warm-up P95, adaptive write tail window converges to the 15ms floor.
  // Drives 0..=3 release chunk 0 at 5ms so `can_shed_slots(&[4, 5])` starts at ~5ms.
  // Drives 1..=4 then emit staggered `space.notify_one()` every <=10ms up to 70ms;
  // lag_sleep must NOT reset on those fast-shard wakeups.
  drives[0].set_chunk_delays(&[5]);
  drives[1].set_chunk_delays(&[5, 10, 25]);
  drives[2].set_chunk_delays(&[5, 20, 25]);
  drives[3].set_chunk_delays(&[5, 30, 25]);
  drives[4].set_chunk_delays(&[18, 27, 25]);
  drives[5].set_chunk_delays(&[350]);
  for d in &drives {
    d.reset_stream_stats();
  }

  let items_bufs = make_pack_items(16, 1024 * 1024, 0x11);
  let items: Vec<(u64, &[u8])> = items_bufs
    .iter()
    .enumerate()
    .map(|(i, b)| (i as u64 + 1, b.as_slice()))
    .collect();
  let pack_key = ObjKey::parse("sq/lag-shed-fast-notify").unwrap();

  // Yield after synchronous buffer allocation so the executor refreshes its wheel clock
  // before chunk delays and `lag_sleep` are armed.
  yield_now().await;
  let sealed = cluster
    .put_ec_packed_batch_with_refs(&pack_key, 101, &items, PutCond::if_absent())
    .await
    .unwrap();

  let chunk1_at = drives[0]
    .chunk1_at
    .get()
    .expect("drive 0 must receive streamed chunk 1");
  let shed_elapsed = drives[0]
    .chunk4_at
    .get()
    .expect("drive 0 must receive streamed chunk 4")
    .saturating_duration_since(chunk1_at);
  assert!(
    shed_elapsed < Duration::from_millis(45),
    "chunk 4 delayed to {shed_elapsed:?} after chunk 1; fast-shard notify reset lag_sleep"
  );
  assert_eq!(
    drives[5].stream_chunks.get(),
    1,
    "stalled drive 5 must be shed after its first chunk"
  );
  assert_eq!(cluster.pending_repair_cnt(), 1);
  for (idx, nref) in sealed.needles.iter().enumerate() {
    assert_eq!(
      cluster
        .get_ec_packed_needle_at(&pack_key, *nref)
        .await
        .unwrap(),
      items_bufs[idx]
    );
  }
}

#[hio::test]
async fn recovered_slot_keeps_remaining_budget_and_quorum_blocks_premature_shed() {
  // Cold tail window is 50ms. Drive 4 stalls 25ms (< 50ms) and must recover cleanly;
  // drive 5 stalls 350ms and must be shed around ~50ms rather than 25 + 50ms.
  let (cluster, drives) = make_4p2_cluster(500, 2_000).await;
  drives[0].set_chunk_delays(&[2]);
  drives[1].set_chunk_delays(&[2, 10, 15]);
  drives[2].set_chunk_delays(&[2, 20, 15]);
  drives[3].set_chunk_delays(&[2, 30, 15]);
  drives[4].set_chunk_delays(&[25]);
  drives[5].set_chunk_delays(&[350]);
  for d in &drives {
    d.reset_stream_stats();
  }

  let items_bufs = make_pack_items(16, 1024 * 1024, 0x42);
  let items: Vec<(u64, &[u8])> = items_bufs
    .iter()
    .enumerate()
    .map(|(i, b)| (i as u64 + 1, b.as_slice()))
    .collect();
  let key_recover = ObjKey::parse("sq/partial-recover").unwrap();

  yield_now().await;
  let sealed = cluster
    .put_ec_packed_batch_with_refs(&key_recover, 202, &items, PutCond::if_absent())
    .await
    .unwrap();
  let chunk1_at = drives[0]
    .chunk1_at
    .get()
    .expect("drive 0 must receive streamed chunk 1");
  let shed_elapsed = drives[0]
    .chunk4_at
    .get()
    .expect("drive 0 must receive streamed chunk 4")
    .saturating_duration_since(chunk1_at);
  assert!(
    shed_elapsed >= Duration::from_millis(45),
    "drive 5 shed fired too early ({shed_elapsed:?}) before original 50ms window"
  );
  assert!(
    shed_elapsed < Duration::from_millis(70),
    "drive 5 shed waited {shed_elapsed:?} after chunk 1 instead of keeping original 50ms window"
  );
  assert!(
    drives[4].stream_chunks.get() > 4,
    "recovered drive 4 must finish full stream instead of being shed"
  );
  assert_eq!(drives[5].stream_chunks.get(), 1);
  assert_eq!(
    cluster
      .get_ec_packed_needle_at(&key_recover, sealed.needles[0])
      .await
      .unwrap(),
    items_bufs[0]
  );

  // When 3 of 6 drives are blocked (`needed = 4`), `can_shed_slots` is false so none
  // may be shed until drive 3 recovers (even after its 40ms > 15ms warmed window).
  let (q_cluster, q_drives) = make_4p2_cluster(500, 2_000).await;
  let warm = vec![0x7c_u8; 2048];
  for i in 0..8_u32 {
    let key = ObjKey::parse(&format!("sq/q-warm-{i}")).unwrap();
    q_cluster
      .put_ec(&key, &warm, PutCond::if_absent().with_codec(CodecKind::Raw))
      .await
      .unwrap();
  }
  q_drives[3].set_chunk_delays(&[45]);
  q_drives[4].set_chunk_delays(&[350]);
  q_drives[5].set_chunk_delays(&[350]);

  let small_items = make_pack_items(16, 1024 * 1024, 0x77);
  let q_items: Vec<(u64, &[u8])> = small_items
    .iter()
    .enumerate()
    .map(|(i, b)| (i as u64 + 1, b.as_slice()))
    .collect();
  let key_quorum = ObjKey::parse("sq/quorum-hold").unwrap();
  yield_now().await;
  let q_sealed = q_cluster
    .put_ec_packed_batch_with_refs(&key_quorum, 303, &q_items, PutCond::if_absent())
    .await
    .unwrap();
  assert!(
    q_drives[3].stream_chunks.get() > 4,
    "drive 3 must not be shed while 3 drives are blocked (< quorum 4)"
  );
  assert_eq!(q_drives[4].stream_chunks.get(), 1);
  assert_eq!(q_drives[5].stream_chunks.get(), 1);
  assert_eq!(
    q_cluster
      .get_ec_packed_needle_at(&key_quorum, q_sealed.needles[15])
      .await
      .unwrap(),
    small_items[15]
  );
}

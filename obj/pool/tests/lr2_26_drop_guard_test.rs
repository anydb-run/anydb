//! LR2_26 regression tests: drop guard for unpublished and obsolete EC extents on cancelled
//! futures across unary, streaming, packed, compaction, and relocation write paths.

use core::{
  cell::Cell,
  error::Error,
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  cell::RefCell,
  io::{Error as IoError, ErrorKind},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PackWriteItem, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq,
  StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::Runtime;
use hio_exec::yield_now;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type TestCluster = PoolCluster<BlockDrive, FaultMeta>;

const OBJ_ENTRY_PREFIX: &str = "sys/pool/obj/";
const GC_UNPUB_PREFIX: &str = "sys/pool/gc/0/";
const GC_OBSOLETE_PREFIX: &str = "sys/pool/gc/1/";
const HANDOFF_PREFIX: &str = "sys/pool/handoff/";
const GRACE: Duration = Duration::from_secs(30);
const MAX_DROP_GC_QUEUE: usize = 4096;

#[derive(Clone, Default)]
struct DriveFault {
  hang_puts: bool,
  hang_streams: bool,
  hits: usize,
  stream_hits: usize,
}

#[derive(Clone)]
struct BlockDrive {
  inner: MemObjStore,
  fault: Rc<RefCell<DriveFault>>,
}

impl BlockDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      fault: Rc::new(RefCell::new(DriveFault::default())),
    }
  }

  fn set_hang_puts(&self, hang: bool) {
    self.fault.borrow_mut().hang_puts = hang;
  }

  fn set_hang_streams(&self, hang: bool) {
    self.fault.borrow_mut().hang_streams = hang;
  }

  fn reset_faults(&self) {
    let mut f = self.fault.borrow_mut();
    f.hang_puts = false;
    f.hang_streams = false;
    f.hits = 0;
    f.stream_hits = 0;
  }

  fn hits(&self) -> usize {
    self.fault.borrow().hits
  }

  fn stream_hits(&self) -> usize {
    self.fault.borrow().stream_hits
  }
}

impl ObjStore for BlockDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let hang = {
      let mut f = self.fault.borrow_mut();
      f.hits += 1;
      f.hang_puts
    };
    if hang {
      return poll_fn(|_| Poll::<ObjResult<ObjMeta>>::Pending).await;
    }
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

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for BlockDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let hang = {
      let mut f = self.fault.borrow_mut();
      f.stream_hits += 1;
      f.hang_streams
    };
    if hang {
      return poll_fn(|_| Poll::<ObjResult<ObjMeta>>::Pending).await;
    }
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

#[derive(Clone, Default)]
enum ObjPutMode {
  #[default]
  Normal,
  HangBeforeWrite,
  HangAfterWrite,
}

#[derive(Default)]
struct MetaFaultState {
  obj_put_mode: ObjPutMode,
  hang_obj_get: bool,
  reject_gc_put: bool,
  reject_handoff_put: bool,
}

#[derive(Clone)]
struct FaultMeta {
  inner: MemObjStore,
  state: Rc<RefCell<MetaFaultState>>,
}

impl FaultMeta {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      state: Rc::new(RefCell::new(MetaFaultState::default())),
    }
  }

  fn set_obj_put_mode(&self, mode: ObjPutMode) {
    self.state.borrow_mut().obj_put_mode = mode;
  }

  fn set_hang_obj_get(&self, hang: bool) {
    self.state.borrow_mut().hang_obj_get = hang;
  }

  fn set_gc_reject(&self, reject_gc: bool, reject_handoff: bool) {
    let mut st = self.state.borrow_mut();
    st.reject_gc_put = reject_gc;
    st.reject_handoff_put = reject_handoff;
  }

  fn clear(&self) {
    *self.state.borrow_mut() = MetaFaultState::default();
  }
}

fn io_err(msg: &str) -> ObjErr {
  ObjErr::Io(Box::new(IoError::new(ErrorKind::TimedOut, msg)))
}

impl ObjStore for FaultMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let raw = key.as_str();
    let (reject_gc, reject_handoff, mode) = {
      let st = self.state.borrow();
      (
        st.reject_gc_put,
        st.reject_handoff_put,
        st.obj_put_mode.clone(),
      )
    };
    if reject_gc && raw.starts_with("sys/pool/gc/") {
      return Err(io_err("gc put rejected"));
    }
    if reject_handoff && raw.starts_with(HANDOFF_PREFIX) {
      return Err(io_err("handoff put rejected"));
    }
    if raw.starts_with(OBJ_ENTRY_PREFIX) {
      match mode {
        ObjPutMode::Normal => {}
        ObjPutMode::HangBeforeWrite => {
          return poll_fn(|_| Poll::<ObjResult<ObjMeta>>::Pending).await;
        }
        ObjPutMode::HangAfterWrite => {
          let _ = self.inner.put(key, data, cond).await?;
          return poll_fn(|_| Poll::<ObjResult<ObjMeta>>::Pending).await;
        }
      }
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if self.state.borrow().hang_obj_get && key.as_str().starts_with(OBJ_ENTRY_PREFIX) {
      return poll_fn(|_| Poll::<ObjResult<ObjData>>::Pending).await;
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

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn k(raw: &str) -> TestResult<ObjKey> {
  Ok(ObjKey::parse(raw).map_err(|err| format!("invalid key `{raw}`: {err}"))?)
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn raw_over() -> PutCond {
  PutCond::overwrite().with_codec(CodecKind::Raw)
}

fn make_drives() -> Vec<BlockDrive> {
  (0..3).map(|_| BlockDrive::new()).collect()
}

fn reset_drives(drives: &[BlockDrive]) {
  for d in drives {
    d.reset_faults();
  }
}

fn make_pool_cfg(
  pool_id: u32,
  prefix: &str,
  drives: &[BlockDrive],
) -> TestResult<PoolCfg<BlockDrive>> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("{prefix}-d{i}"), d.clone()))
    .collect();
  Ok(PoolCfg::new(
    PoolId(pool_id),
    EcProfile::new(2, 1, 4096)?,
    100,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  ))
}

async fn open_single_pool(meta: &FaultMeta) -> TestResult<(TestCluster, Vec<BlockDrive>)> {
  let drives = make_drives();
  let cfg = ClusterCfg {
    gc_grace: GRACE,
    ..ClusterCfg::default()
  };
  let cluster =
    PoolCluster::open(meta.clone(), cfg, vec![make_pool_cfg(1, "s1", &drives)?]).await?;
  Ok((cluster, drives))
}

async fn open_two_pool(
  meta: &FaultMeta,
) -> TestResult<(TestCluster, Vec<BlockDrive>, Vec<BlockDrive>)> {
  let p1_drives = make_drives();
  let p2_drives = make_drives();
  let cfg = ClusterCfg {
    gc_grace: GRACE,
    ..ClusterCfg::default()
  };
  let cluster =
    PoolCluster::open(meta.clone(), cfg, vec![make_pool_cfg(1, "p1", &p1_drives)?]).await?;
  let ticket = cluster.preflight_expand(make_pool_cfg(2, "p2", &p2_drives)?)?;
  cluster.commit_expand_persisted(ticket).await?;
  Ok((cluster, p1_drives, p2_drives))
}

async fn prefix_cnt(meta: &MemObjStore, prefix: &str) -> TestResult<usize> {
  Ok(
    meta
      .list_page(&ListPageReq::prefix(prefix, 512))
      .await?
      .item_li
      .len(),
  )
}

async fn count_shards(drives: &[BlockDrive], frag: &str) -> TestResult<usize> {
  let mut total = 0_usize;
  for drv in drives {
    let page = drv.inner.list_page(&ListPageReq::prefix("", 512)).await?;
    total += page
      .item_li
      .iter()
      .filter(|m| m.key.as_str().contains(frag))
      .count();
  }
  Ok(total)
}

fn poll_until_pending<F: Future>(mut fut: Pin<&mut F>, max_polls: usize) -> TestResult {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  for _ in 0..max_polls {
    if matches!(fut.as_mut().poll(&mut cx), Poll::Ready(_)) {
      return Err("expected future to stay pending".into());
    }
  }
  Ok(())
}

async fn drain_unpublished_and_assert_zero(
  cluster: &TestCluster,
  meta: &FaultMeta,
  drives: &[BlockDrive],
  key_frag: &str,
) -> TestResult {
  assert_eq!(cluster.pending_drop_gc_cnt(), 1);
  let replayed = cluster.replay_pending_gc(64).await?;
  assert_eq!(replayed, 1);
  assert_eq!(cluster.pending_drop_gc_cnt(), 0);
  assert_eq!(prefix_cnt(&meta.inner, GC_UNPUB_PREFIX).await?, 1);
  assert_eq!(prefix_cnt(&meta.inner, GC_OBSOLETE_PREFIX).await?, 0);

  // `UnpublishedInflight` requires confirmation across two passes before removing the intent.
  let _ = cluster.run_gc_pass_at(Instant::now(), 64).await?;
  let _ = cluster.run_gc_pass_at(Instant::now(), 64).await?;
  assert_eq!(prefix_cnt(&meta.inner, GC_UNPUB_PREFIX).await?, 0);
  assert_eq!(count_shards(drives, key_frag).await?, 0);
  Ok(())
}

fn run_test<F: Future<Output = TestResult>>(fut: F) -> TestResult {
  Runtime::new()?.block_on(pin!(fut))
}

#[test]
fn lr2_26_drop_write_futures_enqueue_unpublished_and_reclaim() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let (cluster, p1_drives, p2_drives) = open_two_pool(&meta).await?;
    cluster.set_pool_weight_persisted(PoolId(2), 0).await?;
    let payload = vec![0x42_u8; 24 * 1024];

    // 1. put_ec dropped mid-write.
    let k_ec = k("lr2_26/drop-put-ec")?;
    p1_drives[1].set_hang_puts(true);
    {
      let mut fut = pin!(cluster.put_ec(&k_ec, &payload, raw_absent()));
      poll_until_pending(fut.as_mut(), 4)?;
    }
    assert!(p1_drives[0].hits() > 0 && p1_drives[1].hits() > 0);
    assert!(count_shards(&p1_drives, k_ec.as_str()).await? >= 1);
    reset_drives(&p1_drives);
    drain_unpublished_and_assert_zero(&cluster, &meta, &p1_drives, k_ec.as_str()).await?;

    // 2. put_stream dropped mid-write.
    let k_stream = k("lr2_26/drop-put-stream")?;
    p1_drives[1].set_hang_puts(true);
    {
      let piece = Cell::new(Some(payload.clone()));
      let init = StreamPutInit::new(k_stream.clone(), raw_absent());
      let mut fut = pin!(cluster.put_stream(init, || {
        let next = piece.take();
        async move { Ok(next) }
      }));
      poll_until_pending(fut.as_mut(), 4)?;
    }
    assert!(count_shards(&p1_drives, k_stream.as_str()).await? >= 1);
    reset_drives(&p1_drives);
    drain_unpublished_and_assert_zero(&cluster, &meta, &p1_drives, k_stream.as_str()).await?;

    // 3. put_packed_batch (pre-encoded unary) dropped mid-write.
    let k_pack = k("lr2_26/drop-pack-preenc")?;
    p1_drives[1].set_hang_puts(true);
    {
      let items = [(1_u64, payload.as_slice())];
      let mut fut = pin!(cluster.put_ec_packed_batch(&k_pack, 10, &items, raw_absent()));
      poll_until_pending(fut.as_mut(), 4)?;
    }
    assert!(count_shards(&p1_drives, k_pack.as_str()).await? >= 1);
    reset_drives(&p1_drives);
    drain_unpublished_and_assert_zero(&cluster, &meta, &p1_drives, k_pack.as_str()).await?;

    // 4. ObjStore::put_packed_batch (UnaryPackChunkWriter) dropped mid-write.
    let k_pack_obj = k("lr2_26/drop-pack-unary")?;
    p1_drives[1].set_hang_puts(true);
    {
      let items = [PackWriteItem {
        blob_id: 2,
        data: &payload,
      }];
      let mut fut = pin!(ObjStore::put_packed_batch(
        &cluster,
        &k_pack_obj,
        11,
        &items,
        raw_absent(),
      ));
      poll_until_pending(fut.as_mut(), 4)?;
    }
    assert!(count_shards(&p1_drives, k_pack_obj.as_str()).await? >= 1);
    reset_drives(&p1_drives);
    drain_unpublished_and_assert_zero(&cluster, &meta, &p1_drives, k_pack_obj.as_str()).await?;

    // 5. ObjStore::compact_packed_volume (unary branch) dropped mid-write.
    let k_src_small = k("lr2_26/src-small")?;
    let k_dst_unary = k("lr2_26/dst-compact-unary")?;
    let small_items = [(10_u64, payload.as_slice())];
    let _ = cluster
      .put_ec_packed_batch(&k_src_small, 20, &small_items, raw_absent())
      .await?;
    p1_drives[1].set_hang_puts(true);
    {
      let mut fut = pin!(ObjStore::compact_packed_volume(
        &cluster,
        &k_src_small,
        &k_dst_unary,
        21,
        &[10],
        raw_absent(),
      ));
      poll_until_pending(fut.as_mut(), 6)?;
    }
    assert!(count_shards(&p1_drives, k_dst_unary.as_str()).await? >= 1);
    reset_drives(&p1_drives);
    drain_unpublished_and_assert_zero(&cluster, &meta, &p1_drives, k_dst_unary.as_str()).await?;

    // 6. PoolCluster::compact_packed_volume (streaming branch > 4 MiB shard) dropped mid-stream.
    let k_src_big = k("lr2_26/src-big")?;
    let k_dst_stream = k("lr2_26/dst-compact-stream")?;
    let big_item = vec![0x33_u8; 1024 * 1024];
    let big_items: Vec<(u64, &[u8])> = (1..=9_u64).map(|id| (id, big_item.as_slice())).collect();
    let live_ids: Vec<u64> = (1..=9_u64).collect();
    let _ = cluster
      .put_ec_packed_batch(&k_src_big, 30, &big_items, raw_absent())
      .await?;
    p1_drives[1].set_hang_streams(true);
    {
      let mut fut =
        pin!(
          cluster.compact_packed_volume(&k_src_big, &k_dst_stream, 31, &live_ids, raw_absent(),)
        );
      poll_until_pending(fut.as_mut(), 16)?;
    }
    assert!(p1_drives[1].stream_hits() > 0);
    reset_drives(&p1_drives);
    drain_unpublished_and_assert_zero(&cluster, &meta, &p1_drives, k_dst_stream.as_str()).await?;

    // 7. stage_relocate_put dropped mid-write on pool 2.
    cluster.set_pool_weight_persisted(PoolId(2), 100).await?;
    let k_reloc = k("lr2_26/drop-stage-reloc")?;
    p2_drives[1].set_hang_puts(true);
    {
      let mut fut = pin!(cluster.stage_relocate_put(
        &k_reloc,
        &payload,
        raw_over(),
        PoolId(1),
        Some(PoolId(2)),
      ));
      poll_until_pending(fut.as_mut(), 4)?;
    }
    assert!(count_shards(&p2_drives, k_reloc.as_str()).await? >= 1);
    reset_drives(&p2_drives);
    drain_unpublished_and_assert_zero(&cluster, &meta, &p2_drives, k_reloc.as_str()).await?;
    Ok(())
  })
}

#[test]
fn lr2_26_drop_commit_meta_put_uses_obsolete_grace() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let (cluster, p1_drives, p2_drives) = open_two_pool(&meta).await?;
    cluster.set_pool_weight_persisted(PoolId(2), 0).await?;
    let payload = vec![0x55_u8; 24 * 1024];

    // Case A: meta.put hangs before applying; shards stay through 29s and vanish at 30s.
    let k_abort = k("lr2_26/commit-hang-abort")?;
    meta.set_obj_put_mode(ObjPutMode::HangBeforeWrite);
    {
      let mut fut = pin!(cluster.put_ec(&k_abort, &payload, raw_absent()));
      poll_until_pending(fut.as_mut(), 4)?;
    }
    assert_eq!(count_shards(&p1_drives, k_abort.as_str()).await?, 3);
    assert_eq!(cluster.pending_drop_gc_cnt(), 1);
    meta.clear();
    let _ = cluster.replay_pending_gc(64).await?;
    assert_eq!(prefix_cnt(&meta.inner, GC_UNPUB_PREFIX).await?, 0);
    assert_eq!(prefix_cnt(&meta.inner, GC_OBSOLETE_PREFIX).await?, 1);

    let t0 = Instant::now();
    assert_eq!(cluster.run_gc_pass_at(t0, 64).await?.deferred_grace, 1);
    assert_eq!(
      cluster
        .run_gc_pass_at(t0 + Duration::from_secs(29), 64)
        .await?
        .deferred_grace,
      1
    );
    assert_eq!(count_shards(&p1_drives, k_abort.as_str()).await?, 3);
    let swept = cluster.run_gc_pass_at(t0 + GRACE, 64).await?;
    assert_eq!((swept.reclaimed_intents, swept.deleted_shards), (1, 3));
    assert_eq!(count_shards(&p1_drives, k_abort.as_str()).await?, 0);

    // Case B: meta.put actually persisted before hanging; sweep must keep live shards.
    let k_live = k("lr2_26/commit-hang-live")?;
    meta.set_obj_put_mode(ObjPutMode::HangAfterWrite);
    {
      let mut fut = pin!(cluster.put_ec(&k_live, &payload, raw_absent()));
      poll_until_pending(fut.as_mut(), 4)?;
    }
    assert_eq!(cluster.pending_drop_gc_cnt(), 1);
    meta.clear();
    let _ = cluster.replay_pending_gc(64).await?;
    assert_eq!(prefix_cnt(&meta.inner, GC_OBSOLETE_PREFIX).await?, 1);
    let t1 = Instant::now();
    assert_eq!(cluster.run_gc_pass_at(t1, 64).await?.deferred_grace, 1);
    let swept_live = cluster.run_gc_pass_at(t1 + GRACE, 64).await?;
    assert_eq!(
      (swept_live.reclaimed_intents, swept_live.deleted_shards),
      (1, 0)
    );
    assert_eq!(cluster.get_ec(&k_live).await?, payload);
    assert_eq!(count_shards(&p1_drives, k_live.as_str()).await?, 3);

    // Case C: commit_relocate_cas hangs at meta.put without applying.
    cluster.set_pool_weight_persisted(PoolId(2), 100).await?;
    let k_reloc = k("lr2_26/reloc-hang")?;
    cluster.set_pool_weight_persisted(PoolId(2), 0).await?;
    let src_meta = cluster.put_ec(&k_reloc, &payload, raw_absent()).await?;
    cluster.set_pool_weight_persisted(PoolId(2), 100).await?;
    let staged = cluster
      .stage_relocate_put(&k_reloc, &payload, raw_over(), PoolId(1), Some(PoolId(2)))
      .await?;
    meta.set_obj_put_mode(ObjPutMode::HangBeforeWrite);
    {
      let mut fut =
        pin!(cluster.commit_relocate_cas(&k_reloc, PoolId(1), src_meta.version, staged.version,));
      poll_until_pending(fut.as_mut(), 4)?;
    }
    assert_eq!(cluster.pending_drop_gc_cnt(), 1);
    meta.clear();
    let _ = cluster.replay_pending_gc(64).await?;
    assert_eq!(prefix_cnt(&meta.inner, GC_UNPUB_PREFIX).await?, 0);
    assert_eq!(prefix_cnt(&meta.inner, GC_OBSOLETE_PREFIX).await?, 1);
    let t2 = Instant::now();
    assert_eq!(cluster.run_gc_pass_at(t2, 64).await?.deferred_grace, 1);
    assert_eq!(
      cluster
        .run_gc_pass_at(t2 + Duration::from_secs(29), 64)
        .await?
        .deferred_grace,
      1
    );
    assert_eq!(count_shards(&p2_drives, k_reloc.as_str()).await?, 3);
    let swept_reloc = cluster.run_gc_pass_at(t2 + GRACE, 64).await?;
    assert_eq!(
      (swept_reloc.reclaimed_intents, swept_reloc.deleted_shards),
      (1, 3)
    );
    assert_eq!(count_shards(&p2_drives, k_reloc.as_str()).await?, 0);
    assert_eq!(count_shards(&p1_drives, k_reloc.as_str()).await?, 3);
    Ok(())
  })
}

#[test]
fn lr2_26_background_flusher_drains_and_exits_on_drop() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let (cluster, drives) = open_single_pool(&meta).await?;
    assert!(cluster.spawn_drop_gc_flusher());

    let key = k("lr2_26/bg-flush")?;
    let payload = vec![0x66_u8; 24 * 1024];
    drives[1].set_hang_puts(true);
    {
      let mut fut = pin!(cluster.put_ec(&key, &payload, raw_absent()));
      poll_until_pending(fut.as_mut(), 4)?;
    }
    reset_drives(&drives);
    assert_eq!(cluster.pending_drop_gc_cnt(), 1);

    for _ in 0..8 {
      yield_now().await;
      if cluster.pending_drop_gc_cnt() == 0 {
        break;
      }
    }
    assert_eq!(cluster.pending_drop_gc_cnt(), 0);
    assert_eq!(prefix_cnt(&meta.inner, GC_UNPUB_PREFIX).await?, 1);

    drop(cluster);
    for _ in 0..4 {
      yield_now().await;
    }
    Ok(())
  })
}

#[test]
fn lr2_26_edge_cases_fallback_requeue_noop_and_overflow() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let (cluster, drives) = open_single_pool(&meta).await?;
    let payload = vec![0x77_u8; 24 * 1024];

    // 1. enqueue_gc_intent fails, persist_gc_handoff succeeds: no duplicate local queue entry.
    meta.set_gc_reject(true, false);
    cluster.set_drive_online("s1-d1", false);
    cluster.set_drive_online("s1-d2", false);
    let k_fb = k("lr2_26/gc-fallback")?;
    let err = cluster
      .put_ec(&k_fb, &payload, raw_absent())
      .await
      .err()
      .ok_or("expected write failure")?;
    assert!(matches!(err, PoolErr::Obj(ObjErr::Backend(_))));
    assert_eq!(cluster.pending_drop_gc_cnt(), 0);
    assert_eq!(prefix_cnt(&meta.inner, HANDOFF_PREFIX).await?, 1);
    cluster.set_drive_online("s1-d1", true);
    cluster.set_drive_online("s1-d2", true);
    meta.clear();

    // 2. Both gc and handoff fail during flush: item is requeued and retried cleanly.
    let k_retry = k("lr2_26/flush-retry")?;
    drives[1].set_hang_puts(true);
    {
      let mut fut = pin!(cluster.put_ec(&k_retry, &payload, raw_absent()));
      poll_until_pending(fut.as_mut(), 4)?;
    }
    reset_drives(&drives);
    meta.set_gc_reject(true, true);
    let flush_err = cluster
      .flush_drop_gc_queue(64)
      .await
      .err()
      .ok_or("expected flush failure when both gc and handoff reject")?;
    assert!(matches!(flush_err, PoolErr::Obj(ObjErr::Io(_))));
    assert_eq!(cluster.pending_drop_gc_cnt(), 1);
    meta.clear();
    assert_eq!(cluster.flush_drop_gc_queue(64).await?, 1);
    assert_eq!(cluster.pending_drop_gc_cnt(), 0);
    assert_eq!(prefix_cnt(&meta.inner, GC_UNPUB_PREFIX).await?, 1);

    // 3. put_inline dropped during meta.put creates no GC work.
    let k_inline = k("lr2_26/drop-inline")?;
    meta.set_obj_put_mode(ObjPutMode::HangBeforeWrite);
    {
      let mut fut = pin!(cluster.put_inline(&k_inline, b"tiny", raw_absent()));
      poll_until_pending(fut.as_mut(), 4)?;
    }
    meta.clear();
    assert_eq!(cluster.pending_drop_gc_cnt(), 0);

    // 4. put_ec cancelled before first shard write creates no GC work.
    let k_early = k("lr2_26/drop-before-shard")?;
    meta.set_hang_obj_get(true);
    {
      let mut fut = pin!(cluster.put_ec(&k_early, &payload, raw_absent()));
      poll_until_pending(fut.as_mut(), 4)?;
    }
    meta.clear();
    assert_eq!(cluster.pending_drop_gc_cnt(), 0);

    // 5. Queue overflow increments drop_gc_overflow_cnt without growing past cap.
    drives[0].set_hang_puts(true);
    let total = MAX_DROP_GC_QUEUE + 1;
    for idx in 0..total {
      let key = k(&format!("lr2_26/ovf-{idx}"))?;
      let mut fut = pin!(cluster.put_ec(&key, &payload, raw_absent()));
      poll_until_pending(fut.as_mut(), 4)?;
    }
    reset_drives(&drives);
    assert_eq!(cluster.pending_drop_gc_cnt(), MAX_DROP_GC_QUEUE);
    assert_eq!(cluster.drop_gc_overflow_cnt(), 1);
    Ok(())
  })
}

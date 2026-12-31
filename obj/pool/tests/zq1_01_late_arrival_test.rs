//! ZQ1_01 regression tests: GC confirmation when failed shard writes arrive late.

use std::{
  cell::{Cell, RefCell},
  future::{poll_fn, ready},
  mem::take,
  rc::Rc,
  task::{Poll, Waker},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, GcPassStats, PoolCfg, PoolCluster};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamPutInit,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use byte_b64::B64_ORD;
use ec_stripe::EcProfile;
use hio::{Runtime, spawn_local, yield_now};
use icode::Decode;

const POOL_ID: u32 = 1;
const SET_ID: u32 = 0;
const DRIVE_CNT: usize = 6;
const PAYLOAD_BYTE: usize = 24 * 1024;
const COMPACT_SMALL: &[u8; 37] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WriteEvent {
  pool_id: u32,
  set_id: u32,
  drive_idx: usize,
  version: u64,
  chunk_idx: usize,
  shard_idx: usize,
}

fn read_compact_u64(raw: &str, pos: &mut usize) -> Option<u64> {
  let bytes = raw.as_bytes();
  let b = *bytes.get(*pos)?;
  *pos += 1;
  if let Some(idx) = COMPACT_SMALL.iter().position(|&c| c == b) {
    return Some(idx as u64);
  }
  if !(b'a'..=b'k').contains(&b) {
    return None;
  }
  let digits = usize::from(b - b'a') + 1;
  let mut val = 0_u64;
  for _ in 0..digits {
    let d = *bytes.get(*pos)?;
    *pos += 1;
    let idx = B64_ORD.iter().position(|&c| c == d)?;
    val = (val << 6) | idx as u64;
  }
  Some(val)
}

fn parse_write_event(key: &ObjKey, drive_idx: usize) -> Option<WriteEvent> {
  let raw = key.as_str().strip_prefix('p')?;
  let mut pos = 0_usize;
  let pool_id = read_compact_u64(raw, &mut pos)? as u32;
  let set_id = read_compact_u64(raw, &mut pos)? as u32;
  let version = read_compact_u64(raw, &mut pos)?;
  let marker = *raw.as_bytes().get(pos)?;
  pos += 1;
  let chunk_idx = match marker {
    b'o' => 0_usize,
    b'c' => read_compact_u64(raw, &mut pos)? as usize,
    _ => return None,
  };
  if raw.as_bytes().get(pos) != Some(&b'/') {
    return None;
  }
  pos += 1;
  let tail = &raw[pos..];
  pos += tail.rfind('/')? + 1;
  let shard_idx = read_compact_u64(raw, &mut pos)? as usize;
  if pos != raw.len() {
    return None;
  }
  Some(WriteEvent {
    pool_id,
    set_id,
    drive_idx,
    version,
    chunk_idx,
    shard_idx,
  })
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Decode)]
enum TestGcOrigin {
  #[default]
  Unpublished,
  Obsolete,
  UnpublishedInflight,
  UnpublishedConfirmed,
}

#[derive(Decode)]
struct TestGcIntent {
  pool_id: u32,
  set_id: u32,
  version: u64,
  chunk_cnt: u32,
  key: String,
  #[icode(default)]
  origin: TestGcOrigin,
}

struct GcIntentView {
  origin: TestGcOrigin,
  version: u64,
  chunk_cnt: u32,
}

#[derive(Default)]
struct WriteBarrier {
  open: Cell<bool>,
  event_li: RefCell<Vec<WriteEvent>>,
  waker_li: RefCell<Vec<Waker>>,
}

impl WriteBarrier {
  fn open(&self) {
    if self.open.get() {
      return;
    }
    self.open.set(true);
    let woken_li = take(&mut *self.waker_li.borrow_mut());
    for waker in woken_li {
      waker.wake();
    }
  }

  fn record(&self, event: WriteEvent) {
    self.event_li.borrow_mut().push(event);
  }

  fn clear(&self) {
    self.open.set(false);
    self.event_li.borrow_mut().clear();
  }

  fn recorded_event_li(&self) -> Vec<WriteEvent> {
    self.event_li.borrow().clone()
  }

  async fn wait(&self) {
    poll_fn(|cx| {
      if self.open.get() {
        Poll::Ready(())
      } else {
        self.waker_li.borrow_mut().push(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PutMode {
  Normal,
  DeferThenFail,
  DeferThenWait,
  FailImmediate,
  LostReply,
}

struct DriveState {
  idx: usize,
  mode: Cell<PutMode>,
  barrier: Rc<WriteBarrier>,
}

#[derive(Clone)]
struct CountingDrive {
  inner: MemObjStore,
  state: Rc<DriveState>,
}

impl CountingDrive {
  fn new(idx: usize, barrier: Rc<WriteBarrier>) -> Self {
    Self {
      inner: MemObjStore::new(),
      state: Rc::new(DriveState {
        idx,
        mode: Cell::new(PutMode::Normal),
        barrier,
      }),
    }
  }
}

fn spawn_deferred_put(
  inner: &MemObjStore,
  barrier: &Rc<WriteBarrier>,
  key: &ObjKey,
  data: &[u8],
  cond: PutCond,
) {
  let (inner, barrier) = (inner.clone(), Rc::clone(barrier));
  let (key, data) = (key.clone(), data.to_vec());
  spawn_local(async move {
    barrier.wait().await;
    let _ = inner.put(&key, &data, cond).await;
  });
}

impl ObjStore for CountingDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if let Some(event) = parse_write_event(key, self.state.idx) {
      self.state.barrier.record(event);
    }
    match self.state.mode.get() {
      PutMode::Normal => self.inner.put(key, data, cond).await,
      PutMode::FailImmediate => Err(ObjErr::Backend("injected early shard failure".into())),
      PutMode::LostReply => {
        self.inner.put(key, data, cond).await?;
        Err(ObjErr::Backend("injected lost shard reply".into()))
      }
      PutMode::DeferThenFail => {
        spawn_deferred_put(&self.inner, &self.state.barrier, key, data, cond);
        Err(ObjErr::Backend("injected late shard failure".into()))
      }
      PutMode::DeferThenWait => {
        spawn_deferred_put(&self.inner, &self.state.barrier, key, data, cond);
        self.state.barrier.wait().await;
        Err(ObjErr::Cancelled)
      }
    }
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

struct Fixture {
  meta: MemObjStore,
  barrier: Rc<WriteBarrier>,
  drive_li: Vec<CountingDrive>,
}

fn fixture() -> Fixture {
  let barrier = Rc::new(WriteBarrier::default());
  let drive_li = (0..DRIVE_CNT)
    .map(|idx| CountingDrive::new(idx, Rc::clone(&barrier)))
    .collect();
  Fixture {
    meta: MemObjStore::new(),
    barrier,
    drive_li,
  }
}

fn make_pool(drive_li: &[CountingDrive]) -> PoolCfg<CountingDrive> {
  let spec_li = drive_li
    .iter()
    .enumerate()
    .map(|(idx, drv)| DriveSpec::new(format!("zq1-d{idx}"), drv.clone()))
    .collect();
  PoolCfg::new(
    PoolId(POOL_ID),
    EcProfile::new(4, 2, 4096).unwrap(),
    1,
    vec![ErasureSetCfg {
      set_id: SetId(SET_ID),
      drive_li: spec_li,
    }],
  )
}

async fn open_cluster(
  meta: &MemObjStore,
  drive_li: &[CountingDrive],
  cfg: ClusterCfg,
) -> PoolCluster<CountingDrive, MemObjStore> {
  PoolCluster::open(meta.clone(), cfg, vec![make_pool(drive_li)])
    .await
    .unwrap()
}

fn set_all_mode(drive_li: &[CountingDrive], mode: PutMode) {
  for drv in drive_li {
    drv.state.mode.set(mode);
  }
}

fn set_mode_li(drive_li: &[CountingDrive], mode_li: &[PutMode; DRIVE_CNT]) {
  for (drv, &mode) in drive_li.iter().zip(mode_li) {
    drv.state.mode.set(mode);
  }
}

async fn count_shard(drive: &MemObjStore, key: &ObjKey) -> usize {
  let mut cursor = None;
  let mut total = 0_usize;
  loop {
    let page = drive
      .list_page(&ListPageReq {
        prefix: "".into(),
        start_after: cursor,
        limit: 256,
      })
      .await
      .unwrap();
    total += page
      .item_li
      .iter()
      .filter(|m| m.key.as_str().contains(key.as_str()))
      .count();
    if !page.truncated || page.next_cursor.is_none() {
      break;
    }
    cursor = page.next_cursor;
  }
  total
}

async fn assert_drive_shard_li(drive_li: &[CountingDrive], key: &ObjKey, want: &[usize]) {
  assert_eq!(want.len(), drive_li.len());
  for (drive, &want_cnt) in drive_li.iter().zip(want) {
    assert_eq!(count_shard(&drive.inner, key).await, want_cnt);
  }
}

async fn wait_drive_shard_li(drive_li: &[CountingDrive], key: &ObjKey, want: &[usize]) {
  let mut reached = false;
  for _ in 0..4096 {
    let mut matched = true;
    for (drive, &want_cnt) in drive_li.iter().zip(want) {
      if count_shard(&drive.inner, key).await != want_cnt {
        matched = false;
        break;
      }
    }
    if matched {
      reached = true;
      break;
    }
    yield_now().await;
  }
  assert!(reached, "deferred shard writes did not land");
}

async fn gc_intent_li(meta: &MemObjStore) -> Vec<GcIntentView> {
  let page = meta
    .list_page(&ListPageReq::prefix("sys/pool/gc/", 64))
    .await
    .unwrap();
  let mut out = Vec::with_capacity(page.item_li.len());
  for item in &page.item_li {
    let obj = meta.get(&item.key).await.unwrap();
    let body = &obj.data[6..obj.data.len() - 4];
    let intent: TestGcIntent = icode::decode(body).unwrap();
    assert_eq!(intent.pool_id, POOL_ID);
    assert_eq!(intent.set_id, SET_ID);
    assert!(item.key.as_str().starts_with("sys/pool/gc/0/"));
    assert!(intent.key.starts_with("zq1/"));
    out.push(GcIntentView {
      origin: intent.origin,
      version: intent.version,
      chunk_cnt: intent.chunk_cnt,
    });
  }
  out
}

async fn sole_gc_intent(meta: &MemObjStore) -> GcIntentView {
  let mut intent_li = gc_intent_li(meta).await;
  assert_eq!(intent_li.len(), 1);
  intent_li.remove(0)
}

async fn assert_no_live_entry(meta: &MemObjStore, key: &ObjKey) {
  let ekey = ObjKey::parse(&format!("sys/pool/obj/{}", key.as_str())).unwrap();
  assert!(matches!(meta.head(&ekey).await, Err(ObjErr::NotFound)));
}

async fn fail_put(
  cluster: &PoolCluster<CountingDrive, MemObjStore>,
  key: &ObjKey,
  api: FailApi,
  payload: &[u8],
) -> bool {
  match api {
    FailApi::Stream => {
      let init = StreamPutInit::new(key.clone(), PutCond::if_absent().with_codec(CodecKind::Raw));
      let mut piece = Some(payload.to_vec());
      cluster
        .put_stream(init, || ready(Ok(piece.take())))
        .await
        .is_ok()
    }
    FailApi::Ec => cluster
      .put_ec(
        key,
        payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .is_ok(),
  }
}

#[derive(Clone, Copy)]
enum FailApi {
  Stream,
  Ec,
}

fn assert_write_event_li(event_li: &[WriteEvent], want_drive_li: &[usize], want_version: u64) {
  assert_eq!(event_li.len(), want_drive_li.len());
  for (idx, ev) in event_li.iter().enumerate() {
    assert_eq!(ev.pool_id, POOL_ID);
    assert_eq!(ev.set_id, SET_ID);
    assert_eq!(ev.drive_idx, want_drive_li[idx]);
    assert_eq!(ev.shard_idx, want_drive_li[idx]);
    assert_eq!(ev.version, want_version);
    assert_eq!(ev.chunk_idx, 0);
  }
}

fn assert_stats(stats: GcPassStats, want: (usize, usize, usize, usize)) {
  assert_eq!(
    (
      stats.scanned,
      stats.reclaimed_intents,
      stats.retry_later,
      stats.deleted_shards
    ),
    want
  );
}

async fn run_late_arrival(f: &Fixture, api: FailApi, release_before_sweep: bool) {
  let live_key = ObjKey::parse("zq1/late-live").unwrap();
  let live_data = vec![0xA5_u8; PAYLOAD_BYTE];
  let live_version = {
    let cluster = open_cluster(&f.meta, &f.drive_li, ClusterCfg::default()).await;
    cluster
      .put_ec(
        &live_key,
        &live_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    cluster.head_ec(&live_key).await.unwrap().version
  };

  for round in 0..3_usize {
    let cluster = open_cluster(&f.meta, &f.drive_li, ClusterCfg::default()).await;
    f.barrier.clear();
    set_all_mode(&f.drive_li, PutMode::DeferThenFail);
    let late_key = ObjKey::parse(&format!("zq1/late-key-{round}")).unwrap();
    let payload = vec![0x5A_u8.wrapping_add(round as u8); PAYLOAD_BYTE];
    assert!(!fail_put(&cluster, &late_key, api, &payload).await);

    let event_li = f.barrier.recorded_event_li();
    let late_version = event_li.first().unwrap().version;
    assert_ne!(late_version, live_version);
    assert_write_event_li(&event_li, &[0, 1, 2, 3, 4, 5], late_version);
    assert_no_live_entry(&f.meta, &late_key).await;
    let intent = sole_gc_intent(&f.meta).await;
    assert_eq!(intent.origin, TestGcOrigin::Unpublished);
    assert_eq!(intent.version, late_version);
    assert_eq!(intent.chunk_cnt, 1);

    if release_before_sweep {
      f.barrier.open();
      wait_drive_shard_li(&f.drive_li, &late_key, &[1; DRIVE_CNT]).await;
      let swept = cluster.run_gc_pass(64).await.unwrap();
      assert_stats(swept, (1, 1, 0, DRIVE_CNT));
      drop(cluster);
      let reopened = open_cluster(&f.meta, &f.drive_li, ClusterCfg::default()).await;
      assert_eq!(reopened.run_gc_pass(64).await.unwrap().scanned, 0);
      assert_eq!(reopened.get_ec(&live_key).await.unwrap(), live_data);
    } else {
      let round1 = cluster.run_gc_pass(64).await.unwrap();
      assert_stats(round1, (1, 0, 1, 0));
      assert_eq!(
        sole_gc_intent(&f.meta).await.origin,
        TestGcOrigin::UnpublishedConfirmed
      );
      f.barrier.open();
      wait_drive_shard_li(&f.drive_li, &late_key, &[1; DRIVE_CNT]).await;
      drop(cluster);
      let reopened = open_cluster(&f.meta, &f.drive_li, ClusterCfg::default()).await;
      let round2 = reopened.run_gc_pass(64).await.unwrap();
      assert_stats(round2, (1, 1, 0, DRIVE_CNT));
      assert_eq!(reopened.run_gc_pass(64).await.unwrap().scanned, 0);
      assert_eq!(reopened.get_ec(&live_key).await.unwrap(), live_data);
    }
    set_all_mode(&f.drive_li, PutMode::Normal);
    assert_drive_shard_li(&f.drive_li, &late_key, &[0; DRIVE_CNT]).await;
    assert_drive_shard_li(&f.drive_li, &live_key, &[1; DRIVE_CNT]).await;
    assert!(gc_intent_li(&f.meta).await.is_empty());
  }
}

#[test]
fn zq1_01_late_arrival_confirms_then_cleans_for_stream_and_ec() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    for api in [FailApi::Stream, FailApi::Ec] {
      for release_before_sweep in [false, true] {
        let f = fixture();
        run_late_arrival(&f, api, release_before_sweep).await;
      }
    }
  }));
}

#[test]
fn zq1_01_partial_fast_and_cancelled_inflight_confirm_and_clean_late_shard() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let f = fixture();
    // Budget 2 requires all 6 acks, so d5's failure aborts while d3/d4 are pending.
    let cfg = ClusterCfg {
      fault_domain_budget: 2,
      ..ClusterCfg::default()
    };
    let cluster = open_cluster(&f.meta, &f.drive_li, cfg).await;
    let key = ObjKey::parse("zq1/partial").unwrap();
    let payload = vec![0x3C_u8; PAYLOAD_BYTE];
    set_mode_li(
      &f.drive_li,
      &[
        PutMode::Normal,
        PutMode::Normal,
        PutMode::Normal,
        PutMode::DeferThenWait,
        PutMode::DeferThenWait,
        PutMode::FailImmediate,
      ],
    );
    assert!(
      cluster
        .put_ec(
          &key,
          &payload,
          PutCond::if_absent().with_codec(CodecKind::Raw)
        )
        .await
        .is_err()
    );

    let event_li = f.barrier.recorded_event_li();
    let late_version = event_li.first().unwrap().version;
    assert_write_event_li(&event_li, &[0, 1, 2, 3, 4, 5], late_version);
    assert_no_live_entry(&f.meta, &key).await;
    let intent = sole_gc_intent(&f.meta).await;
    assert_eq!(intent.origin, TestGcOrigin::UnpublishedInflight);
    assert_eq!(intent.version, late_version);

    let round1 = cluster.run_gc_pass(64).await.unwrap();
    assert_stats(round1, (1, 0, 1, 3));
    assert_eq!(
      sole_gc_intent(&f.meta).await.origin,
      TestGcOrigin::UnpublishedConfirmed
    );
    assert_drive_shard_li(&f.drive_li, &key, &[0; DRIVE_CNT]).await;

    f.barrier.open();
    wait_drive_shard_li(&f.drive_li, &key, &[0, 0, 0, 1, 1, 0]).await;
    drop(cluster);
    let reopened = open_cluster(&f.meta, &f.drive_li, cfg).await;
    let round2 = reopened.run_gc_pass(64).await.unwrap();
    assert_stats(round2, (1, 1, 0, 2));
    assert!(gc_intent_li(&f.meta).await.is_empty());
    assert_drive_shard_li(&f.drive_li, &key, &[0; DRIVE_CNT]).await;
    assert_no_live_entry(&f.meta, &key).await;
  }));
}

#[test]
fn zq1_01_overwrite_late_stream_cleans_new_version_and_preserves_live() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let f = fixture();
    let cluster = open_cluster(&f.meta, &f.drive_li, ClusterCfg::default()).await;
    let key = ObjKey::parse("zq1/overwrite").unwrap();
    let v1_data = vec![0x11_u8; PAYLOAD_BYTE];
    let v2_data = vec![0x22_u8; PAYLOAD_BYTE];
    let v1 = cluster
      .put_ec(
        &key,
        &v1_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    f.barrier.clear();
    set_all_mode(&f.drive_li, PutMode::DeferThenFail);
    let init = StreamPutInit::new(key.clone(), PutCond::overwrite().with_codec(CodecKind::Raw));
    let mut piece = Some(v2_data);
    assert!(
      cluster
        .put_stream(init, || ready(Ok(piece.take())))
        .await
        .is_err()
    );

    let event_li = f.barrier.recorded_event_li();
    let v2_version = event_li.first().unwrap().version;
    assert!(v2_version > v1.version);
    assert_write_event_li(&event_li, &[0, 1, 2, 3, 4, 5], v2_version);
    let intent = sole_gc_intent(&f.meta).await;
    assert_eq!(intent.origin, TestGcOrigin::Unpublished);
    assert_eq!(intent.version, v2_version);
    assert_eq!(cluster.head_ec(&key).await.unwrap().version, v1.version);
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v1_data);
    assert_drive_shard_li(&f.drive_li, &key, &[1; DRIVE_CNT]).await;

    let round1 = cluster.run_gc_pass(64).await.unwrap();
    assert_stats(round1, (1, 0, 1, 0));
    assert_eq!(
      sole_gc_intent(&f.meta).await.origin,
      TestGcOrigin::UnpublishedConfirmed
    );
    assert_drive_shard_li(&f.drive_li, &key, &[1; DRIVE_CNT]).await;

    f.barrier.open();
    wait_drive_shard_li(&f.drive_li, &key, &[2; DRIVE_CNT]).await;
    drop(cluster);
    let reopened = open_cluster(&f.meta, &f.drive_li, ClusterCfg::default()).await;
    let round2 = reopened.run_gc_pass(64).await.unwrap();
    assert_stats(round2, (1, 1, 0, DRIVE_CNT));
    assert_eq!(reopened.get_ec(&key).await.unwrap(), v1_data);
    assert_eq!(reopened.head_ec(&key).await.unwrap().version, v1.version);
    assert_drive_shard_li(&f.drive_li, &key, &[1; DRIVE_CNT]).await;
    assert!(gc_intent_li(&f.meta).await.is_empty());
  }));
}

async fn run_landed_convergence(mode: PutMode) {
  let f = fixture();
  let cluster = open_cluster(&f.meta, &f.drive_li, ClusterCfg::default()).await;
  let key = ObjKey::parse("zq1/converge").unwrap();
  let payload = vec![0x4D_u8; PAYLOAD_BYTE];
  set_all_mode(&f.drive_li, mode);
  assert!(
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw)
      )
      .await
      .is_err()
  );
  assert_no_live_entry(&f.meta, &key).await;
  let intent = sole_gc_intent(&f.meta).await;
  assert_eq!(intent.origin, TestGcOrigin::Unpublished);
  let landed_one = usize::from(mode == PutMode::LostReply);
  assert_drive_shard_li(&f.drive_li, &key, &[landed_one; DRIVE_CNT]).await;

  if mode == PutMode::LostReply {
    let first = cluster.run_gc_pass(64).await.unwrap();
    assert_stats(first, (1, 1, 0, DRIVE_CNT));
    assert_eq!(cluster.run_gc_pass(64).await.unwrap().scanned, 0);
  } else {
    let first = cluster.run_gc_pass(64).await.unwrap();
    assert_stats(first, (1, 0, 1, 0));
    assert_eq!(
      sole_gc_intent(&f.meta).await.origin,
      TestGcOrigin::UnpublishedConfirmed
    );
    let second = cluster.run_gc_pass(64).await.unwrap();
    assert_stats(second, (1, 1, 0, 0));
    assert_eq!(cluster.run_gc_pass(64).await.unwrap().scanned, 0);
  }
  assert_drive_shard_li(&f.drive_li, &key, &[0; DRIVE_CNT]).await;
  assert!(gc_intent_li(&f.meta).await.is_empty());
}

#[test]
fn zq1_01_undelivered_and_lost_reply_converge_by_landed_shard() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    run_landed_convergence(PutMode::FailImmediate).await;
    run_landed_convergence(PutMode::LostReply).await;
  }));
}

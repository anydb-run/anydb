//! IF262 and ZQ1_01 regression tests: bounded-window shard deletion and late-arrival GC barriers.

use core::future::{Future, poll_fn, ready};
use std::{
  cell::{Cell, RefCell},
  mem::take,
  rc::Rc,
  task::{Poll, Waker},
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, GcBoundedOutcome, GcPassBudget,
  GcPassStats, PoolCfg, PoolCluster,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use byte_b64::B64_ORD;
use crc32c_simd::crc32c;
use ec_stripe::EcProfile;
use hio::{Runtime, spawn_local, yield_now};
use icode::Encode;

// Matches `CONCURRENT_BATCH_MAX` (`INLINE_SLOTS = 16`) in `obj/pool/src/hedged.rs`.
const EXPECTED_WINDOW_MAX: usize = 16;
const C_SMALL: &[u8; 37] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";

type TestCluster = PoolCluster<CountingDrive, MemObjStore>;

fn k(raw: &str) -> ObjKey {
  ObjKey::parse(raw).unwrap()
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn st(s: GcPassStats) -> (usize, usize, usize, usize) {
  (
    s.scanned,
    s.reclaimed_intents,
    s.retry_later,
    s.deleted_shards,
  )
}

fn assert_peak(stats: &DeleteStats) {
  assert_eq!(
    (stats.inflight.get(), stats.peak_inflight.get()),
    (0, EXPECTED_WINDOW_MAX)
  );
}

fn push_u64(out: &mut String, mut v: u64) {
  if v < C_SMALL.len() as u64 {
    out.push(char::from(C_SMALL[v as usize]));
    return;
  }
  let (mut buf, mut len) = ([0_u8; 11], 0_usize);
  while v > 0 {
    buf[len] = B64_ORD[(v & 63) as usize];
    v >>= 6;
    len += 1;
  }
  out.push(char::from(b'a' + (len as u8 - 1)));
  for &b in buf[..len].iter().rev() {
    out.push(char::from(b));
  }
}

fn shard_key(ver: u64, chunk: usize, key: &ObjKey, shard: usize) -> ObjKey {
  let mut raw = String::with_capacity(24 + key.as_str().len());
  raw.push_str("p0-");
  push_u64(&mut raw, ver);
  if chunk == 0 {
    raw.push('o');
  } else {
    raw.push('c');
    push_u64(&mut raw, chunk as u64);
  }
  raw.push('/');
  raw.push_str(key.as_str());
  raw.push('/');
  push_u64(&mut raw, shard as u64);
  k(&raw)
}

// Wire variant indices must match `GcOrigin` in `obj/pool/src/gc/intent.rs`.
#[derive(Default, Encode)]
enum TestGcOrigin {
  #[default]
  Unpublished,
  Obsolete,
}

#[derive(Encode)]
struct TestGcIntent {
  pool_id: u32,
  set_id: u32,
  version: u64,
  chunk_cnt: u32,
  key: String,
  origin: TestGcOrigin,
  next_chunk_idx: u32,
}

async fn insert_gc_intent(
  meta: &MemObjStore,
  key: &ObjKey,
  version: u64,
  chunk_cnt: u32,
  origin: TestGcOrigin,
) -> ObjKey {
  let bucket = u8::from(matches!(origin, TestGcOrigin::Obsolete));
  let mut raw = b"PGCI\x02\x00".to_vec();
  raw.extend(icode::encode(&TestGcIntent {
    pool_id: 1,
    set_id: 0,
    version,
    chunk_cnt,
    key: key.as_str().to_owned(),
    origin,
    next_chunk_idx: 0,
  }));
  raw.extend_from_slice(&crc32c(&raw).to_le_bytes());
  let gkey = k(&format!(
    "sys/pool/gc/{bucket}/{version:016x}/{}",
    key.as_str()
  ));
  meta.put(&gkey, &raw, raw_absent()).await.unwrap();
  gkey
}

#[derive(Default)]
struct Flag {
  set: Cell<bool>,
  waker: RefCell<Option<Waker>>,
}

impl Flag {
  fn signal(&self) {
    self.set.set(true);
    if let Some(w) = self.waker.borrow_mut().take() {
      w.wake();
    }
  }
  async fn wait(&self) {
    poll_fn(|cx| {
      if self.set.get() {
        Poll::Ready(())
      } else {
        *self.waker.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }
}

#[derive(Default)]
struct DeleteStats {
  inflight: Cell<usize>,
  peak_inflight: Cell<usize>,
  total_deletes: Cell<usize>,
  yield_on_delete: Cell<bool>,
}

impl DeleteStats {
  fn reset(&self) {
    self.inflight.set(0);
    self.peak_inflight.set(0);
    self.total_deletes.set(0);
  }
}

struct InflightGuard<'a>(&'a Cell<usize>);
impl Drop for InflightGuard<'_> {
  fn drop(&mut self) {
    self.0.set(self.0.get().saturating_sub(1));
  }
}

#[derive(Default)]
struct WriteBarrier {
  open: Cell<bool>,
  started: Cell<usize>,
  waker_li: RefCell<Vec<Waker>>,
}

impl WriteBarrier {
  fn release(&self) {
    if !self.open.replace(true) {
      for w in take(&mut *self.waker_li.borrow_mut()) {
        w.wake();
      }
    }
  }

  fn reset(&self) {
    self.open.set(false);
    self.started.set(0);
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

#[derive(Clone)]
struct CountingDrive {
  inner: MemObjStore,
  stats: Rc<DeleteStats>,
  fail_key: Rc<RefCell<Option<ObjKey>>>,
  barrier: Option<Rc<WriteBarrier>>,
  defer_puts: Rc<Cell<bool>>,
}

impl CountingDrive {
  fn new(stats: Rc<DeleteStats>, barrier: Option<Rc<WriteBarrier>>) -> Self {
    Self {
      inner: MemObjStore::new(),
      stats,
      fail_key: Rc::new(RefCell::new(None)),
      barrier,
      defer_puts: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for CountingDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.defer_puts.get()
      && let Some(barrier) = &self.barrier
    {
      barrier.started.set(barrier.started.get() + 1);
      let (inner, barrier, k, bytes) = (
        self.inner.clone(),
        Rc::clone(barrier),
        key.clone(),
        data.to_vec(),
      );
      spawn_local(async move {
        barrier.wait().await;
        let _ = inner.put(&k, &bytes, cond).await;
      });
      return Err(ObjErr::Backend("injected late shard error".into()));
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
    let s = &self.stats;
    let cur = s.inflight.get() + 1;
    s.inflight.set(cur);
    s.peak_inflight.set(s.peak_inflight.get().max(cur));
    let _guard = InflightGuard(&s.inflight);
    s.total_deletes.set(s.total_deletes.get() + 1);
    if s.yield_on_delete.get() {
      let mut yielded = false;
      poll_fn(|cx| {
        if yielded {
          Poll::Ready(())
        } else {
          yielded = true;
          cx.waker().wake_by_ref();
          Poll::Pending
        }
      })
      .await;
    }
    if self.fail_key.borrow().as_ref() == Some(key) {
      return Err(ObjErr::Backend("injected shard delete error".into()));
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn open_cluster(meta: &MemObjStore, drives: &[CountingDrive]) -> TestCluster {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("gc-d{i}"), d.clone()))
    .collect();
  let pool = PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, 4096).unwrap(),
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool])
    .await
    .unwrap()
}

async fn count_drive_shards(drive: &MemObjStore, key_fragment: &str) -> usize {
  let (mut cursor, mut total) = (None, 0_usize);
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
      .filter(|m| m.key.as_str().contains(key_fragment))
      .count();
    if !page.truncated || page.next_cursor.is_none() {
      return total;
    }
    cursor = page.next_cursor;
  }
}

async fn seed_shards(drives: &[CountingDrive], key: &ObjKey, version: u64, chunk_cnt: usize) {
  let cond = raw_absent();
  for c in 0..chunk_cnt {
    for (s, drv) in drives.iter().enumerate() {
      let sk = shard_key(version, c, key, s);
      drv.inner.put(&sk, b"shard", cond.clone()).await.unwrap();
    }
  }
}

fn setup_drives(
  yield_on_delete: bool,
  barrier: Option<&Rc<WriteBarrier>>,
) -> (MemObjStore, Rc<DeleteStats>, Vec<CountingDrive>) {
  let meta = MemObjStore::new();
  let stats = Rc::new(DeleteStats::default());
  stats.yield_on_delete.set(yield_on_delete);
  let drives = (0..6)
    .map(|_| CountingDrive::new(Rc::clone(&stats), barrier.cloned()))
    .collect();
  (meta, stats, drives)
}

async fn gc_cnt(meta: &MemObjStore) -> usize {
  meta
    .list_page(&ListPageReq::prefix("sys/pool/gc/", 64))
    .await
    .unwrap()
    .item_li
    .len()
}

async fn assert_all_drive_shards(drives: &[CountingDrive], frag: &str, want: usize) {
  for drv in drives {
    assert_eq!(count_drive_shards(&drv.inner, frag).await, want);
  }
}

fn run_test(fut: impl Future<Output = ()>) {
  Runtime::new().unwrap().block_on(Box::pin(fut));
}

async fn gc_pass_at(cluster: &TestCluster, now: Instant) -> (usize, usize, usize, usize) {
  st(cluster.run_gc_pass_at(now, 64).await.unwrap())
}

async fn gc_pass_after_grace(cluster: &TestCluster) -> (usize, usize, usize, usize) {
  let t0 = Instant::now();
  let _ = cluster.run_gc_pass_at(t0, 64).await.unwrap();
  gc_pass_at(cluster, t0 + Duration::from_secs(60)).await
}

async fn assert_intent_missing(meta: &MemObjStore, key: &ObjKey) {
  assert!(matches!(meta.head(key).await, Err(ObjErr::NotFound)));
}

async fn put_absent_ok(cluster: &TestCluster, key: &ObjKey, data: &[u8]) {
  assert!(try_put_absent(cluster, key, data).await);
}

async fn del_ec_ok(cluster: &TestCluster, key: &ObjKey) {
  assert!(cluster.delete_ec(key).await.unwrap());
}

async fn sweep_bounded(
  cluster: &TestCluster,
  now: Instant,
  max_intents: usize,
  max_shards: usize,
) -> GcBoundedOutcome {
  let b = GcPassBudget {
    max_intents,
    max_deleted_shards: Some(max_shards),
    max_duration: None,
  };
  cluster.run_gc_pass_bounded_at(now, b).await.unwrap()
}

async fn try_put_absent(cluster: &TestCluster, key: &ObjKey, data: &[u8]) -> bool {
  cluster.put_ec(key, data, raw_absent()).await.is_ok()
}

type LiveSetup = (
  MemObjStore,
  Rc<DeleteStats>,
  Vec<CountingDrive>,
  TestCluster,
  ObjKey,
);

async fn setup_with_live(
  yield_del: bool,
  barrier: Option<&Rc<WriteBarrier>>,
  live_name: &str,
  live_data: &[u8],
) -> LiveSetup {
  let (meta, stats, drives) = setup_drives(yield_del, barrier);
  let cluster = open_cluster(&meta, &drives).await;
  let live_key = k(live_name);
  assert!(try_put_absent(&cluster, &live_key, live_data).await);
  (meta, stats, drives, cluster, live_key)
}

#[test]
fn if262_large_chunk_cnt_bounded_window_and_retry_on_mid_wave_error() {
  run_test(async {
    let live = vec![0x5E_u8; 24 * 1024];
    let (meta, stats, drives, cluster, live_key) =
      setup_with_live(true, None, "if262/live", &live).await;
    let (cnt, doomed, ver) = (1000_usize, k("if262/large-doomed"), 42_u64);
    seed_shards(&drives, &doomed, ver, cnt).await;
    let gkey = insert_gc_intent(&meta, &doomed, ver, cnt as u32, TestGcOrigin::Obsolete).await;

    let bad = shard_key(ver, 500, &doomed, 3);
    *drives[3].fail_key.borrow_mut() = Some(bad.clone());
    let first = gc_pass_after_grace(&cluster).await;
    assert_peak(&stats);
    assert_eq!(stats.total_deletes.get(), cnt * drives.len());
    assert_eq!(first, (1, 0, 1, cnt * drives.len() - 1));
    meta.head(&gkey).await.unwrap();
    drives[3].inner.head(&bad).await.unwrap();
    for (i, d) in drives.iter().enumerate() {
      let want = usize::from(i == 3);
      assert_eq!(
        count_drive_shards(&d.inner, "if262/large-doomed").await,
        want
      );
    }

    *drives[3].fail_key.borrow_mut() = None;
    stats.reset();
    let retry = gc_pass_at(&cluster, Instant::now() + Duration::from_secs(60)).await;
    assert_peak(&stats);
    assert_eq!(stats.total_deletes.get(), cnt * drives.len());
    assert_eq!(retry, (1, 1, 0, 1));
    assert_intent_missing(&meta, &gkey).await;
    assert_eq!(gc_cnt(&meta).await, 0);
    assert_all_drive_shards(&drives, "if262/large-doomed", 0).await;
    assert_all_drive_shards(&drives, "if262/live", 1).await;
    assert_eq!(cluster.get_ec(&live_key).await.unwrap(), live);
  });
}

#[test]
fn if262_partial_tail_wave_and_offline_drive_preserve_intent() {
  run_test(async {
    let (meta, stats, drives) = setup_drives(true, None);
    let cluster = open_cluster(&meta, &drives).await;
    let (cnt, key, ver) = (503_usize, k("if262/tail-wave"), 77_u64);
    seed_shards(&drives, &key, ver, cnt).await;
    let gkey = insert_gc_intent(&meta, &key, ver, cnt as u32, TestGcOrigin::Unpublished).await;

    assert!(cluster.set_drive_online("gc-d4", false));
    let deg = gc_pass_at(&cluster, Instant::now()).await;
    assert_peak(&stats);
    assert_eq!(stats.total_deletes.get(), cnt * 5);
    assert_eq!(deg, (1, 0, 1, cnt * 5));
    meta.head(&gkey).await.unwrap();
    assert_eq!(
      count_drive_shards(&drives[4].inner, "if262/tail-wave").await,
      cnt
    );

    assert!(cluster.set_drive_online("gc-d4", true));
    stats.reset();
    let rec = gc_pass_at(&cluster, Instant::now()).await;
    assert_peak(&stats);
    assert_eq!(rec, (1, 1, 0, cnt));
    assert_intent_missing(&meta, &gkey).await;
    assert_all_drive_shards(&drives, "if262/tail-wave", 0).await;
  });
}

#[test]
fn if262_large_unpublished_and_obsolete_sweep_clean_all_intents() {
  run_test(async {
    let (meta, stats, drives) = setup_drives(true, None);
    let cluster = open_cluster(&meta, &drives).await;

    let (chunk_cnt, key_a, key_b) = (50_usize, k("if262/sweep-a"), k("if262/sweep-b"));
    seed_shards(&drives, &key_a, 10, chunk_cnt).await;
    seed_shards(&drives, &key_b, 11, chunk_cnt).await;
    for (key, ver, orig) in [
      (&key_a, 10_u64, TestGcOrigin::Unpublished),
      (&key_b, 11, TestGcOrigin::Unpublished),
      (&key_a, 10, TestGcOrigin::Obsolete),
      (&key_b, 11, TestGcOrigin::Obsolete),
    ] {
      insert_gc_intent(&meta, key, ver, chunk_cnt as u32, orig).await;
    }

    let t0 = Instant::now();
    let first = cluster.run_gc_pass_at(t0, 64).await.unwrap();
    let second = cluster
      .run_gc_pass_at(t0 + Duration::from_secs(60), 64)
      .await
      .unwrap();
    assert_peak(&stats);
    // Pass 1 reclaims both Unpublished intents immediately (deleting all 600 shards) and defers
    // both Obsolete intents; Pass 2 after grace reclaims the remaining two Obsolete intents.
    assert_eq!(first.reclaimed_intents, 2);
    assert_eq!(first.deferred_grace, 2);
    assert_eq!(first.deleted_shards, chunk_cnt * drives.len() * 2);
    assert_eq!(second.reclaimed_intents, 2);
    assert_eq!(second.deferred_grace, 0);
    assert_eq!(second.deleted_shards, 0);
    assert_eq!(gc_cnt(&meta).await, 0);
    assert_all_drive_shards(&drives, "if262/", 0).await;
  });
}

#[test]
fn if262_end_to_end_put_stream_delete_bounded_gc_window() {
  run_test(async {
    let (meta, stats, drives) = setup_drives(true, None);
    let cluster = open_cluster(&meta, &drives).await;

    let key = k("if262/stream-e2e");
    let mut init = StreamPutInit::new(key.clone(), raw_absent());
    init.chunk_byte = DEFAULT_HOT_CHUNK_BYTE;
    let (chunk_cnt, mut left) = (10_usize, 10_usize);
    cluster
      .put_stream(init, || {
        ready(Ok((left > 0).then(|| {
          left -= 1;
          vec![0x5A_u8; DEFAULT_HOT_CHUNK_BYTE]
        })))
      })
      .await
      .unwrap();

    del_ec_ok(&cluster, &key).await;
    let swept = gc_pass_after_grace(&cluster).await;
    assert_peak(&stats);
    assert_eq!(swept, (1, 1, 0, chunk_cnt * drives.len()));
    assert_eq!(gc_cnt(&meta).await, 0);
    assert_all_drive_shards(&drives, "if262/stream-e2e", 0).await;
  });
}

#[test]
fn if262_zero_orphan_and_multipage_budget_resume_across_reopen() {
  run_test(async {
    let live = vec![0x6B_u8; 24 * 1024];
    let (meta, stats, drives, cluster, live_key) =
      setup_with_live(false, None, "if262/zero-live", &live).await;
    let z = cluster
      .run_gc_cycle_bounded(GcPassBudget::default())
      .await
      .unwrap();
    assert_eq!(z.stats, GcPassStats::default());
    assert!(!z.has_more && !z.budget_exhausted && stats.total_deletes.get() == 0);

    for i in 0..5_u64 {
      let key = k(&format!("if262/multi-{i}"));
      seed_shards(&drives, &key, 100 + i, 2).await;
      insert_gc_intent(&meta, &key, 100 + i, 2, TestGcOrigin::Obsolete).await;
    }

    let t0 = Instant::now();
    let _ = sweep_bounded(&cluster, t0, 16, 64).await;
    let t_mature = t0 + Duration::from_secs(60);
    let p1 = sweep_bounded(&cluster, t_mature, 4, 20).await;
    assert!(p1.budget_exhausted && p1.has_more && cluster.has_gc_cursor());
    assert_eq!(
      (p1.stats.reclaimed_intents, p1.stats.deleted_shards),
      (1, 20)
    );
    let p2 = sweep_bounded(&cluster, t_mature, 2, 24).await;
    assert_eq!(
      (p2.stats.reclaimed_intents, p2.stats.deleted_shards),
      (2, 24)
    );
    drop(cluster);

    let reopened = open_cluster(&meta, &drives).await;
    let t1 = Instant::now();
    let _ = sweep_bounded(&reopened, t1, 16, 64).await;
    let t1_mature = t1 + Duration::from_secs(60);
    let (mut reclaimed, mut deleted) = (
      p1.stats.reclaimed_intents + p2.stats.reclaimed_intents,
      p1.stats.deleted_shards + p2.stats.deleted_shards,
    );
    for _ in 0..4 {
      let out = sweep_bounded(&reopened, t1_mature, 2, 24).await;
      reclaimed += out.stats.reclaimed_intents;
      deleted += out.stats.deleted_shards;
      if !out.has_more {
        break;
      }
    }
    assert_eq!((reclaimed, deleted), (5, 60));
    assert_eq!(reopened.get_ec(&live_key).await.unwrap(), live);
    assert_all_drive_shards(&drives, "if262/multi-", 0).await;
  });
}

#[test]
fn st1_18_reader_and_repair_pins_block_gc_and_corrupt_intent_does_not_stall() {
  run_test(async {
    let v1_read = vec![0x31_u8; 20 * 1024];
    let (meta, _stats, drives, cluster, k_read) =
      setup_with_live(false, None, "st1_18/slow-reader", &v1_read).await;

    let bad_key = k("sys/pool/gc/0/0000000000000001/bad");
    meta.put(&bad_key, b"CORRUPT", raw_absent()).await.unwrap();

    let (chunk_seen, gate_open) = (Rc::new(Flag::default()), Rc::new(Flag::default()));
    let (c, mut req) = (cluster.clone(), StreamGetReq::new(k_read.clone()));
    req.chunk_byte = 4096;
    let (seen, open) = (Rc::clone(&chunk_seen), Rc::clone(&gate_open));
    let stream_task = spawn_local(async move {
      let mut out = Vec::new();
      c.get_stream(req, |chunk| {
        out.extend_from_slice(&chunk);
        let first = !seen.set.get();
        let (seen, open) = (Rc::clone(&seen), Rc::clone(&open));
        async move {
          if first {
            seen.signal();
            open.wait().await;
          }
          Ok(())
        }
      })
      .await
      .map(|_| out)
    });
    chunk_seen.wait().await;
    let over = PutCond::overwrite().with_codec(CodecKind::Raw);
    cluster
      .put_ec(&k_read, &vec![0x32_u8; 20 * 1024], over)
      .await
      .unwrap();

    let k_repair = k("st1_18/repair-pin");
    put_absent_ok(&cluster, &k_repair, &vec![0x41_u8; 20 * 1024]).await;
    let (_plan, repair_pin) = cluster
      .inspect_ec_heal_plan_pinned(&k_repair)
      .await
      .unwrap()
      .unwrap();
    del_ec_ok(&cluster, &k_repair).await;

    let k_safe = k("st1_18/safe-item");
    put_absent_ok(&cluster, &k_safe, &vec![0x51_u8; 20 * 1024]).await;
    del_ec_ok(&cluster, &k_safe).await;
    assert_eq!(cluster.active_extent_pin_cnt(), 2);

    let t0 = Instant::now();
    let _ = sweep_bounded(&cluster, t0, 16, 64).await;
    let t_mature = t0 + Duration::from_secs(60);
    let pass = sweep_bounded(&cluster, t_mature, 16, 64).await;
    assert_eq!(st(pass.stats), (4, 1, 3, 6));
    for (frag, want) in [
      ("st1_18/safe-item", 0),
      ("st1_18/slow-reader", 2),
      ("st1_18/repair-pin", 1),
    ] {
      assert_all_drive_shards(&drives, frag, want).await;
    }

    gate_open.signal();
    assert_eq!(stream_task.await.unwrap().unwrap(), v1_read);
    drop(repair_pin);
    assert_eq!(cluster.active_extent_pin_cnt(), 0);

    let mut reclaimed = 0_usize;
    for _ in 0..2 {
      reclaimed += sweep_bounded(&cluster, t_mature, 16, 64)
        .await
        .stats
        .reclaimed_intents;
    }
    assert_eq!(reclaimed, 2);
    assert_all_drive_shards(&drives, "st1_18/slow-reader", 1).await;
    assert_all_drive_shards(&drives, "st1_18/repair-pin", 0).await;

    let drop_seen = Rc::new(Flag::default());
    let (c, mut req, ds) = (
      cluster.clone(),
      StreamGetReq::new(k_read.clone()),
      Rc::clone(&drop_seen),
    );
    req.chunk_byte = 4096;
    let drop_task = spawn_local(async move {
      let _ = c
        .get_stream(req, |_| {
          ds.signal();
          poll_fn(|_| Poll::<ObjResult<()>>::Pending)
        })
        .await;
    });
    drop_seen.wait().await;
    assert_eq!(cluster.active_extent_pin_cnt(), 1);
    drop(drop_task);
    yield_now().await;
    assert_eq!(cluster.active_extent_pin_cnt(), 0);
    assert!(meta.delete(&bad_key, DeleteCond::any()).await.unwrap());
    del_ec_ok(&cluster, &k_read).await;
    let t_end = Instant::now();
    let _ = sweep_bounded(&cluster, t_end, 16, 64).await;
    let done = sweep_bounded(&cluster, t_end + Duration::from_secs(60), 16, 64).await;
    assert_eq!(done.stats.reclaimed_intents, 1);
  });
}

#[path = "if262_bounded_gc_window_test/barrier.rs"]
mod barrier;

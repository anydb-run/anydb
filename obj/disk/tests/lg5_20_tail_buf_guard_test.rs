//! Acceptance tests for the shared tail-page buffer guard used by segment reclamation.
//!
//! The guard itself stays crate-private, so these tests observe its contract through a
//! `VolStore` wrapper: only an identical final active tail may avoid a tail-page `read_at`
//! on the next write, failed or cancelled operations must force that reread, and every
//! written object must read back identically from the volume.

use core::error::Error;
use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs,
  mem::take,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  DiskCfg, DiskObjStore, ReclaimBudget, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjStore, PutCond, UnsupportedPinned, VolErr, VolKind,
  VolResult, VolStore,
};
use hio::{Runtime, spawn_local, time::timeout, yield_now};
use hio_sync::Notify;

type TestResult = Result<(), Box<dyn Error>>;

const SEG_BYTES: u64 = 64 * 1024;
const OBJ_BYTES: usize = 1024;
const YIELD_ROUNDS: usize = 16;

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
  temp_dir().join(format!("anydb-lg5-20-{tag}-{}-{nanos}", process::id()))
}

fn test_cfg(root: PathBuf) -> DiskCfg {
  DiskCfg {
    root,
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

fn raw_cond() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FrameWriteFault {
  Idle,
  Fail,
  Pause,
}

struct ReadRec {
  len: usize,
  data: Vec<u8>,
  direct: Vec<u8>,
}

/// `MemVolStore` wrapper that injects one failure or pause on a data-zone write and records
/// every read together with a direct no-cache reread of the same range.
#[derive(Clone)]
struct GuardFaultVol {
  inner: MemVolStore,
  fault: Rc<Cell<FrameWriteFault>>,
  skip: Rc<Cell<u32>>,
  entered: Rc<Notify>,
  release: Rc<Notify>,
  hits: Rc<Cell<u64>>,
  reads: Rc<RefCell<Vec<ReadRec>>>,
}

impl GuardFaultVol {
  fn new(inner: MemVolStore) -> Self {
    Self {
      inner,
      fault: Rc::new(Cell::new(FrameWriteFault::Idle)),
      skip: Rc::new(Cell::new(0)),
      entered: Rc::new(Notify::new()),
      release: Rc::new(Notify::new()),
      hits: Rc::new(Cell::new(0)),
      reads: Rc::new(RefCell::new(Vec::new())),
    }
  }

  /// Rejects a data-zone write after letting `skip` earlier ones through.
  fn arm_fail(&self, skip: u32) {
    self.skip.set(skip);
    self.fault.set(FrameWriteFault::Fail);
  }

  /// Suspends a data-zone write after letting `skip` earlier ones through.
  fn arm_pause(&self, skip: u32) -> Rc<Notify> {
    self.skip.set(skip);
    self.fault.set(FrameWriteFault::Pause);
    Rc::clone(&self.entered)
  }

  fn hits(&self) -> u64 {
    self.hits.get()
  }

  fn reset_reads(&self) {
    self.reads.borrow_mut().clear();
  }

  fn take_reads(&self) -> Vec<ReadRec> {
    take(&mut *self.reads.borrow_mut())
  }

  /// Segment data lives past the superblock guard window.
  fn is_data_write(&self, offset: u64) -> bool {
    offset >= SUPERBLOCK_GUARD_SIZE as u64
  }
}

impl VolStore for GuardFaultVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    let n = self.inner.read_at(offset, buf).await?;
    let data = buf[..n].to_vec();
    let mut direct = vec![0_u8; buf.len()];
    let direct_n = self.inner.read_at(offset, &mut direct).await?;
    direct.truncate(direct_n);
    self.reads.borrow_mut().push(ReadRec {
      len: buf.len(),
      data,
      direct,
    });
    Ok(n)
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    let fault = self.fault.get();
    if fault != FrameWriteFault::Idle && self.is_data_write(offset) {
      if self.skip.get() > 0 {
        self.skip.set(self.skip.get() - 1);
      } else {
        self.fault.set(FrameWriteFault::Idle);
        self.hits.set(self.hits.get() + 1);
        match fault {
          FrameWriteFault::Fail => {
            return Err(VolErr::Backend("injected segment write failure".into()));
          }
          FrameWriteFault::Pause => {
            self.entered.notify_one();
            self.release.notified().await;
          }
          FrameWriteFault::Idle => {}
        }
      }
    }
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

struct GuardFixture {
  vol: GuardFaultVol,
  store: Rc<DiskObjStore<GuardFaultVol>>,
}

async fn open_fixture(root: PathBuf, usable_segs: u64) -> Result<GuardFixture, Box<dyn Error>> {
  let capacity = SUPERBLOCK_GUARD_SIZE as u64 + usable_segs * SEG_BYTES;
  let mem = MemVolStore::new(capacity, 4096)?;
  let vol = GuardFaultVol::new(mem);
  let cfg = test_cfg(root);
  let store = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), SEG_BYTES).await?;
  Ok(GuardFixture {
    vol,
    store: Rc::new(store),
  })
}

async fn yield_rounds() {
  for _ in 0..YIELD_ROUNDS {
    yield_now().await;
  }
}

/// Builds a store whose segments 0 and 1 each hold one live object and whose active segment is 2.
async fn reclaim_fixture(
  root: PathBuf,
) -> Result<(GuardFixture, Vec<(ObjKey, Vec<u8>)>), Box<dyn Error>> {
  let fixture = open_fixture(root, 8).await?;
  let small = ObjKey::parse("lg5_20/reclaim/small")?;
  let small_val = vec![0x11_u8; OBJ_BYTES];
  fixture.store.put(&small, &small_val, raw_cond()).await?;
  assert_eq!(fixture.store.seal_active_segment().await?, 0);
  let big = ObjKey::parse("lg5_20/reclaim/big")?;
  let big_val = vec![0x22_u8; OBJ_BYTES];
  fixture.store.put(&big, &big_val, raw_cond()).await?;
  assert_eq!(fixture.store.seal_active_segment().await?, 1);
  Ok((fixture, vec![(small, small_val), (big, big_val)]))
}

/// Builds a store whose active segment 1 is too full for relocation, forcing destination rotation.
async fn reclaim_rotate_fixture(
  root: PathBuf,
) -> Result<(GuardFixture, Vec<(ObjKey, Vec<u8>)>), Box<dyn Error>> {
  let fixture = open_fixture(root, 8).await?;
  let victim = ObjKey::parse("lg5_20/reclaim/victim")?;
  let victim_val = vec![0x23_u8; OBJ_BYTES];
  fixture.store.put(&victim, &victim_val, raw_cond()).await?;
  assert_eq!(fixture.store.seal_active_segment().await?, 0);
  let filler = ObjKey::parse("lg5_20/reclaim/filler")?;
  let filler_val = vec![0x24_u8; 63 * 1024];
  fixture.store.put(&filler, &filler_val, raw_cond()).await?;
  assert_eq!(fixture.store.active_seg_id(), 1);
  Ok((fixture, vec![(victim, victim_val), (filler, filler_val)]))
}

/// Performs the next write after an operation and checks whether the tail page was reread from
/// the volume, that any reread matches a direct no-cache reread, and that all objects read back.
async fn probe_next_write(
  fixture: &GuardFixture,
  saved: &[(ObjKey, Vec<u8>)],
  probe_key: &str,
  expect_tail_reread: bool,
  ctx: &str,
) -> TestResult {
  fixture.vol.reset_reads();
  let probe = ObjKey::parse(probe_key)?;
  let probe_val = vec![0x7e_u8; OBJ_BYTES];
  fixture.store.put(&probe, &probe_val, raw_cond()).await?;
  let reads = fixture.vol.take_reads();
  if expect_tail_reread {
    assert_eq!(
      reads.len(),
      1,
      "{ctx}: invalidated tail must trigger exactly one tail-page read_at, got {}",
      reads.len()
    );
    assert_eq!(
      reads[0].len, 4096,
      "{ctx}: tail-page reread must fetch one aligned page"
    );
  } else {
    assert!(
      reads.is_empty(),
      "{ctx}: cached tail reuse must avoid tail-page read_at, got {}",
      reads.len()
    );
  }
  for rec in &reads {
    assert_eq!(
      rec.data, rec.direct,
      "{ctx}: tail-page reread must match the direct no-cache reread"
    );
  }
  for (key, want) in saved {
    let got = fixture.store.get(key).await?;
    assert_eq!(
      got.data.as_slice(),
      want.as_slice(),
      "{ctx}: key {} must read back unchanged",
      key.as_str()
    );
  }
  let got_probe = fixture.store.get(&probe).await?;
  assert_eq!(
    got_probe.data, probe_val,
    "{ctx}: probe object must read back unchanged"
  );
  Ok(())
}

#[test]
fn seg_reclaim_cancel_after_take_invalidates_tail_cache() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("reclaim-cancel"));
    let (fixture, saved) = reclaim_fixture(dir.0.clone()).await?;
    let entered = fixture.vol.arm_pause(0);
    let store = Rc::clone(&fixture.store);
    let handle = spawn_local(async move {
      store
        .reclaim_segments(ReclaimBudget::one_segment())
        .await
        .map(|_| ())
    });
    timeout(Duration::from_secs(10), entered.notified()).await?;
    handle.abort();
    yield_rounds().await;
    probe_next_write(
      &fixture,
      &saved,
      "lg5_20/reclaim/probe-cancel",
      true,
      "reclaim cancel",
    )
    .await
  }))
}

#[test]
fn seg_reclaim_write_failure_invalidates_tail_cache() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("reclaim-write-fail"));
    let (fixture, saved) = reclaim_fixture(dir.0.clone()).await?;
    fixture.vol.arm_fail(0);
    let err = fixture
      .store
      .reclaim_segments(ReclaimBudget::one_segment())
      .await
      .err()
      .ok_or("injected frame write failure must abort reclamation")?;
    assert!(
      matches!(err, ObjErr::Backend(_)),
      "reclaim must surface the backend write failure, got {err:?}"
    );
    assert_eq!(
      fixture.vol.hits(),
      1,
      "the guard must fail on the first relocated frame write"
    );
    probe_next_write(
      &fixture,
      &saved,
      "lg5_20/reclaim/probe-fail",
      true,
      "reclaim write failure",
    )
    .await
  }))
}

#[test]
fn seg_reclaim_success_same_tail_reuses_tail_cache() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("reclaim-same-tail"));
    let (fixture, saved) = reclaim_fixture(dir.0.clone()).await?;
    let budget = ReclaimBudget {
      max_relocate_items: 0,
      ..ReclaimBudget::one_segment()
    };
    let stats = fixture.store.reclaim_segments(budget).await?;
    assert_eq!(
      stats.items_relocated, 0,
      "zero-item budget must leave the active tail untouched"
    );
    assert_eq!(
      stats.partial_evacuations, 1,
      "zero-item budget must report a partial evacuation"
    );
    probe_next_write(
      &fixture,
      &saved,
      "lg5_20/reclaim/probe-same-tail",
      false,
      "reclaim success same tail",
    )
    .await
  }))
}

#[test]
fn seg_reclaim_success_changed_offset_tracks_tail_cache() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("reclaim-offset"));
    let (fixture, saved) = reclaim_fixture(dir.0.clone()).await?;
    assert_eq!(fixture.store.active_seg_id(), 2);
    let stats = fixture
      .store
      .reclaim_segments(ReclaimBudget::one_segment())
      .await?;
    assert_eq!(stats.segments_reclaimed, 1, "one victim must be reclaimed");
    assert_eq!(stats.items_relocated, 1, "one live object must move");
    assert_eq!(
      fixture.store.active_seg_id(),
      2,
      "relocation must stay inside the same active segment"
    );
    probe_next_write(
      &fixture,
      &saved,
      "lg5_20/reclaim/probe-offset",
      false,
      "reclaim success changed offset",
    )
    .await
  }))
}

#[test]
fn seg_reclaim_success_changed_segment_tracks_tail_cache() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("reclaim-segment"));
    let (fixture, saved) = reclaim_rotate_fixture(dir.0.clone()).await?;
    assert_eq!(fixture.store.active_seg_id(), 1);
    let stats = fixture
      .store
      .reclaim_segments(ReclaimBudget::one_segment())
      .await?;
    assert_eq!(stats.segments_reclaimed, 1, "one victim must be reclaimed");
    assert_eq!(stats.items_relocated, 1, "one live object must move");
    assert_eq!(
      fixture.store.active_seg_id(),
      2,
      "full destination must rotate to the next free segment"
    );
    probe_next_write(
      &fixture,
      &saved,
      "lg5_20/reclaim/probe-segment",
      false,
      "reclaim success changed segment",
    )
    .await
  }))
}

//! `ikv` compatibility probe: zero-`crossfire` coordination, `RuntimeBuilder` CPU pinning,
//! 40 B `!Send` `OwnedFrame` zero-heap positional I/O & cancellation safety, and Direct I/O / WAL
//! file-system primitives.

#![cfg(feature = "fs")]
#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
#![expect(
  clippy::disallowed_methods,
  reason = "the probe hands shard readiness across worker threads with a std mpsc channel"
)]
use std::{
  alloc::{GlobalAlloc, Layout, System, alloc_zeroed, dealloc},
  cell::{Cell, RefCell},
  env::temp_dir,
  fs::{create_dir_all, remove_dir_all},
  future::Future,
  mem::{MaybeUninit, size_of},
  process::id,
  ptr::NonNull,
  rc::Rc,
  slice::{from_raw_parts, from_raw_parts_mut},
  task::{Context, Poll, Waker},
  thread,
  time::Duration,
};
#[cfg(feature = "chan")]
use std::{sync::mpsc as std_mpsc, time::Instant};

#[cfg(feature = "chan")]
use hio::chan::mpsc;
#[cfg(feature = "chan")]
use hio::topo;
use hio::{
  RuntimeBuilder,
  buf::{ALIGN_4K, IoBuf, IoBufMut, SetLen},
  fs::open_opt,
  time::{sleep, timeout},
};
use hio_trait::assert_size;

#[path = "ikv_probe/fs_and_pin.rs"]
mod fs_and_pin;

/// Frames in one simulated shard pool; two batches can be in flight at once.
const FRAME_CNT: usize = 64;
/// Page reads per concurrent batch.
const READ_BATCH: usize = 31;
/// One positional write rides along with every read batch.
const WRITE_PER_BATCH: usize = 1;
/// Operations a concurrent batch accounts for.
const BATCH_OP_CNT: usize = READ_BATCH + WRITE_PER_BATCH;
/// Concurrent read/write batches before the cancellation phase.
const BATCH_CNT: usize = 300;
/// Abandoned reads that must return through the orphan path.
const CANCEL_CNT: usize = 400;
/// Cancellations issued before waiting for the pool to drain.
const CANCEL_BATCH: usize = 20;
/// Total positional operations: 300 * 32 + 400 == 10 000.
const OP_CNT: usize = BATCH_CNT * BATCH_OP_CNT + CANCEL_CNT;
/// Sequential reads used to warm every lazy pool before measuring allocations.
const WARMUP_CNT: usize = 64;
/// Sequential reads inside the zero-allocation window.
const MEASURE_CNT: usize = 1024;

/// Frame slots in the probe file: a 256 KiB arena of 4 KiB pages.
const FILE_SLOT_CNT: u64 = 64;
const FILE_LEN: u64 = FILE_SLOT_CNT * ALIGN_4K as u64;
/// Dedicated slots for the concurrent writes, clear of the fixed read page.
const WRITE_SLOT_BASE: u64 = 32;
const WRITE_SLOT_CNT: u64 = 16;

/// Byte arena shared by every frame of one core's pool.
struct FrameArena {
  base: NonNull<u8>,
  cap: usize,
}

impl FrameArena {
  fn new(frame_cnt: usize) -> Rc<Self> {
    let cap = frame_cnt * ALIGN_4K;
    let layout = Layout::from_size_align(cap, ALIGN_4K).expect("frame arena layout");
    // SAFETY: `cap > 0` and the alignment is a power of two.
    let ptr = unsafe { alloc_zeroed(layout) };
    Rc::new(Self {
      base: NonNull::new(ptr).expect("frame arena allocation"),
      cap,
    })
  }
}

impl Drop for FrameArena {
  fn drop(&mut self) {
    let layout = Layout::from_size_align(self.cap, ALIGN_4K).expect("frame arena layout");
    // SAFETY: `base` was allocated by `alloc_zeroed` with the identical layout.
    unsafe { dealloc(self.base.as_ptr(), layout) };
  }
}

/// Single-core frame pool mirroring `ikv_pool::Pool`'s thread affinity.
struct FramePool {
  arena: Rc<FrameArena>,
  /// Core that owns every frame; a foreign return is a cross-core `Rc` touch.
  owner: thread::ThreadId,
  free_li: Vec<usize>,
}

impl FramePool {
  fn new(frame_cnt: usize) -> Rc<RefCell<Self>> {
    Rc::new(RefCell::new(Self {
      arena: FrameArena::new(frame_cnt),
      owner: thread::current().id(),
      free_li: (0..frame_cnt).rev().collect(),
    }))
  }

  fn alloc(pool: &Rc<RefCell<Self>>) -> Option<OwnedFrame> {
    let mut state = pool.borrow_mut();
    let idx = state.free_li.pop()?;
    // SAFETY: `idx` comes from the free list, so the slot stays inside the arena.
    let ptr = unsafe { NonNull::new_unchecked(state.arena.base.as_ptr().add(idx * ALIGN_4K)) };
    Some(OwnedFrame {
      pool: Rc::clone(pool),
      _arena: Rc::clone(&state.arena),
      id: idx as u32,
      _pad: 0,
      ptr,
      len: 0,
    })
  }

  fn free_cnt(&self) -> usize {
    self.free_li.len()
  }
}

/// 40-byte `!Send` frame handle matching `ikv_pool::OwnedFrame`'s layout.
struct OwnedFrame {
  pool: Rc<RefCell<FramePool>>,
  /// Independent arena handle, like `ikv_pool`'s, so the bytes outlive the pool cell.
  _arena: Rc<FrameArena>,
  id: u32,
  _pad: u32,
  ptr: NonNull<u8>,
  len: usize,
}

assert_size!(OwnedFrame, 40);

const _: fn() = || {
  trait AmbiguousIfSend<A> {
    fn check() {}
  }
  impl<T: ?Sized> AmbiguousIfSend<()> for T {}
  impl<T: ?Sized + Send> AmbiguousIfSend<u8> for T {}
  // Ambiguous only when `OwnedFrame: Send`, so a movable frame fails to compile.
  let _ = <OwnedFrame as AmbiguousIfSend<_>>::check;
};

impl OwnedFrame {
  fn as_mut_capacity(&mut self) -> &mut [u8] {
    // SAFETY: frame `id` is exclusively owned by this handle for its lifetime.
    unsafe { from_raw_parts_mut(self.ptr.as_ptr(), ALIGN_4K) }
  }
}

impl Drop for OwnedFrame {
  fn drop(&mut self) {
    let mut state = self.pool.borrow_mut();
    assert_eq!(
      state.owner,
      thread::current().id(),
      "frame returned to another core",
    );
    state.free_li.push(self.id as usize);
  }
}

// SAFETY: `ptr` points into the pinned, unmovable `FrameArena` kept alive by `_arena`.
unsafe impl IoBuf for OwnedFrame {
  type Raw = Self;

  fn as_init(&self) -> &[u8] {
    // SAFETY: `len <= ALIGN_4K` and the arena was zero-initialized.
    unsafe { from_raw_parts(self.ptr.as_ptr(), self.len) }
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let ptr = self.ptr.as_ptr().cast_const();
    let len = self.len;
    (self, ptr, len)
  }

  unsafe fn from_raw(raw: Self::Raw) -> Self {
    raw
  }
}

// SAFETY: `ptr` points into an `ALIGN_4K` zero-initialized frame slot.
unsafe impl SetLen for OwnedFrame {
  unsafe fn set_len(&mut self, len: usize) {
    self.len = len.min(ALIGN_4K);
  }
}

// SAFETY: `ptr` addresses the writable frame slot exclusively owned by `self`.
unsafe impl IoBufMut for OwnedFrame {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    // SAFETY: `ALIGN_4K` bytes at `ptr` are exclusively owned and initialized.
    unsafe { from_raw_parts_mut(self.ptr.as_ptr().cast(), ALIGN_4K) }
  }

  fn buf_cap(&self) -> usize {
    ALIGN_4K
  }

  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let ptr = self.ptr.as_ptr();
    (self, ptr, ALIGN_4K)
  }
}

thread_local! {
  /// Armed only on the thread that measures the buffer hand-off path.
  static ALLOC_ARMED: Cell<bool> = const { Cell::new(false) };
  /// Heap allocations observed while [`ALLOC_ARMED`] is set on this thread.
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

/// Records one allocation without taking a lock or allocating itself.
#[inline]
fn note_alloc() {
  // A const-initialized `Cell` needs neither lazy initialization nor a
  // destructor, so re-entering the allocator here cannot recurse.
  if ALLOC_ARMED.with(Cell::get) {
    ALLOC_CNT.with(|cnt| cnt.set(cnt.get() + 1));
  }
}

/// Global allocator that counts allocations made by an armed thread.
struct CountAlloc;

// SAFETY: every method forwards to `System` with the caller's arguments unchanged.
unsafe impl GlobalAlloc for CountAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: `layout` is forwarded unchanged.
    let ptr = unsafe { System.alloc(layout) };
    if !ptr.is_null() {
      note_alloc();
    }
    ptr
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    // SAFETY: `layout` is forwarded unchanged.
    let ptr = unsafe { System.alloc_zeroed(layout) };
    if !ptr.is_null() {
      note_alloc();
    }
    ptr
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: the caller upholds the `GlobalAlloc` contract and arguments are forwarded unchanged.
    let out = unsafe { System.realloc(ptr, layout, new_size) };
    if !out.is_null() {
      note_alloc();
    }
    out
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the caller upholds the `GlobalAlloc` contract.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static GLOBAL_ALLOC: CountAlloc = CountAlloc;

/// Allocation counter armed for one thread-local measurement window.
struct AllocTrack;

impl AllocTrack {
  fn arm() -> Self {
    ALLOC_CNT.with(|cnt| cnt.set(0));
    ALLOC_ARMED.with(|armed| armed.set(true));
    Self
  }

  fn count(&self) -> usize {
    ALLOC_CNT.with(Cell::get)
  }
}

impl Drop for AllocTrack {
  fn drop(&mut self) {
    ALLOC_ARMED.with(|armed| armed.set(false));
  }
}

/// Expected byte of the fixed page every positional read fetches.
#[inline]
fn page_byte(idx: usize) -> u8 {
  (idx as u8).wrapping_mul(31).wrapping_add(7)
}

/// Whether `buf` holds the exact fixed page written at offset zero.
fn page_ok(buf: &[u8]) -> bool {
  buf.len() == ALIGN_4K
    && buf
      .iter()
      .enumerate()
      .all(|(idx, &byte)| byte == page_byte(idx))
}

/// Fills a frame with the fixed page pattern.
fn fill_page(frame: &mut OwnedFrame) {
  frame
    .as_mut_capacity()
    .iter_mut()
    .enumerate()
    .for_each(|(idx, byte)| *byte = page_byte(idx));
  frame.len = ALIGN_4K;
}

/// Byte written by one concurrent write batch.
#[inline]
fn write_byte(batch: usize) -> u8 {
  (batch as u8).rotate_left(3) ^ 0xa5
}

/// Advances a deterministic LCG, so cancellation timing is reproducible.
#[inline]
fn next_rand(state: &mut u64) -> u64 {
  *state = state
    .wrapping_mul(6_364_136_223_846_793_005)
    .wrapping_add(1_442_695_040_888_963_407);
  *state >> 33
}

/// Waits, bounded, until every frame is back in `pool`.
async fn wait_free(pool: &Rc<RefCell<FramePool>>) {
  for _ in 0..2_000 {
    if pool.borrow().free_cnt() == FRAME_CNT {
      return;
    }
    sleep(Duration::from_millis(1)).await;
  }
  assert_eq!(
    pool.borrow().free_cnt(),
    FRAME_CNT,
    "orphan frames did not return to the owner pool",
  );
}

#[cfg(feature = "chan")]
#[test]
fn ikv_multi_shard_coordination_and_graceful_shutdown_without_crossfire() {
  let cpu_li = topo::allowed_cpu_li().expect("allowed CPUs");
  assert!(!cpu_li.is_empty(), "no allowed CPU");

  const SHARD_CNT: usize = 4;

  /// What each shard reports once its runtime is pinned and ready.
  struct ShardReady {
    shard_id: usize,
    target: u16,
    pinned: Option<u16>,
    verified: bool,
  }

  let (ready_tx, ready_rx) = std_mpsc::channel::<ShardReady>();
  let mut close_li = Vec::with_capacity(SHARD_CNT);
  let mut thr_li = Vec::with_capacity(SHARD_CNT);

  for shard_id in 0..SHARD_CNT {
    let target_cpu = cpu_li[shard_id % cpu_li.len()].id;
    let (close, mut close_rx) = mpsc::null_async();
    close_li.push(close);
    let ready_tx = ready_tx.clone();
    thr_li.push(
      thread::Builder::new()
        .name(format!("ikv-shard-{shard_id:04}"))
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
          let builder = RuntimeBuilder::new();
          #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
          let builder = builder.pin_cpu(target_cpu);
          let rt = builder.build().expect("shard runtime");
          let pinned = rt.pinned_cpu();
          let verified = pinned.is_some_and(|cpu| cpu == target_cpu && topo::pin_verify(cpu));
          ready_tx
            .send(ShardReady {
              shard_id,
              target: target_cpu,
              pinned,
              verified,
            })
            .expect("report ready");
          // The null-channel close is the only cross-thread wake: it resolves
          // this `recv` with `Closed`, so the shard loop leaves at once.
          rt.block_on(async move {
            assert!(close_rx.recv().await.is_err(), "null channel closed");
          });
        })
        .expect("spawn shard"),
    );
  }
  drop(ready_tx);

  let mut ready_li = Vec::with_capacity(SHARD_CNT);
  for _ in 0..SHARD_CNT {
    ready_li.push(
      ready_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("shard ready"),
    );
  }
  for ready in &ready_li {
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    {
      assert_eq!(
        ready.pinned, None,
        "shard {} on target CPU {} unexpectedly pinned",
        ready.shard_id, ready.target,
      );
      assert!(
        !ready.verified,
        "shard {} on target CPU {} unexpectedly verified pin",
        ready.shard_id, ready.target,
      );
    }
    #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
    {
      assert_eq!(
        ready.pinned,
        Some(ready.target),
        "shard {} did not pin to CPU {}",
        ready.shard_id,
        ready.target,
      );
      assert!(
        ready.verified,
        "shard {} failed pin_verify({})",
        ready.shard_id, ready.target,
      );
    }
  }

  // Let every shard reach the parked `recv` before timing the wake-up.
  thread::sleep(Duration::from_millis(25));
  let stopped = Instant::now();
  // The coordinator holds no hio runtime: dropping the notification handles is
  // the whole shutdown protocol.
  drop(close_li);
  for thr in thr_li {
    thr.join().expect("shard join");
  }
  let elapsed = stopped.elapsed();
  assert!(
    elapsed < Duration::from_secs(5),
    "shard shutdown took {elapsed:?}",
  );
}

#[test]
fn ikv_owned_frame_positional_io_and_cancel_reclaim() {
  assert_eq!(size_of::<OwnedFrame>(), 40);
  let dir = temp_dir().join(format!("hio-ikv-frame-{}", id()));
  let _ = remove_dir_all(&dir);
  create_dir_all(&dir).expect("mkdir");

  // The cancellation phase below must see reads abandoned while in flight, so the
  // inline probe that would complete a cached page inside its first poll is off.
  let rt = RuntimeBuilder::new()
    .inline_probe(false)
    .build()
    .expect("runtime");
  let path = dir.join("frames.dat");
  rt.block_on(async {
    // The counter must observe a real allocation, or the zero-heap assertion
    // below would be vacuous.
    let track = AllocTrack::arm();
    let probe = String::with_capacity(8);
    assert!(probe.capacity() >= 8);
    let seen = track.count();
    drop(track);
    assert!(seen > 0, "allocation counter did not observe an allocation");
    drop(probe);

    let pool = FramePool::new(FRAME_CNT);
    let writer = open_opt()
      .read(true)
      .write(true)
      .create(true)
      .truncate(true)
      .open(&path)
      .await
      .expect("open writer");

    // Establish the file length so every fixed-offset read is in range.
    writer
      .allocate(0, FILE_LEN)
      .await
      .expect("reserve probe file");
    writer.set_len(FILE_LEN).await.expect("set probe length");

    let mut page = FramePool::alloc(&pool).expect("header frame");
    fill_page(&mut page);
    let (res, page) = writer.write_all_at(page, 0).await;
    res.expect("write fixed page");
    drop(page);
    writer.sync_data().await.expect("sync fixed page");

    let reader = Rc::new(
      open_opt()
        .read(true)
        .open(&path)
        .await
        .expect("open reader"),
    );

    // Warm every lazy structure (slab page, descriptor cache, waker buffers)
    // before the measured window.
    let mut frame = FramePool::alloc(&pool).expect("warm frame");
    for _ in 0..WARMUP_CNT {
      let (res, next) = reader.read_exact_at(frame, 0).await;
      res.expect("warm-up read");
      frame = next;
    }
    drop(frame);

    // Owned-frame hand-off path: the driver moves `OwnedFrame` into its job and
    // rebuilds it with `IoBuf::from_raw`, so a normal read must not allocate.
    let mut frame = FramePool::alloc(&pool).expect("measure frame");
    let track = AllocTrack::arm();
    for _ in 0..MEASURE_CNT {
      let (res, next) = reader.read_exact_at(frame, 0).await;
      res.expect("measured read");
      frame = next;
    }
    let alloc_cnt = track.count();
    drop(track);
    assert!(
      page_ok(frame.as_init()),
      "measured read returned wrong bytes"
    );
    drop(frame);
    assert_eq!(
      alloc_cnt, 0,
      "normal-positional-read path allocated {alloc_cnt} times",
    );

    // Concurrent fixed-offset reads while one write flies on a second handle.
    let mut rng = 0x9e37_79b9_7f4a_7c15_u64;
    let mut op_done = 0usize;
    for batch in 0..BATCH_CNT {
      let mut handle_li = Vec::with_capacity(READ_BATCH);
      for _ in 0..READ_BATCH {
        let frame = FramePool::alloc(&pool).expect("read frame");
        let reader = Rc::clone(&reader);
        handle_li.push(rt.spawn(async move {
          let (res, frame) = reader.read_exact_at(frame, 0).await;
          let ok = res.is_ok() && page_ok(frame.as_init());
          res.map(|()| ok)
        }));
      }

      let mut frame = FramePool::alloc(&pool).expect("write frame");
      let off = (WRITE_SLOT_BASE + (batch as u64 % WRITE_SLOT_CNT)) * ALIGN_4K as u64;
      frame.as_mut_capacity().fill(write_byte(batch));
      frame.len = ALIGN_4K;
      let (res, frame) = writer.write_all_at(frame, off).await;
      res.expect("concurrent write");
      drop(frame);

      for handle in handle_li {
        let ok = handle
          .await
          .expect("read task join")
          .expect("concurrent read");
        assert!(ok, "concurrent read returned wrong frame bytes");
      }
      op_done += BATCH_OP_CNT;
    }

    // Random-timeout cancellations and explicit first-poll drops; both abandon
    // an in-flight job whose frame must return through the orphan path.
    let mut orphan_cnt = 0usize;
    for round in 0..CANCEL_CNT / CANCEL_BATCH {
      for slot in 0..CANCEL_BATCH {
        let frame = FramePool::alloc(&pool).expect("cancel frame");
        let budget_ns = next_rand(&mut rng) % 500_000;
        if (round + slot) % 2 == 0 {
          let mut fut = Box::pin(reader.read_exact_at(frame, 0));
          let waker = Waker::noop();
          let mut cx = Context::from_waker(waker);
          match fut.as_mut().poll(&mut cx) {
            Poll::Ready((res, frame)) => {
              res.expect("racy read completed");
              drop(frame);
            }
            Poll::Pending => {
              drop(fut);
              orphan_cnt += 1;
            }
          }
        } else {
          match timeout(
            Duration::from_nanos(budget_ns),
            reader.read_exact_at(frame, 0),
          )
          .await
          {
            Ok((res, frame)) => {
              res.expect("timed read completed");
              drop(frame);
            }
            // The timeout dropped the future; the completion drain owns the frame.
            Err(_elapsed) => orphan_cnt += 1,
          }
        }
        op_done += 1;
      }
      wait_free(&pool).await;
    }
    assert!(
      orphan_cnt > 0,
      "cancellation phase never abandoned an in-flight read",
    );
    assert_eq!(op_done, OP_CNT, "positional operation count");
    wait_free(&pool).await;
    assert_eq!(
      pool.borrow().free_cnt(),
      FRAME_CNT,
      "cancelled frames leaked out of the owner pool",
    );

    // The fixed page must have survived every concurrent write.
    let frame = FramePool::alloc(&pool).expect("verify frame");
    let (res, next) = reader.read_exact_at(frame, 0).await;
    res.expect("final read");
    assert!(page_ok(next.as_init()), "fixed page was clobbered");
    drop(next);

    // Spot-check the last concurrent write.
    let last_batch = BATCH_CNT - 1;
    let off = (WRITE_SLOT_BASE + (last_batch as u64 % WRITE_SLOT_CNT)) * ALIGN_4K as u64;
    let frame = FramePool::alloc(&pool).expect("write verify frame");
    let (res, frame) = writer.read_exact_at(frame, off).await;
    res.expect("read back write");
    assert!(
      frame
        .as_init()
        .iter()
        .all(|&byte| byte == write_byte(last_batch)),
      "concurrent write did not land",
    );
    drop(frame);

    // Exhaustion is exact: the pool hands out every frame and then reports none.
    let mut held_li = Vec::with_capacity(FRAME_CNT);
    while let Some(frame) = FramePool::alloc(&pool) {
      held_li.push(frame);
    }
    assert_eq!(held_li.len(), FRAME_CNT, "pool handed out extra frames");
    assert!(FramePool::alloc(&pool).is_none(), "pool over-allocated");
    drop(held_li);
    assert_eq!(pool.borrow().free_cnt(), FRAME_CNT);

    let reader = Rc::try_unwrap(reader).expect("sole reader owner");
    reader.close().await.expect("close reader");
    writer.close().await.expect("close writer");
  });

  let _ = remove_dir_all(&dir);
}

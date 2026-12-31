//! Contract checks for the ownership-lending stream traits and scheduler hooks.
//!
//! Every mock below is `!Send`: its state lives behind `Rc`, exactly like a
//! stream that belongs to one core thread. The point of the file is that the
//! generic helpers never add a `Send` bound, so a state machine that holds
//! `&mut` across an `.await` still compiles and still runs.
//!
//! Each buffered mock read, each positioned access and each managed window
//! yields `Pending` once, so the poller below really suspends the future and
//! re-enters it on a later poll. That keeps the borrow-across-await path
//! exercised under Miri instead of completing on the first poll.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  mem::take,
  pin::{Pin, pin},
  rc::Rc,
  task::{Context, Poll, Waker},
};

use hio_trait::{
  AsyncReadAtRent, AsyncReadManaged, AsyncReadRent, AsyncReadRentVec, AsyncWriteAtRent,
  AsyncWriteRent, AsyncWriteRentVec, BufResult, Clock, IoBuf, IoBufMut, IoResult, IoVecBuf,
  IoVecBufMut, LocalSpawn, ReclaimHook, SetLen,
};

/// Future that reports `Pending` on its first poll and `Ready` on the second.
///
/// A single-shot yield is enough to force the poller to re-enter the outer
/// state machine, which is where a borrow held across an `.await` would show up
/// as a compile error.
fn pending_once() -> impl Future<Output = ()> {
  struct Once(bool);

  impl Future for Once {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
      if self.0 {
        Poll::Ready(())
      } else {
        self.0 = true;
        Poll::Pending
      }
    }
  }

  Once(false)
}

/// Drives `fut` to completion and reports its output beside the poll count.
///
/// The loop is the whole executor: a no-op waker plus a bounded spin. The bound
/// turns a future that never settles into a test failure instead of a hang.
fn drive<F: Future>(fut: F) -> (F::Output, u32) {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  let mut cnt = 0u32;
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return (out, cnt + 1);
    }
    cnt += 1;
    assert!(cnt < 256, "the future never became ready");
  }
}

/// State shared by every mock of one file or one connected pair.
struct MockState {
  /// Source bytes a read hands out, left to right.
  src: Vec<u8>,
  /// Cursor into `src` for a sequential read.
  rd_pos: Cell<usize>,
  /// Bytes accepted by a sequential write half.
  wr_sink: RefCell<Vec<u8>>,
  /// Bytes accepted by a positioned write.
  at_sink: RefCell<Vec<u8>>,
  /// Offset of the last positioned access.
  at_off: Cell<u64>,
  /// Scattered calls observed.
  vec_cnt: Cell<u32>,
  /// Flushes observed.
  flush_cnt: Cell<u32>,
  /// Half closes observed.
  shut_cnt: Cell<u32>,
}

impl MockState {
  /// Builds the state of one mock over `src`.
  fn new(src: &[u8]) -> Rc<Self> {
    Rc::new(Self {
      src: src.to_vec(),
      rd_pos: Cell::new(0),
      wr_sink: RefCell::new(Vec::new()),
      at_sink: RefCell::new(Vec::new()),
      at_off: Cell::new(0),
      vec_cnt: Cell::new(0),
      flush_cnt: Cell::new(0),
      shut_cnt: Cell::new(0),
    })
  }

  /// Copies the source bytes starting at `off` into `buf`.
  fn fill<B: IoBufMut>(&self, mut buf: B, off: usize) -> BufResult<usize, B> {
    let rest = &self.src[off.min(self.src.len())..];
    let n = rest.len().min(buf.buf_cap());
    {
      // SAFETY: only `0..n` is written below and then published by `set_len`.
      let dst = unsafe { buf.as_uninit() };
      for (slot, byte) in dst.iter_mut().zip(rest).take(n) {
        slot.write(*byte);
      }
    }
    // SAFETY: the first `n` bytes of the capacity were written above, `n` is at
    // most `buf_cap()`, so every byte below n is initialized.
    unsafe { SetLen::set_len(&mut buf, n) };
    (Ok(n), buf)
  }
}

/// Read half of a mock connected pair.
struct MockReadHalf {
  /// State shared with the write half.
  state: Rc<MockState>,
}

impl MockReadHalf {
  /// Wraps the state of one mock connection.
  fn new(state: Rc<MockState>) -> Self {
    Self { state }
  }

  /// Reads the next source bytes into `buf` after one pending poll.
  async fn read_into<B: IoBufMut>(&self, buf: B) -> BufResult<usize, B> {
    pending_once().await;
    let pos = self.state.rd_pos.get();
    let (res, buf) = self.state.fill(buf, pos);
    if let Ok(n) = res {
      self.state.rd_pos.set(pos + n);
    }
    (res, buf)
  }
}

impl AsyncReadRent for MockReadHalf {
  async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    self.read_into(buf).await
  }
}

impl AsyncReadRentVec for MockReadHalf {
  async fn read_vec<B: IoVecBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    self.state.vec_cnt.set(self.state.vec_cnt.get() + 1);
    (Ok(0), buf)
  }
}

/// The same read half reached through a shared reference.
///
/// A transport whose reads need only `&self`, such as a positional file, keeps
/// this shape, so the crate must leave the `&T` slot to the concrete type.
impl AsyncReadRent for &MockReadHalf {
  async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    self.read_into(buf).await
  }
}

impl AsyncReadRentVec for &MockReadHalf {
  async fn read_vec<B: IoVecBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    self.state.vec_cnt.set(self.state.vec_cnt.get() + 1);
    (Ok(0), buf)
  }
}

/// Write half of a mock connected pair.
struct MockWriteHalf {
  /// State shared with the read half.
  state: Rc<MockState>,
}

impl MockWriteHalf {
  /// Wraps the state of one mock connection.
  fn new(state: Rc<MockState>) -> Self {
    Self { state }
  }

  /// Records `buf` after one pending poll and reports its length.
  async fn write_from<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
    pending_once().await;
    let n = buf.buf_len();
    self
      .state
      .wr_sink
      .borrow_mut()
      .extend_from_slice(buf.as_init());
    (Ok(n), buf)
  }
}

impl AsyncWriteRent for MockWriteHalf {
  async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    self.write_from(buf).await
  }

  async fn flush(&mut self) -> IoResult<()> {
    self.state.flush_cnt.set(self.state.flush_cnt.get() + 1);
    Ok(())
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    self.state.shut_cnt.set(self.state.shut_cnt.get() + 1);
    Ok(())
  }
}

/// The same write half reached through a shared reference.
impl AsyncWriteRent for &MockWriteHalf {
  async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    self.write_from(buf).await
  }

  async fn flush(&mut self) -> IoResult<()> {
    self.state.flush_cnt.set(self.state.flush_cnt.get() + 1);
    Ok(())
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    self.state.shut_cnt.set(self.state.shut_cnt.get() + 1);
    Ok(())
  }
}

impl AsyncWriteRentVec for MockWriteHalf {
  async fn write_vec<B: IoVecBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    self.state.vec_cnt.set(self.state.vec_cnt.get() + 1);
    let n = buf.total_len();
    (Ok(n), buf)
  }
}

impl AsyncWriteRentVec for &MockWriteHalf {
  async fn write_vec<B: IoVecBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    self.state.vec_cnt.set(self.state.vec_cnt.get() + 1);
    let n = buf.total_len();
    (Ok(n), buf)
  }
}

/// Positional file mock: reads only need `&self`, writes need `&mut self`.
struct MockFile {
  /// State shared with the connected pair of the same test.
  state: Rc<MockState>,
}

impl MockFile {
  /// Wraps the state of one mock file.
  fn new(state: Rc<MockState>) -> Self {
    Self { state }
  }
}

impl AsyncReadAtRent for MockFile {
  async fn read_at<B: IoBufMut>(&self, buf: B, off: u64) -> BufResult<usize, B> {
    pending_once().await;
    self.state.at_off.set(off);
    let start = usize::try_from(off).unwrap_or(usize::MAX);
    self.state.fill(buf, start)
  }
}

impl AsyncWriteAtRent for MockFile {
  async fn write_at<B: IoBuf>(&self, buf: B, off: u64) -> BufResult<usize, B> {
    pending_once().await;
    self.state.at_off.set(off);
    let n = buf.buf_len();
    self
      .state
      .at_sink
      .borrow_mut()
      .extend_from_slice(buf.as_init());
    (Ok(n), buf)
  }
}

/// Ring-backed source that lends a window instead of copying into a buffer.
struct MockWindow {
  /// Bytes held by the mock ring.
  data: Vec<u8>,
  /// Cursor of the next window.
  pos: usize,
  /// Windows handed out, read through `Rc` so the mock stays `!Send`.
  fill_cnt: Rc<Cell<u32>>,
}

impl MockWindow {
  /// Builds one window source over `data`.
  fn new(data: &[u8], fill_cnt: Rc<Cell<u32>>) -> Self {
    Self {
      data: data.to_vec(),
      pos: 0,
      fill_cnt,
    }
  }
}

impl AsyncReadManaged for MockWindow {
  async fn fill_buf(&mut self) -> IoResult<&[u8]> {
    self.fill_cnt.set(self.fill_cnt.get() + 1);
    pending_once().await;
    Ok(&self.data[self.pos.min(self.data.len())..])
  }

  fn consume(&mut self, amt: usize) {
    self.pos = self.pos.saturating_add(amt).min(self.data.len());
  }
}

/// Reads once, then once more in scattered form, then once sequentially.
///
/// The third call reuses the buffer handed back by the first read, so the helper
/// keeps the borrow of `src` alive across two suspensions and interleaves three
/// different buffer shapes on the way.
async fn forward_read<A: AsyncReadRentVec + ?Sized>(src: &mut A, len: usize) -> IoResult<usize> {
  // Reserve capacity without initializing it: the mock writes through
  // `as_uninit` and then calls `set_len`, and reading the prefix below makes
  // Miri validate that `set_len` exposed only bytes the mock initialized.
  let (res, buf) = src.read(Vec::<u8>::with_capacity(len)).await;
  let n = res?;
  assert!(buf.as_init().iter().all(u8::is_ascii));
  let (res, _vec) = src.read_vec(vec![vec![0u8; len]]).await;
  res?;
  let (res, _buf) = src.read(buf).await;
  res.map(|m| n + m)
}

/// Writes, then writes a scattered form, then flushes and half closes.
async fn forward_write<A: AsyncWriteRentVec + ?Sized>(dst: &mut A) -> IoResult<usize> {
  let (res, buf) = dst.write(b"abc".to_vec()).await;
  let n = res?;
  let (res, _buf) = dst.write_vec(vec![buf]).await;
  res?;
  dst.flush().await?;
  dst.shutdown().await?;
  Ok(n)
}

/// Reads twice at different offsets through a positional source.
async fn forward_read_at<A: AsyncReadAtRent + ?Sized>(src: &A, off: u64) -> IoResult<usize> {
  let (res, _buf) = src.read_at(vec![0u8; 4], off).await;
  let (res2, _buf) = src.read_at(vec![0u8; 2], off + 1).await;
  Ok(res? + res2?)
}

/// Writes twice at different offsets through a positional sink.
async fn forward_write_at<A: AsyncWriteAtRent + ?Sized>(dst: &mut A, off: u64) -> IoResult<usize> {
  let (res, buf) = dst.write_at(b"pq".to_vec(), off).await;
  let n = res?;
  let (res, _buf) = dst.write_at(buf, off + 1).await;
  res?;
  Ok(n)
}

/// Drains whole words from a managed source, one window at a time.
///
/// The window slice borrows `src`, so `consume` can only run once the slice is
/// no longer used; the block makes that release explicit.
async fn drain_word<A: AsyncReadManaged + ?Sized>(src: &mut A) -> IoResult<usize> {
  let mut total = 0usize;
  loop {
    let (stop, hit_end) = {
      let win = src.fill_buf().await?;
      if win.is_empty() {
        return Ok(total);
      }
      let stop = win
        .iter()
        .position(|byte| *byte == b' ')
        .map_or(win.len(), |pos| pos + 1);
      (stop, win[stop - 1] == b' ')
    };
    total += stop;
    src.consume(stop);
    if hit_end {
      return Ok(total);
    }
  }
}

#[test]
fn copy_stream_keeps_borrow_across_await() {
  let state = MockState::new(b"hello");
  let mut rd = MockReadHalf::new(Rc::clone(&state));
  let mut wr = MockWriteHalf::new(Rc::clone(&state));

  let (out, poll_cnt) = drive(forward_read(&mut rd, 8));
  assert_eq!(out.unwrap(), 5);
  // Two suspending reads and one immediate scattered read: three polls mean
  // the outer state machine was really resumed, not completed in one pass.
  assert_eq!(poll_cnt, 3);
  let (out, _) = drive(forward_write(&mut wr));
  assert_eq!(out.unwrap(), 3);

  // The write half recorded its payload in the state shared with the read half.
  assert_eq!(&*state.wr_sink.borrow(), b"abc");
  assert_eq!(state.vec_cnt.get(), 2);
  assert_eq!(state.flush_cnt.get(), 1);
  assert_eq!(state.shut_cnt.get(), 1);
}

#[test]
fn shared_half_pair_read_write() {
  let state = MockState::new(b"xy");
  let pair_rd = MockReadHalf::new(Rc::clone(&state));
  let pair_wr = MockWriteHalf::new(Rc::clone(&state));

  // Both calls go through the `&MockReadHalf` and `&MockWriteHalf`
  // implementations, which coexist with the `&mut T` forwarding impl.
  let (res, buf) = drive((&pair_rd).read(vec![0u8; 4])).0;
  assert_eq!(res.unwrap(), 2);
  let (res, _buf) = drive((&pair_wr).write(buf)).0;
  assert_eq!(res.unwrap(), 2);
  let (res, _buf) = drive((&pair_wr).write_vec(vec![b"z".to_vec()])).0;
  assert_eq!(res.unwrap(), 1);
  drive((&pair_wr).flush()).0.unwrap();
  drive((&pair_wr).shutdown()).0.unwrap();

  assert_eq!(&*state.wr_sink.borrow(), b"xy");
  assert_eq!(state.vec_cnt.get(), 1);
  assert_eq!(state.flush_cnt.get(), 1);
  assert_eq!(state.shut_cnt.get(), 1);
}

#[test]
fn borrow_forward_across_stream_trait() {
  let state = MockState::new(b"abcdef");

  // Every call that passes a `&mut` reference names `&mut T` as the implementor,
  // so it can only compile through the forwarding impls of the stream traits.
  let mut rd = MockReadHalf::new(Rc::clone(&state));
  let mut rd_ref = &mut rd;
  let (out, _) = drive(forward_read::<&mut MockReadHalf>(&mut rd_ref, 4));
  assert_eq!(out.unwrap(), 6);

  let mut wr = MockWriteHalf::new(Rc::clone(&state));
  let mut wr_ref = &mut wr;
  let (out, _) = drive(forward_write::<&mut MockWriteHalf>(&mut wr_ref));
  assert_eq!(out.unwrap(), 3);

  let file = MockFile::new(Rc::clone(&state));
  let (out, _) = drive(forward_read_at::<MockFile>(&file, 1));
  assert_eq!(out.unwrap(), 6);
  assert_eq!(state.at_off.get(), 2);

  let mut sink = MockFile::new(Rc::clone(&state));
  let mut sink_ref = &mut sink;
  let (out, _) = drive(forward_write_at::<&mut MockFile>(&mut sink_ref, 4));
  assert_eq!(out.unwrap(), 2);
  assert_eq!(&*state.at_sink.borrow(), b"pqpq");

  let fill_cnt = Rc::new(Cell::new(0));
  let mut win = MockWindow::new(b"ab ", Rc::clone(&fill_cnt));
  let mut win_ref = &mut win;
  let (out, _) = drive(drain_word::<&mut MockWindow>(&mut win_ref));
  assert_eq!(out.unwrap(), 3);
  assert_eq!(fill_cnt.get(), 1);
}

#[test]
fn positioned_file_forward_over_borrow() {
  let state = MockState::new(b"0123456789");
  let file = MockFile::new(Rc::clone(&state));
  let mut sink = MockFile::new(Rc::clone(&state));

  // Two generic helpers, each holding its borrow across two suspensions.
  let (out, poll_cnt) = drive(forward_read_at(&file, 2));
  assert_eq!(out.unwrap(), 6);
  assert!(poll_cnt > 2, "both positional reads suspend once");

  let (out, _) = drive(forward_write_at(&mut sink, 2));
  assert_eq!(out.unwrap(), 2);
  assert_eq!(&*state.at_sink.borrow(), b"pqpq");
  assert_eq!(state.at_off.get(), 3);

  // A shared reference to the file is itself a positional source.
  let shared = &file;
  let (out, _) = drive(forward_read_at::<&MockFile>(&shared, 0));
  assert_eq!(out.unwrap(), 6);

  // An exclusive reference forwards too, because a positional read only needs
  // `&self` once the receiver is borrowed.
  let mut owned = MockFile::new(Rc::clone(&state));
  let borrowed = &mut owned;
  let (out, _) = drive(forward_read_at::<&mut MockFile>(&borrowed, 1));
  assert_eq!(out.unwrap(), 6);
}

#[test]
fn managed_window_forward_over_borrow() {
  let fill_cnt = Rc::new(Cell::new(0));
  let mut win = MockWindow::new(b"ab cd", Rc::clone(&fill_cnt));

  // The first word ends at the space, so the loop stops after one window.
  let (out, poll_cnt) = drive(drain_word(&mut win));
  assert_eq!(out.unwrap(), 3);
  assert_eq!(fill_cnt.get(), 1);
  assert!(poll_cnt > 1, "a window suspends once before it is ready");
  assert_eq!(win.pos, 3);

  // The tail carries no space, so the loop drains two more windows and ends on
  // an empty one.
  let (out, _) = drive(drain_word(&mut win));
  assert_eq!(out.unwrap(), 2);
  assert_eq!(fill_cnt.get(), 3);
  assert_eq!(win.pos, 5);
}

/// One queued task future.
type SpawnFut = Pin<Box<dyn Future<Output = ()>>>;

/// Spawner that keeps queued tasks on the owning thread.
#[derive(Default)]
struct MockSpawn {
  /// Tasks queued so far.
  spawn_cnt: Cell<u32>,
  /// Queued tasks, drained by the test.
  fut_li: RefCell<Vec<SpawnFut>>,
}

impl LocalSpawn for MockSpawn {
  fn spawn_boxed(&self, fut: SpawnFut) {
    self.spawn_cnt.set(self.spawn_cnt.get() + 1);
    self.fut_li.borrow_mut().push(fut);
  }
}

/// Queues a `!Send` task that bumps `hit_cnt` once it runs.
fn spawn_counter<S: LocalSpawn + ?Sized>(spawner: &S, hit_cnt: Rc<Cell<usize>>) {
  spawner.spawn_boxed(Box::pin(async move {
    pending_once().await;
    hit_cnt.set(hit_cnt.get() + 1);
  }));
}

/// Clock frozen at one reading, reachable only on the owning thread.
struct MockClock {
  /// Reading reported by every call.
  now: Rc<Cell<u64>>,
}

impl Clock for MockClock {
  fn now_ns(&self) -> u64 {
    self.now.get()
  }
}

/// Reads the clock through any `Clock`, including a reference or an `Rc`.
fn read_clock<C: Clock + ?Sized>(clock: &C) -> u64 {
  clock.now_ns()
}

#[test]
fn sched_spawn_and_clock_forward() {
  let hit_cnt = Rc::new(Cell::new(0));
  let spawner = MockSpawn::default();

  // Direct, then through `&T`, then through `Rc<T>`.
  spawn_counter(&spawner, Rc::clone(&hit_cnt));
  spawn_counter::<&MockSpawn>(&&spawner, Rc::clone(&hit_cnt));
  let shared = Rc::new(MockSpawn::default());
  spawn_counter::<Rc<MockSpawn>>(&shared, Rc::clone(&hit_cnt));

  assert_eq!(spawner.spawn_cnt.get(), 2);
  assert_eq!(shared.spawn_cnt.get(), 1);

  let task_li = take(&mut *spawner.fut_li.borrow_mut());
  for task in task_li {
    drive(task);
  }
  let task_li = take(&mut *shared.fut_li.borrow_mut());
  for task in task_li {
    drive(task);
  }
  assert_eq!(hit_cnt.get(), 3);

  let clock = MockClock {
    now: Rc::new(Cell::new(7_000)),
  };
  assert_eq!(read_clock(&clock), 7_000);
  assert_eq!(read_clock::<&MockClock>(&&clock), 7_000);
  let clock_rc = Rc::new(MockClock {
    now: Rc::new(Cell::new(8_000)),
  });
  assert_eq!(read_clock::<Rc<MockClock>>(&clock_rc), 8_000);
  clock_rc.now.set(9_000);
  assert_eq!(clock_rc.now_ns(), 9_000);
}

/// Reclaim subscriber that records every tick it is offered.
struct MockReclaim {
  /// Ticks received.
  tick_cnt: Rc<Cell<u32>>,
  /// Timestamp of the last tick.
  last_ns: Rc<Cell<u64>>,
}

impl MockReclaim {
  /// Subscriber sharing the counters of one test.
  fn new(tick_cnt: &Rc<Cell<u32>>, last_ns: &Rc<Cell<u64>>) -> Self {
    Self {
      tick_cnt: Rc::clone(tick_cnt),
      last_ns: Rc::clone(last_ns),
    }
  }
}

impl ReclaimHook for MockReclaim {
  fn on_reclaim(&self, now_ns: u64) {
    self.tick_cnt.set(self.tick_cnt.get() + 1);
    self.last_ns.set(now_ns);
  }
}

/// Fires one reclaim tick through any `ReclaimHook`, including a reference.
fn fire_hook<H: ReclaimHook + ?Sized>(hook: &H, now_ns: u64) {
  hook.on_reclaim(now_ns);
}

#[test]
fn reclaim_hook_through_rc_dyn() {
  let tick_cnt = Rc::new(Cell::new(0));
  let last_ns = Rc::new(Cell::new(0));
  let direct = MockReclaim::new(&tick_cnt, &last_ns);

  // Direct, then through `&T`, then through `Rc<T>`.
  direct.on_reclaim(10);
  fire_hook::<&MockReclaim>(&&direct, 20);
  let boxed = Rc::new(MockReclaim::new(&tick_cnt, &last_ns));
  fire_hook::<Rc<MockReclaim>>(&boxed, 30);
  assert_eq!(tick_cnt.get(), 3);
  assert_eq!(last_ns.get(), 30);

  // A registry keeps its subscriber behind `Rc<dyn ReclaimHook>`, which needs
  // the method to stay dyn-compatible and the `Rc<T>` impl to forward.
  let hook_li: Vec<Rc<dyn ReclaimHook>> = vec![Rc::new(direct), Rc::new(boxed)];
  for hook in &hook_li {
    hook.on_reclaim(40);
  }
  assert_eq!(tick_cnt.get(), 5);
  assert_eq!(last_ns.get(), 40);
}

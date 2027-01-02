//! Shared `!Send` stream mocks and single-thread test driver for trait contract tests.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use hio_trait::{
  AsyncReadAtRent, AsyncReadManaged, AsyncReadRent, AsyncReadRentVec, AsyncWriteAtRent,
  AsyncWriteRent, AsyncWriteRentVec, BufResult, IoBuf, IoBufMut, IoResult, IoVecBuf, IoVecBufMut,
  SetLen, yield_once,
};

/// Drives `fut` to completion and reports its output beside the poll count.
pub fn drive<F: Future>(fut: F) -> (F::Output, u32) {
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
pub struct MockState {
  /// Source bytes a read hands out, left to right.
  pub src: Vec<u8>,
  /// Cursor into `src` for a sequential read.
  pub rd_pos: Cell<usize>,
  /// Bytes accepted by a sequential write half.
  pub wr_sink: RefCell<Vec<u8>>,
  /// Bytes accepted by a positioned write.
  pub at_sink: RefCell<Vec<u8>>,
  /// Offset of the last positioned access.
  pub at_off: Cell<u64>,
  /// Scattered calls observed.
  pub vec_cnt: Cell<u32>,
  /// Flushes observed.
  pub flush_cnt: Cell<u32>,
  /// Half closes observed.
  pub shut_cnt: Cell<u32>,
}

impl MockState {
  /// Builds the state of one mock over `src`.
  pub fn new(src: &[u8]) -> Rc<Self> {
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
  pub fn fill<B: IoBufMut>(&self, mut buf: B, off: usize) -> BufResult<usize, B> {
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
pub struct MockReadHalf {
  state: Rc<MockState>,
}

impl MockReadHalf {
  /// Wraps the state of one mock connection.
  pub fn new(state: Rc<MockState>) -> Self {
    Self { state }
  }

  /// Reads the next source bytes into `buf` after one pending poll.
  async fn read_into<B: IoBufMut>(&self, buf: B) -> BufResult<usize, B> {
    yield_once().await;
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
pub struct MockWriteHalf {
  state: Rc<MockState>,
}

impl MockWriteHalf {
  /// Wraps the state of one mock connection.
  pub fn new(state: Rc<MockState>) -> Self {
    Self { state }
  }

  /// Records `buf` after one pending poll and reports its length.
  async fn write_from<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
    yield_once().await;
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

/// Positional file mock: reads only need `&self`, writes also borrow `&self`.
pub struct MockFile {
  state: Rc<MockState>,
}

impl MockFile {
  /// Wraps the state of one mock file.
  pub fn new(state: Rc<MockState>) -> Self {
    Self { state }
  }
}

impl AsyncReadAtRent for MockFile {
  async fn read_at<B: IoBufMut>(&self, buf: B, off: u64) -> BufResult<usize, B> {
    yield_once().await;
    self.state.at_off.set(off);
    let start = off.min(usize::MAX as u64) as usize;
    self.state.fill(buf, start)
  }
}

impl AsyncWriteAtRent for MockFile {
  async fn write_at<B: IoBuf>(&self, buf: B, off: u64) -> BufResult<usize, B> {
    yield_once().await;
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
pub struct MockWindow {
  data: Vec<u8>,
  pub pos: usize,
  fill_cnt: Rc<Cell<u32>>,
}

impl MockWindow {
  /// Builds one window source over `data`.
  pub fn new(data: &[u8], fill_cnt: Rc<Cell<u32>>) -> Self {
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
    yield_once().await;
    Ok(&self.data[self.pos.min(self.data.len())..])
  }

  fn consume(&mut self, amt: usize) {
    self.pos = self.pos.saturating_add(amt).min(self.data.len());
  }
}

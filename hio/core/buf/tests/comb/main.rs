//! Behavior of the zero-boxing stream combinators under a single-thread
//! executor and fragmented mock transports.

use std::{
  array::from_fn,
  cell::{Cell, RefCell},
  future::poll_fn,
  ptr::copy_nonoverlapping,
  slice::from_raw_parts,
  task::Poll,
};

use hio_buf::{
  AlignedBuf, BufPool, IoPair, ReadAtRentExt, ReadRentExt, SizeClass, WriteAtRentExt, WriteRentExt,
  copy_managed, copy_managed_pooled,
};
use hio_test_support::block_on;
use hio_trait::{
  AsyncReadAtRent, AsyncReadManaged, AsyncReadRent, AsyncReadRentVec, AsyncWriteAtRent,
  AsyncWriteRent, AsyncWriteRentVec, BufResult, ErrorKind, IoBuf, IoBufMut, IoError, IoResult,
  IoSliceRaw, IoVecBuf, IoVecBufMut, SetLen,
};

/// Entries a mock driver offers in its scatter/gather table.
const TABLE_CAP: usize = 4;

/// Offset and payload of one write accepted by [`AtSink`].
type AtEntry = (u64, Vec<u8>);

/// Writes accepted by [`AtSink`], in call order.
type AtLog = RefCell<Vec<AtEntry>>;

/// Completes on the second poll, so every mock call yields exactly once.
async fn yield_once() {
  let first = Cell::new(true);
  poll_fn(move |cx| {
    if first.replace(false) {
      cx.waker().wake_by_ref();
      Poll::Pending
    } else {
      Poll::Ready(())
    }
  })
  .await;
}

/// Sequential source that hands out at most `frag` bytes per call.
struct FragSrc {
  /// Whole payload.
  data: Vec<u8>,
  /// Bytes already handed out.
  pos: usize,
  /// Largest slice of one call.
  frag: usize,
  /// Emits `Interrupted` every `interrupt_gap` calls; zero disables it.
  interrupt_gap: usize,
  /// Number of calls made so far.
  call_cnt: usize,
  /// Error returned once on the next call.
  fail_kind: Option<ErrorKind>,
  /// Leaves the visible length untouched after a copy, so the caller sees a
  /// stream that reports progress without publishing it.
  no_set_len: bool,
  /// Calls that report `Interrupted` before making progress.
  interrupt_left: usize,
  /// Offered capacity of every call, so a test can tell whether the caller
  /// handed the full buffer or a strictly smaller positioned view.
  type_li: Vec<usize>,
}

impl FragSrc {
  fn new(data: &[u8], frag: usize) -> Self {
    Self {
      data: data.to_vec(),
      pos: 0,
      frag,
      interrupt_gap: 0,
      call_cnt: 0,
      fail_kind: None,
      no_set_len: false,
      interrupt_left: 0,
      type_li: Vec::new(),
    }
  }
}

impl AsyncReadRent for FragSrc {
  async fn read<B: IoBufMut>(&mut self, mut buf: B) -> BufResult<usize, B> {
    self.type_li.push(buf.buf_cap());
    yield_once().await;
    self.call_cnt += 1;
    if self.interrupt_left > 0 {
      self.interrupt_left -= 1;
      return (Err(IoError::new(ErrorKind::Interrupted)), buf);
    }
    if self.interrupt_gap != 0 && self.call_cnt.is_multiple_of(self.interrupt_gap) {
      return (Err(IoError::new(ErrorKind::Interrupted)), buf);
    }
    if let Some(kind) = self.fail_kind.take() {
      return (Err(IoError::new(kind)), buf);
    }
    let left = self.data.len() - self.pos;
    if left == 0 {
      return (Ok(0), buf);
    }
    let take = left.min(self.frag).min(buf.buf_cap());
    // SAFETY: the copy below initializes exactly the `take` bytes that
    // `set_len` publishes.
    let head = unsafe { buf.as_uninit().as_mut_ptr().cast::<u8>() };
    // SAFETY: `take` readable bytes start at `pos` inside the payload, and
    // `take` stays inside the whole writable capacity of `buf`.
    unsafe { copy_nonoverlapping(self.data[self.pos..self.pos + take].as_ptr(), head, take) };
    if !self.no_set_len {
      // SAFETY: the copy above initialized exactly the first `take` bytes.
      unsafe { SetLen::set_len(&mut buf, take) };
    }
    self.pos += take;
    (Ok(take), buf)
  }
}

impl AsyncReadRentVec for FragSrc {
  async fn read_vec<B: IoVecBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    (Err(IoError::new(ErrorKind::Unsupported)), buf)
  }
}

/// Positional source that records every requested offset.
///
/// The payload behaves as a periodic source indexed by the offset, so even a
/// huge offset still makes progress and the overflow guard can be exercised.
struct AtSrc {
  /// Whole payload.
  data: Vec<u8>,
  /// Largest slice of one call.
  frag: usize,
  /// Offsets of every call, retries included.
  off_li: RefCell<Vec<u64>>,
  /// Number of calls made so far.
  call_cnt: Cell<usize>,
  /// Emits `Interrupted` every `interrupt_gap` calls; zero disables it.
  interrupt_gap: usize,
  /// Error returned once on the next call.
  fail_kind: Cell<Option<ErrorKind>>,
  /// Leaves the visible length untouched after a copy.
  no_set_len: bool,
}

impl AtSrc {
  fn new(data: &[u8], frag: usize) -> Self {
    Self {
      data: data.to_vec(),
      frag,
      off_li: RefCell::new(Vec::new()),
      call_cnt: Cell::new(0),
      interrupt_gap: 0,
      fail_kind: Cell::new(None),
      no_set_len: false,
    }
  }
}

impl AsyncReadAtRent for AtSrc {
  async fn read_at<B: IoBufMut>(&self, mut buf: B, off: u64) -> BufResult<usize, B> {
    yield_once().await;
    self.off_li.borrow_mut().push(off);
    let cnt = self.call_cnt.get() + 1;
    self.call_cnt.set(cnt);
    if self.interrupt_gap != 0 && cnt.is_multiple_of(self.interrupt_gap) {
      return (Err(IoError::new(ErrorKind::Interrupted)), buf);
    }
    if let Some(kind) = self.fail_kind.take() {
      return (Err(IoError::new(kind)), buf);
    }
    let base = (off % self.data.len() as u64) as usize;
    let take = (self.data.len() - base).min(self.frag).min(buf.buf_cap());
    // SAFETY: the copy below initializes exactly the `take` bytes that
    // `set_len` publishes.
    let head = unsafe { buf.as_uninit().as_mut_ptr().cast::<u8>() };
    // SAFETY: `take` readable bytes start at `base` inside the payload, and
    // `take` stays inside the whole writable capacity of `buf`.
    unsafe { copy_nonoverlapping(self.data[base..base + take].as_ptr(), head, take) };
    if !self.no_set_len {
      // SAFETY: the copy above initialized exactly the first `take` bytes.
      unsafe { SetLen::set_len(&mut buf, take) };
    }
    (Ok(take), buf)
  }
}

/// Sequential sink that records every accepted byte.
struct FragSink {
  /// Accepted bytes.
  out: Vec<u8>,
  /// Largest accepted slice of one call.
  frag: usize,
  /// Reports `Ok(0)` this many times before accepting anything.
  zero_left: usize,
  /// Fails once this many bytes were accepted.
  fail_at: Option<usize>,
  /// Kind of the injected failure once `fail_at` is reached.
  fail_kind: ErrorKind,
  /// Emits `Interrupted` every `interrupt_gap` calls; zero disables it.
  interrupt_gap: usize,
  /// Calls that report `Interrupted` before making progress.
  interrupt_left: usize,
  /// Number of calls made so far.
  call_cnt: usize,
  /// Offered initialized length of every write call, distinguishing the whole
  /// buffer from a strictly smaller positioned view.
  type_li: Vec<usize>,
}

impl FragSink {
  fn new(frag: usize) -> Self {
    Self {
      out: Vec::new(),
      frag,
      zero_left: 0,
      fail_at: None,
      fail_kind: ErrorKind::BrokenPipe,
      interrupt_gap: 0,
      interrupt_left: 0,
      call_cnt: 0,
      type_li: Vec::new(),
    }
  }

  /// Whether the next call has to report an injected failure.
  fn failed(&self) -> bool {
    self.fail_at.is_some_and(|at| self.out.len() >= at)
  }
}

impl AsyncWriteRent for FragSink {
  async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    self.type_li.push(buf.buf_len());
    yield_once().await;
    self.call_cnt += 1;
    if self.interrupt_left > 0 {
      self.interrupt_left -= 1;
      return (Err(IoError::new(ErrorKind::Interrupted)), buf);
    }
    if self.interrupt_gap != 0 && self.call_cnt.is_multiple_of(self.interrupt_gap) {
      return (Err(IoError::new(ErrorKind::Interrupted)), buf);
    }
    if self.zero_left > 0 {
      self.zero_left -= 1;
      return (Ok(0), buf);
    }
    if self.failed() {
      return (Err(IoError::new(self.fail_kind)), buf);
    }
    let take = buf.buf_len().min(self.frag);
    self.out.extend_from_slice(&buf.as_init()[..take]);
    (Ok(take), buf)
  }

  async fn flush(&mut self) -> IoResult<()> {
    Ok(())
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    Ok(())
  }
}

impl AsyncWriteRentVec for FragSink {
  async fn write_vec<B: IoVecBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    yield_once().await;
    self.call_cnt += 1;
    if self.interrupt_left > 0 {
      self.interrupt_left -= 1;
      return (Err(IoError::new(ErrorKind::Interrupted)), buf);
    }
    if self.interrupt_gap != 0 && self.call_cnt.is_multiple_of(self.interrupt_gap) {
      return (Err(IoError::new(ErrorKind::Interrupted)), buf);
    }
    if self.zero_left > 0 {
      self.zero_left -= 1;
      return (Ok(0), buf);
    }
    if self.failed() {
      return (Err(IoError::new(self.fail_kind)), buf);
    }
    let mut table = [IoSliceRaw::EMPTY; TABLE_CAP];
    let (raw, entry_cnt) = buf.into_raw_vec(&mut table);
    let mut left = self.frag;
    let mut cnt = 0usize;
    for entry in &table[..entry_cnt] {
      if left == 0 {
        break;
      }
      let take = entry.len.min(left);
      if take == 0 {
        continue;
      }
      // SAFETY: the decomposition wrote one live entry per buffer, so the
      // address names `len` initialized readable bytes the token keeps alive.
      let part = unsafe { from_raw_parts(entry.ptr, take) };
      self.out.extend_from_slice(part);
      cnt += take;
      left -= take;
    }
    // SAFETY: `raw` came from the one un-restored `into_raw_vec` call above.
    let buf = unsafe { B::from_raw(raw) };
    (Ok(cnt), buf)
  }
}

/// Positional sink that records every accepted write.
struct AtSink {
  /// Largest accepted slice of one call.
  frag: usize,
  /// Reports `Ok(0)` this many times before accepting anything.
  zero_left: Cell<usize>,
  /// Fails once this many bytes were accepted.
  fail_at: Option<usize>,
  /// Offset and payload of every accepted call.
  at_li: AtLog,
}

impl AtSink {
  fn new(frag: usize) -> Self {
    Self {
      frag,
      zero_left: Cell::new(0),
      fail_at: None,
      at_li: RefCell::new(Vec::new()),
    }
  }

  /// Bytes accepted so far.
  fn done(&self) -> usize {
    self.at_li.borrow().iter().map(|(_, data)| data.len()).sum()
  }
}

impl AsyncWriteAtRent for AtSink {
  async fn write_at<B: IoBuf>(&self, buf: B, off: u64) -> BufResult<usize, B> {
    yield_once().await;
    let zero_left = self.zero_left.get();
    if zero_left > 0 {
      self.zero_left.set(zero_left - 1);
      return (Ok(0), buf);
    }
    if self.fail_at.is_some_and(|at| self.done() >= at) {
      return (Err(IoError::new(ErrorKind::BrokenPipe)), buf);
    }
    let take = buf.buf_len().min(self.frag);
    self
      .at_li
      .borrow_mut()
      .push((off, buf.as_init()[..take].to_vec()));
    (Ok(take), buf)
  }
}

/// Managed source that yields windows of a scripted fill size.
struct WinSrc {
  /// Whole payload.
  data: Vec<u8>,
  /// Bytes already consumed.
  pos: usize,
  /// Fill size used while `fill_cnt` is below `small_cnt`.
  small_frag: usize,
  /// Fill size used afterwards.
  big_frag: usize,
  /// Number of fills served at `small_frag`.
  small_cnt: usize,
  /// Number of fills made so far.
  fill_cnt: usize,
  /// Fails once `pos` reaches this offset.
  fail_at: Option<usize>,
}

impl WinSrc {
  fn new(data: &[u8], frag: usize) -> Self {
    Self {
      data: data.to_vec(),
      pos: 0,
      small_frag: frag,
      big_frag: frag,
      small_cnt: 0,
      fill_cnt: 0,
      fail_at: None,
    }
  }
}

impl AsyncReadManaged for WinSrc {
  async fn fill_buf(&mut self) -> IoResult<&[u8]> {
    yield_once().await;
    if self.fail_at.is_some_and(|at| self.pos >= at) {
      self.fail_at = None;
      return Err(IoError::new(ErrorKind::ConnectionReset));
    }
    let frag = if self.fill_cnt < self.small_cnt {
      self.small_frag
    } else {
      self.big_frag
    };
    self.fill_cnt += 1;
    let end = (self.pos + frag).min(self.data.len());
    Ok(&self.data[self.pos..end])
  }

  fn consume(&mut self, amt: usize) {
    self.pos += amt;
  }
}

/// Payload with a non-repeating byte pattern.
fn payload(len: usize) -> Vec<u8> {
  (0..len).map(|idx| (idx % 251) as u8).collect()
}

/// Offsets after dropping a retry that repeated the previous one.
fn off_progress(off_li: &[u64]) -> Vec<u64> {
  let mut out = Vec::new();
  for &off in off_li {
    if out.last() != Some(&off) {
      out.push(off);
    }
  }
  out
}

#[test]
fn read_exact_fills_vec_box_and_aligned() {
  let src = b"fragmented stream";

  let mut stream = FragSrc::new(src, 2);
  stream.interrupt_gap = 3;
  let vec = Vec::with_capacity(src.len());
  let (res, vec) = block_on(stream.read_exact(vec));
  res.unwrap();
  assert_eq!(&vec[..], src);
  assert_eq!(vec.capacity(), src.len());

  let mut stream = FragSrc::new(src, 1);
  let boxed = vec![0u8; src.len()].into_boxed_slice();
  let (res, boxed) = block_on(stream.read_exact(boxed));
  res.unwrap();
  assert_eq!(&boxed[..], src);

  let mut stream = FragSrc::new(src, 3);
  stream.interrupt_gap = 2;
  let aligned = AlignedBuf::with_cap(src.len());
  let (res, aligned) = block_on(stream.read_exact(aligned));
  res.unwrap();
  assert_eq!(aligned.as_slice(), src);
  assert_eq!(aligned.len(), src.len());

  let mut empty = FragSrc::new(src, 1);
  empty.fail_kind = Some(ErrorKind::BrokenPipe);
  let (res, empty) = block_on(empty.read_exact(Vec::new()));
  res.unwrap();
  assert!(empty.is_empty());
}

#[test]
fn read_exact_eof_and_error_keep_buf() {
  let mut stream = FragSrc::new(b"abc", 2);
  let vec = Vec::with_capacity(8);
  let (res, vec) = block_on(stream.read_exact(vec));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::UnexpectedEof);
  assert_eq!(&vec[..], b"abc");
  assert_eq!(vec.capacity(), 8);

  let mut stream = FragSrc::new(b"abcdef", 2);
  stream.fail_kind = Some(ErrorKind::BrokenPipe);
  let vec = Vec::with_capacity(6);
  let head = vec.as_ptr();
  let (res, vec) = block_on(stream.read_exact(vec));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::BrokenPipe);
  assert_eq!(vec.as_ptr(), head);
  assert!(vec.is_empty());
}

#[test]
fn stream_len_shrink_keeps_buf() {
  let mut stream = FragSrc::new(b"abcdef", 2);
  stream.no_set_len = true;
  let vec = Vec::with_capacity(6);
  let head = vec.as_ptr();
  let (res, vec) = block_on(stream.read_exact(vec));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::InvalidData);
  assert_eq!(vec.as_ptr(), head);
  assert_eq!(vec.capacity(), 6);
  assert!(vec.is_empty());

  let mut src = AtSrc::new(b"abcdef", 2);
  src.no_set_len = true;
  let buf = Vec::with_capacity(6);
  let head = buf.as_ptr();
  let (res, buf) = block_on(src.read_exact_at(buf, 0));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::InvalidData);
  assert_eq!(buf.as_ptr(), head);
  assert_eq!(buf.capacity(), 6);

  // One call fills the whole capacity, so the final iteration itself has to
  // reject the stream that reported progress without publishing it.
  let mut stream = FragSrc::new(b"abcdef", 6);
  stream.no_set_len = true;
  let vec = Vec::with_capacity(6);
  let head = vec.as_ptr();
  let (res, vec) = block_on(stream.read_exact(vec));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::InvalidData);
  assert_eq!(vec.as_ptr(), head);
  assert!(vec.is_empty());

  let mut src = AtSrc::new(b"abcdef", 6);
  src.no_set_len = true;
  let buf = Vec::with_capacity(6);
  let head = buf.as_ptr();
  let (res, buf) = block_on(src.read_exact_at(buf, 0));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::InvalidData);
  assert_eq!(buf.as_ptr(), head);
  assert!(buf.is_empty());
}

#[test]
fn read_exact_first_call_skips_slice() {
  let src = b"single shot payload";

  // One call fills the whole capacity, so the loop never builds a `Slice`.
  let mut stream = FragSrc::new(src, src.len());
  let (res, vec) = block_on(stream.read_exact(Vec::with_capacity(src.len())));
  res.unwrap();
  assert_eq!(&vec[..], src);
  assert_eq!(stream.type_li.as_slice(), &[src.len()]);

  // A partial first call falls back to the view loop for the rest.
  let mut stream = FragSrc::new(src, 3);
  let (res, vec) = block_on(stream.read_exact(Vec::with_capacity(src.len())));
  res.unwrap();
  assert_eq!(&vec[..], src);
  assert_eq!(stream.type_li[0], src.len());
  assert!(stream.type_li[1..].iter().all(|&cap| cap < src.len()));

  // An `Interrupted` first call continues through the view loop as well. The
  // retry view restarts at position zero, so it offers the full span again;
  // only the peeled first call is asserted here.
  let mut stream = FragSrc::new(src, src.len());
  stream.interrupt_left = 1;
  let (res, vec) = block_on(stream.read_exact(Vec::with_capacity(src.len())));
  res.unwrap();
  assert_eq!(&vec[..], src);
  assert_eq!(stream.type_li[0], src.len());
}

#[test]
fn write_all_first_call_skips_slice() {
  // The sink accepts everything at once, so the buffer is never wrapped.
  let mut sink = FragSink::new(usize::MAX);
  let (res, buf) = block_on(sink.write_all(b"single shot".to_vec()));
  res.unwrap();
  assert_eq!(sink.out.as_slice(), b"single shot");
  assert_eq!(&buf[..], b"single shot");
  assert_eq!(sink.type_li.as_slice(), &[11]);

  // A partial first write continues through the view loop.
  let mut sink = FragSink::new(3);
  let (res, _buf) = block_on(sink.write_all(b"fragmented".to_vec()));
  res.unwrap();
  assert_eq!(sink.out.as_slice(), b"fragmented");
  assert_eq!(sink.type_li[0], 10);
  assert!(sink.type_li[1..].iter().all(|&len| len < 10));

  // An `Interrupted` first write retries through the view loop. The retry view
  // restarts at position zero, so it offers the full span again.
  let mut sink = FragSink::new(usize::MAX);
  sink.interrupt_left = 1;
  let (res, _buf) = block_on(sink.write_all(b"retry".to_vec()));
  res.unwrap();
  assert_eq!(sink.out.as_slice(), b"retry");
  assert_eq!(sink.type_li[0], 5);
}

#[test]
fn read_exact_at_advances_off() {
  let data = b"0123456789";
  let mut src = AtSrc::new(data, 3);
  src.interrupt_gap = 2;
  let buf = Vec::with_capacity(data.len());
  let (res, buf) = block_on(src.read_exact_at(buf, 0));
  res.unwrap();
  assert_eq!(&buf[..], data);
  assert_eq!(off_progress(&src.off_li.borrow()), vec![0, 3, 6, 9]);

  let src = AtSrc::new(data, 4);
  let buf = Vec::with_capacity(5);
  let (res, buf) = block_on(src.read_exact_at(buf, 5));
  res.unwrap();
  assert_eq!(&buf[..], &data[5..]);
  assert_eq!(off_progress(&src.off_li.borrow()), vec![5, 9]);
}

#[test]
fn write_all_zero_and_error_keep_buf() {
  let mut sink = FragSink::new(3);
  sink.interrupt_gap = 4;
  let data = b"hello".to_vec();
  let head = data.as_ptr();
  let (res, buf) = block_on(sink.write_all(data));
  res.unwrap();
  assert_eq!(sink.out.as_slice(), b"hello");
  assert_eq!(buf.as_ptr(), head);
  assert_eq!(&buf[..], b"hello");

  let mut sink = FragSink::new(2);
  sink.zero_left = 1;
  let data = b"hello".to_vec();
  let head = data.as_ptr();
  let (res, buf) = block_on(sink.write_all(data));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::Other);
  assert_eq!(buf.as_ptr(), head);
  assert_eq!(&buf[..], b"hello");

  let mut sink = FragSink::new(2);
  sink.fail_at = Some(2);
  let data = b"hello".to_vec();
  let head = data.as_ptr();
  let (res, buf) = block_on(sink.write_all(data));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::BrokenPipe);
  assert_eq!(buf.as_ptr(), head);
  assert_eq!(&buf[..], b"hello");
}

#[test]
fn write_all_at_advances_off() {
  let sink = AtSink::new(2);
  let data = b"hello".to_vec();
  let (res, buf) = block_on(sink.write_all_at(data, 100));
  res.unwrap();
  assert_eq!(&buf[..], b"hello");
  let off_li: Vec<u64> = sink.at_li.borrow().iter().map(|(off, _)| *off).collect();
  assert_eq!(off_li, vec![100, 102, 104]);
  let out: Vec<u8> = sink
    .at_li
    .borrow()
    .iter()
    .flat_map(|(_, data)| data.clone())
    .collect();
  assert_eq!(out.as_slice(), b"hello");

  let sink = AtSink::new(2);
  sink.zero_left.set(1);
  let data = b"hello".to_vec();
  let head = data.as_ptr();
  let (res, buf) = block_on(sink.write_all_at(data, 0));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::Other);
  assert_eq!(buf.as_ptr(), head);
  assert_eq!(&buf[..], b"hello");

  let mut sink = AtSink::new(2);
  sink.fail_at = Some(2);
  let data = b"hello".to_vec();
  let (res, buf) = block_on(sink.write_all_at(data, 0));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::BrokenPipe);
  assert_eq!(&buf[..], b"hello");
}

#[test]
fn write_vec_all_across_pair_array_and_fallback() {
  let mut sink = FragSink::new(3);
  sink.interrupt_gap = 2;
  let pair = IoPair(b"hello".to_vec(), b"world".to_vec());
  let (res, cnt, pair) = block_on(sink.write_vec_all(pair));
  res.unwrap();
  assert_eq!(cnt, 10);
  assert_eq!(sink.out.as_slice(), b"helloworld");
  let (first, second) = pair.into_inner();
  assert_eq!(first.as_slice(), b"hello");
  assert_eq!(second.as_slice(), b"world");

  let mut sink = FragSink::new(2);
  let arr = [
    b"ab".to_vec(),
    b"cde".to_vec(),
    b"f".to_vec(),
    b"ghij".to_vec(),
  ];
  let (res, cnt, arr) = block_on(sink.write_vec_all(arr));
  res.unwrap();
  assert_eq!(cnt, 10);
  assert_eq!(sink.out.as_slice(), b"abcdefghij");
  assert_eq!(arr[0].as_slice(), b"ab");
  assert_eq!(arr[1].as_slice(), b"cde");
  assert_eq!(arr[2].as_slice(), b"f");
  assert_eq!(arr[3].as_slice(), b"ghij");

  // The vector is larger than the four-entry driver table, so the adapter takes
  // its temporary-table fallback and still crosses every entry boundary.
  let mut sink = FragSink::new(2);
  let arr: [Vec<u8>; 12] = from_fn(|idx| vec![b'a' + idx as u8; 3]);
  let (res, cnt, arr) = block_on(sink.write_vec_all(arr));
  res.unwrap();
  assert_eq!(cnt, 36);
  assert_eq!(sink.out.len(), 36);
  let expect: Vec<u8> = (0..12u8).flat_map(|idx| [b'a' + idx; 3]).collect();
  assert_eq!(sink.out, expect);
  assert_eq!(arr[11].as_slice(), b"lll");
}

#[test]
fn write_vec_all_zero_and_error_keep_vec() {
  let mut sink = FragSink::new(2);
  sink.zero_left = 1;
  let pair = IoPair(b"ab".to_vec(), b"cd".to_vec());
  let (res, cnt, pair) = block_on(sink.write_vec_all(pair));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::Other);
  assert_eq!(cnt, 0);
  assert_eq!(pair.0.as_slice(), b"ab");
  assert_eq!(pair.1.as_slice(), b"cd");

  let mut sink = FragSink::new(2);
  sink.fail_at = Some(3);
  let arr = [
    b"ab".to_vec(),
    b"cde".to_vec(),
    b"fg".to_vec(),
    b"hij".to_vec(),
  ];
  let (res, cnt, arr) = block_on(sink.write_vec_all(arr));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::BrokenPipe);
  // Two calls of two bytes reached the sink before the injected failure.
  assert_eq!(cnt, 4);
  assert_eq!(arr[0].as_slice(), b"ab");
  assert_eq!(arr[1].as_slice(), b"cde");
  assert_eq!(arr[2].as_slice(), b"fg");
  assert_eq!(arr[3].as_slice(), b"hij");
}

#[test]
fn write_vec_all_counts_the_bytes_accepted_before_a_failure() {
  let mut sink = FragSink::new(3);
  sink.fail_at = Some(3);
  sink.fail_kind = ErrorKind::WouldBlock;
  let pair = IoPair(b"abc".to_vec(), b"def".to_vec());
  let (res, cnt, pair) = block_on(sink.write_vec_all(pair));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::WouldBlock);
  // The first entry left for the sink before the second call was refused, so a
  // caller that replays the vector knows the front is already on the wire.
  assert_eq!(cnt, 3);
  assert_eq!(sink.out.as_slice(), b"abc");
  assert_eq!(pair.0.as_slice(), b"abc");
  assert_eq!(pair.1.as_slice(), b"def");
}

#[test]
fn write_vec_all_retries_an_initial_interrupt_directly() {
  let mut sink = FragSink::new(4);
  sink.interrupt_left = 2;
  let pair = IoPair(b"hello".to_vec(), b"world".to_vec());
  let (res, cnt, pair) = block_on(sink.write_vec_all(pair));
  res.unwrap();
  assert_eq!(cnt, 10);
  assert_eq!(sink.out.as_slice(), b"helloworld");
  assert_eq!(pair.0.as_slice(), b"hello");
  assert_eq!(pair.1.as_slice(), b"world");
}

#[test]
fn write_vec_all_single_call_accepts_the_whole_vector() {
  let mut sink = FragSink::new(usize::MAX);
  let arr = [b"ab".to_vec(), b"cd".to_vec(), b"ef".to_vec()];
  let (res, cnt, arr) = block_on(sink.write_vec_all(arr));
  res.unwrap();
  assert_eq!(cnt, 6);
  assert_eq!(sink.out.as_slice(), b"abcdef");
  assert_eq!(sink.call_cnt, 1, "the whole vector goes out in one call");
  assert_eq!(arr[2].as_slice(), b"ef");
}

#[test]
fn write_all_retries_an_initial_interrupt_on_the_whole_buffer() {
  let mut sink = FragSink::new(3);
  sink.interrupt_left = 1;
  let (res, buf) = block_on(sink.write_all(b"abcdef".to_vec()));
  res.unwrap();
  assert_eq!(sink.out.as_slice(), b"abcdef");
  assert_eq!(buf.as_slice(), b"abcdef");
}

mod copy;

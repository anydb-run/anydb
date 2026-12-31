use super::*;

#[test]
fn off_overflow_keeps_buf() {
  let sink = AtSink::new(2);
  let data = b"hello".to_vec();
  let head = data.as_ptr();
  let (res, buf) = block_on(sink.write_all_at(data, u64::MAX - 2));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::InvalidInput);
  assert_eq!(buf.as_ptr(), head);
  assert_eq!(&buf[..], b"hello");

  let src = AtSrc::new(b"0123456789", 2);
  let buf = Vec::with_capacity(10);
  let head = buf.as_ptr();
  let (res, buf) = block_on(src.read_exact_at(buf, u64::MAX - 2));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::InvalidInput);
  assert_eq!(buf.as_ptr(), head);
  assert_eq!(buf.capacity(), 10);
}

#[test]
fn copy_managed_fragmented_to_eof() {
  let data = payload(1000);
  let mut src = WinSrc::new(&data, 7);
  let mut sink = FragSink::new(5);
  let total = block_on(copy_managed(&mut src, &mut sink)).unwrap();
  assert_eq!(total, 1000);
  assert_eq!(sink.out, data);

  let mut src = WinSrc::new(b"", 7);
  let mut sink = FragSink::new(5);
  let total = block_on(copy_managed(&mut src, &mut sink)).unwrap();
  assert_eq!(total, 0);
  assert!(sink.out.is_empty());

  let data = payload(600);
  let mut src = WinSrc::new(&data, 100);
  src.fail_at = Some(500);
  let mut sink = FragSink::new(64);
  let err = block_on(copy_managed(&mut src, &mut sink)).unwrap_err();
  assert_eq!(err.kind(), ErrorKind::ConnectionReset);
  assert_eq!(sink.out, data[..500]);
}

#[test]
fn copy_managed_big_window() {
  let data = payload(100_000);
  let mut src = WinSrc::new(&data, 100_000);
  let mut sink = FragSink::new(9000);
  let total = block_on(copy_managed(&mut src, &mut sink)).unwrap();
  assert_eq!(total, 100_000);
  assert_eq!(sink.out, data);
}

#[test]
fn copy_managed_pooled_grows_and_ends() {
  let data = payload(70_000);
  let mut src = WinSrc::new(&data, 100);
  src.big_frag = 70_000;
  src.small_cnt = 1;
  let mut sink = FragSink::new(4096);
  let pool = BufPool::new();
  let total = block_on(copy_managed_pooled(&mut src, &mut sink, &pool)).unwrap();
  assert_eq!(total, 70_000);
  assert_eq!(sink.out, data);
  for class in [
    SizeClass::K1,
    SizeClass::K2,
    SizeClass::K4,
    SizeClass::K16,
    SizeClass::K64,
  ] {
    assert_eq!(pool.live_block_cnt(class), 0);
  }
}

#[test]
fn copy_managed_pooled_error_returns_block() {
  let data = payload(10_000);
  let mut src = WinSrc::new(&data, 4096);
  let mut sink = FragSink::new(1024);
  sink.fail_at = Some(2048);
  let pool = BufPool::new();
  let err = block_on(copy_managed_pooled(&mut src, &mut sink, &pool)).unwrap_err();
  assert_eq!(err.kind(), ErrorKind::BrokenPipe);
  for class in [
    SizeClass::K1,
    SizeClass::K2,
    SizeClass::K4,
    SizeClass::K16,
    SizeClass::K64,
  ] {
    assert_eq!(pool.live_block_cnt(class), 0);
  }
}

/// Sink that rejects vectored writes with `Unsupported` and falls back to `write`.
struct UnsupportedVecSink {
  inner: FragSink,
}

impl AsyncWriteRent for UnsupportedVecSink {
  async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    self.inner.write(buf).await
  }

  async fn flush(&mut self) -> IoResult<()> {
    self.inner.flush().await
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    self.inner.shutdown().await
  }
}

impl AsyncWriteRentVec for UnsupportedVecSink {
  async fn write_vec<B: IoVecBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    (Err(IoError::new(ErrorKind::Unsupported)), buf)
  }
}

#[test]
fn write_pair_all_handles_vectored_and_unsupported_sinks() {
  let mut sink = FragSink::new(5);
  let first = b"hello ".to_vec();
  let second = b"world!".to_vec();
  let (res, first, second) = block_on(sink.write_pair_all(first, second));
  res.unwrap();
  assert_eq!(sink.out, b"hello world!");
  assert_eq!(first, b"hello ");
  assert_eq!(second, b"world!");

  let mut fallback = UnsupportedVecSink {
    inner: FragSink::new(3),
  };
  let (res, first, second) = block_on(fallback.write_pair_all(first, second));
  res.unwrap();
  assert_eq!(fallback.inner.out, b"hello world!");
  assert_eq!(first, b"hello ");
  assert_eq!(second, b"world!");

  // Sequential fallback stops if writing `first` fails and leaves both buffers intact.
  let mut fail_first = UnsupportedVecSink {
    inner: FragSink::new(3),
  };
  fail_first.inner.fail_at = Some(2);
  let (res, first, second) = block_on(fail_first.write_pair_all(first, second));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::BrokenPipe);
  assert_eq!(first, b"hello ");
  assert_eq!(second, b"world!");
  assert_eq!(fail_first.inner.out, b"hel");

  // Partial vectored acceptance followed by `Unsupported` must not replay from start.
  struct PartialUnsupportedSink(FragSink);
  impl AsyncWriteRent for PartialUnsupportedSink {
    async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
      self.0.write(buf).await
    }
    async fn flush(&mut self) -> IoResult<()> {
      self.0.flush().await
    }
    async fn shutdown(&mut self) -> IoResult<()> {
      self.0.shutdown().await
    }
  }
  impl AsyncWriteRentVec for PartialUnsupportedSink {
    async fn write_vec<B: IoVecBuf>(&mut self, buf: B) -> BufResult<usize, B> {
      if self.0.out.is_empty() {
        self.0.write_vec(buf).await
      } else {
        (Err(IoError::new(ErrorKind::Unsupported)), buf)
      }
    }
  }
  let mut partial = PartialUnsupportedSink(FragSink::new(4));
  let (res, first, second) = block_on(partial.write_pair_all(first, second));
  assert_eq!(res.unwrap_err().kind(), ErrorKind::Unsupported);
  assert_eq!(partial.0.out, b"hell");
  assert_eq!(first, b"hello ");
  assert_eq!(second, b"world!");
}

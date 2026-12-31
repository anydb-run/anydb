use super::*;

#[test]
fn fallback_moves_only_the_requested_range() {
  let (driver, _wake) = new_wide_pipe_driver();
  let path = Path::new("/w/partial.bin");
  let body: Vec<u8> = (0..200 * 1024)
    .map(|idx| (idx as u8).wrapping_mul(3))
    .collect();
  block_on_mock(&driver, write_file(&driver, path, &body)).expect("seed the file");
  let file =
    block_on_mock(&driver, File::open(Rc::clone(&driver), path)).expect("open for reading");
  let (sender, receiver) = driver.tcp_pair().expect("create the loopback pair");
  let mut sink = SockWrite {
    driver: &driver,
    sock: sender,
  };
  let pool = BufPool::new();

  // A length that is neither aligned to a pool class nor to a sector.
  let send_len = 100_000u64;
  let sent = block_on_mock(
    &driver,
    send_file_fallback::<MockDriver, _, _>(&file, &mut sink, 0, send_len, &pool),
  )
  .expect("copy the requested range");
  assert_eq!(sent, send_len);

  let mut got = Vec::with_capacity(send_len as usize);
  while got.len() < send_len as usize {
    let (res, buf) = block_on_mock(&driver, driver.tcp_recv(&receiver, vec![0u8; 32 * 1024]));
    let cnt = res.expect("receive the copied bytes");
    assert!(cnt > 0, "the copied stream ended early");
    got.extend_from_slice(&buf[..cnt]);
  }
  assert_eq!(
    got.len(),
    send_len as usize,
    "no byte past the range may arrive"
  );
  assert_eq!(got.as_slice(), &body[..send_len as usize]);
  // The socket carries nothing past the requested range: a driver fills the whole
  // block it is handed, so an untrimmed read would have queued the remainder.
  {
    let mut fut = pin!(driver.tcp_recv(&receiver, vec![0u8; 64]));
    assert!(
      poll_once(fut.as_mut()).is_pending(),
      "bytes past the requested range reached the socket"
    );
  }
  block_on_mock(&driver, file.close()).expect("close the file");
}

#[test]
fn send_file_moves_the_requested_range() {
  let (driver, _wake) = new_driver();
  let path = Path::new("/w/sent.bin");
  let body: Vec<u8> = (0..4096).map(|idx| (idx as u8).wrapping_mul(5)).collect();
  block_on_mock(&driver, write_file(&driver, path, &body)).expect("seed the file");
  let file =
    block_on_mock(&driver, File::open(Rc::clone(&driver), path)).expect("open for reading");
  let (sender, receiver) = driver.tcp_pair().expect("create the loopback pair");
  let sock = SockBridge {
    driver: Rc::clone(&driver),
    sock: sender,
  };

  let sent = block_on_mock(
    &driver,
    send_file::<MockDriver, _, _>(&file, &sock, 100, 512),
  )
  .expect("send the requested range");
  assert_eq!(sent, 512);
  let (res, buf) = block_on_mock(&driver, driver.tcp_recv(&receiver, vec![0u8; 512]));
  let cnt = res.expect("receive the range");
  assert_eq!(&buf[..cnt], &body[100..612]);

  // A range that starts past the end moves nothing.
  let (tail_sender, _tail_receiver) = driver.tcp_pair().expect("create a second loopback pair");
  let tail = SockBridge {
    driver: Rc::clone(&driver),
    sock: tail_sender,
  };
  let sent = block_on_mock(
    &driver,
    send_file::<MockDriver, _, _>(&file, &tail, 8192, 16),
  )
  .expect("transfer past the end");
  assert_eq!(sent, 0, "a range past the end moves nothing");
  block_on_mock(&driver, file.close()).expect("close the file");
}

#[test]
fn send_file_handles_the_range_boundary() {
  let (driver, _wake) = new_driver();
  let path = Path::new("/w/bound.bin");
  block_on_mock(&driver, write_file(&driver, path, b"body")).expect("seed the file");
  let file = block_on_mock(&driver, File::open(Rc::clone(&driver), path)).expect("open the file");
  let (sender, _receiver) = driver.tcp_pair().expect("create the loopback pair");
  let sock = SockBridge {
    driver: Rc::clone(&driver),
    sock: sender,
  };

  let err = block_on_mock(
    &driver,
    send_file::<MockDriver, _, _>(&file, &sock, u64::MAX, 2),
  )
  .expect_err("the range end overflows u64");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let sent = block_on_mock(&driver, send_file::<MockDriver, _, _>(&file, &sock, 3, 0))
    .expect("an empty range moves nothing");
  assert_eq!(sent, 0);
  block_on_mock(&driver, file.close()).expect("close the file");
}

#[test]
fn fallback_handles_the_range_boundary() {
  let (driver, _wake) = new_driver();
  let path = Path::new("/w/fallback_bound.bin");
  block_on_mock(&driver, write_file(&driver, path, b"body")).expect("seed the file");
  let file = block_on_mock(&driver, File::open(Rc::clone(&driver), path)).expect("open the file");
  let (sender, _receiver) = driver.tcp_pair().expect("create the loopback pair");
  let mut sink = SockWrite {
    driver: &driver,
    sock: sender,
  };
  let pool = BufPool::new();

  let err = block_on_mock(
    &driver,
    send_file_fallback::<MockDriver, _, _>(&file, &mut sink, u64::MAX, 2, &pool),
  )
  .expect_err("the range end overflows u64");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let sent = block_on_mock(
    &driver,
    send_file_fallback::<MockDriver, _, _>(&file, &mut sink, 3, 0, &pool),
  )
  .expect("an empty range moves nothing");
  assert_eq!(sent, 0);
  block_on_mock(&driver, file.close()).expect("close the file");
}

#[test]
fn send_file_rejects_a_driver_mismatch() {
  let (driver, _wake) = new_driver();
  let path = Path::new("/w/mismatch.bin");
  block_on_mock(&driver, write_file(&driver, path, b"body")).expect("seed the file");
  let file =
    block_on_mock(&driver, File::open(Rc::clone(&driver), path)).expect("open for reading");

  let (other, _other_wake) = MockDriver::new(&DriverCfg::new()).expect("create a second driver");
  let (sender, _receiver) = other.tcp_pair().expect("create the foreign pair");
  let sock = SockBridge {
    driver: Rc::clone(&other),
    sock: sender,
  };
  let err = block_on_mock(&driver, send_file::<MockDriver, _, _>(&file, &sock, 0, 4))
    .expect_err("the halves belong to different drivers");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  block_on_mock(&driver, file.close()).expect("close the file");
}

#[test]
fn fallback_copies_through_the_pool() {
  let (driver, _wake) = new_wide_pipe_driver();
  let path = Path::new("/w/fallback.bin");
  let body: Vec<u8> = (0..STREAM_LEN)
    .map(|idx| (idx as u8).wrapping_mul(7))
    .collect();
  block_on_mock(&driver, write_file(&driver, path, &body)).expect("seed the file");
  let file =
    block_on_mock(&driver, File::open(Rc::clone(&driver), path)).expect("open for reading");
  let (sender, receiver) = driver.tcp_pair().expect("create the loopback pair");
  let mut sink = SockWrite {
    driver: &driver,
    sock: sender,
  };
  let pool = BufPool::new();

  let sent = block_on_mock(
    &driver,
    send_file_fallback::<MockDriver, _, _>(&file, &mut sink, 0, STREAM_LEN as u64, &pool),
  )
  .expect("copy the whole file");
  assert_eq!(sent, STREAM_LEN as u64);
  assert_eq!(
    pool.live_block_cnt(SizeClass::K64),
    0,
    "every block returned"
  );

  let mut got = Vec::with_capacity(STREAM_LEN);
  while got.len() < STREAM_LEN {
    let (res, buf) = block_on_mock(&driver, driver.tcp_recv(&receiver, vec![0u8; 32 * 1024]));
    let cnt = res.expect("receive the copied bytes");
    assert!(cnt > 0, "the copied stream ended early");
    got.extend_from_slice(&buf[..cnt]);
  }
  assert_eq!(got, body, "the copied stream must match the file");
  block_on_mock(&driver, file.close()).expect("close the file");
}

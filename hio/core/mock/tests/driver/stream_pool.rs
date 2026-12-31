//! Stream transfer, managed buffer pool and completion order coverage of the
//! mock backend.

use std::{io::ErrorKind, path::Path, pin::pin, task::Poll};

use hio_mock::{ChaosCfg, MockDriver, is_enobufs};
use hio_trait::{
  DriverCfg, FsDriver, IntoPathView, NetDriver, OpenOpt, SendFileDriver, Shutdown, TcpDriver,
};

use super::{block_on, poll_once};

/// A stream write longer than the pipe takes what fits and reports the short
/// count, like a real socket, instead of parking for room that never appears.
#[test]
fn stream_write_over_pipe_cap_returns_short_counts() {
  const CAP: usize = 1024;
  let (driver, _wake) =
    MockDriver::with_chaos(&DriverCfg::new(), ChaosCfg::new(1).with_pipe_cap(CAP))
      .expect("new driver");
  let (tx, rx) = driver.tcp_pair().expect("tcp pair");
  let payload: Vec<u8> = (0..4 * CAP).map(|idx| idx as u8).collect();

  let (res, _buf) = block_on(&driver, driver.tcp_send(&tx, payload.clone()));
  assert_eq!(res.expect("short send"), CAP);
  let (res, got) = block_on(&driver, driver.tcp_recv(&rx, vec![0u8; CAP]));
  assert_eq!(res.expect("drain"), CAP);
  assert_eq!(&got[..CAP], &payload[..CAP]);

  // The scatter/gather path stops at the same high-water mark.
  let (res, _buf) = block_on(
    &driver,
    driver.tcp_send_vec(
      &tx,
      [payload[..CAP].to_vec(), payload[CAP..2 * CAP].to_vec()],
    ),
  );
  assert_eq!(res.expect("short vector send"), CAP);
  let (res, _buf) = block_on(&driver, driver.tcp_recv(&rx, vec![0u8; CAP]));
  assert_eq!(res.expect("drain vector send"), CAP);

  let mut sent = 2 * CAP;
  while sent < payload.len() {
    let (res, _buf) = block_on(&driver, driver.tcp_send(&tx, payload[sent..].to_vec()));
    let n = res.expect("short send");
    assert!(n > 0 && n <= CAP, "short send returned {n}");
    let (res, _buf) = block_on(&driver, driver.tcp_recv(&rx, vec![0u8; n]));
    assert_eq!(res.expect("drain"), n);
    sent += n;
  }
}

/// Send-file shares the short-write contract: it reports the bytes queued and
/// parks on the retry tick only while the pipe has no room at all.
#[test]
fn send_file_over_pipe_cap_returns_short_counts() {
  const CAP: usize = 1024;
  let (driver, _wake) =
    MockDriver::with_chaos(&DriverCfg::new(), ChaosCfg::new(2).with_pipe_cap(CAP))
      .expect("new driver");
  let (tx, rx) = driver.tcp_pair().expect("tcp pair");
  let payload: Vec<u8> = (0..4 * CAP).map(|idx| idx as u8).collect();

  let path = Path::new("/pipe-cap.bin");
  let file = block_on(
    &driver,
    driver.file_open(
      path.into_path_view(),
      OpenOpt::new()
        .with_read(true)
        .with_write(true)
        .with_create(true),
    ),
  )
  .expect("open");
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, payload.clone(), 0));
  assert_eq!(res.expect("write"), payload.len());
  block_on(&driver, driver.file_close(file)).expect("close");
  let file = block_on(
    &driver,
    driver.file_open(path.into_path_view(), OpenOpt::new().with_read(true)),
  )
  .expect("reopen");

  // Fill the pipe first, so the first send-file has no room and must wait for
  // the retry tick instead of surfacing `WouldBlock`.
  let (res, _buf) = block_on(&driver, driver.tcp_send(&tx, vec![0u8; CAP]));
  assert_eq!(res.expect("fill"), CAP);
  let first = {
    let mut fut = pin!(driver.send_file_raw(&file, &tx, 0, payload.len() as u64));
    assert!(poll_once(fut.as_mut()).is_pending());
    let _ = driver.tick();
    assert!(poll_once(fut.as_mut()).is_pending());
    let (res, _buf) = block_on(&driver, driver.tcp_recv(&rx, vec![0u8; CAP]));
    assert_eq!(res.expect("drain fill"), CAP);
    loop {
      match poll_once(fut.as_mut()) {
        Poll::Ready(res) => break res.expect("send file after drain"),
        Poll::Pending => {
          let _ = driver.tick();
        }
      }
    }
  };
  assert!(first > 0 && first <= CAP as u64);
  let (res, _buf) = block_on(&driver, driver.tcp_recv(&rx, vec![0u8; first as usize]));
  assert_eq!(res.expect("drain send file"), first as usize);

  let mut off = first;
  while off < payload.len() as u64 {
    let n = block_on(
      &driver,
      driver.send_file_raw(&file, &tx, off, payload.len() as u64 - off),
    )
    .expect("short send file");
    assert!(n > 0 && n <= CAP as u64, "short send file returned {n}");
    let (res, _buf) = block_on(&driver, driver.tcp_recv(&rx, vec![0u8; n as usize]));
    assert_eq!(res.expect("drain"), n as usize);
    off += n;
  }
}

#[test]
fn tcp_pair_transfer() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (first, second) = driver.tcp_pair().expect("tcp pair");
  assert_eq!(
    driver.tcp_peer_addr(&first).expect("first peer"),
    driver.tcp_local_addr(&second).expect("second local")
  );

  let (res, buf) = block_on(&driver, driver.tcp_send(&first, b"hello".to_vec()));
  assert_eq!(res.expect("send"), 5);
  assert_eq!(buf.as_slice(), b"hello");

  let (res, buf) = block_on(&driver, driver.tcp_recv(&second, vec![0u8; 8]));
  assert_eq!(res.expect("recv"), 5);
  assert_eq!(&buf[..5], b"hello");
}

#[test]
fn tcp_vec_and_zc_transfer() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (first, second) = driver.tcp_pair().expect("tcp pair");

  // A leading empty element exercises the `IoSliceRaw::EMPTY` slice guard.
  let src_li: [&[u8]; 3] = [&b""[..], &b"ab"[..], &b"cd"[..]];
  let (res, buf) = block_on(&driver, driver.tcp_send_vec(&first, src_li));
  assert_eq!(res.expect("send vec"), 4);
  assert_eq!(buf[0], b"");
  assert_eq!(buf[1], b"ab");
  assert_eq!(buf[2], b"cd");

  let (res, buf) = block_on(
    &driver,
    driver.tcp_recv_vec(&second, [vec![], vec![0u8; 2], vec![0u8; 2]]),
  );
  assert_eq!(res.expect("recv vec"), 4);
  assert_eq!(buf[0].as_slice(), b"");
  assert_eq!(buf[1].as_slice(), b"ab");
  assert_eq!(buf[2].as_slice(), b"cd");

  let (res, buf) = block_on(&driver, driver.tcp_send_zc(&first, b"zero".to_vec()));
  assert_eq!(res.expect("send zc"), 4);
  assert_eq!(buf.as_slice(), b"zero");
  let (res, buf) = block_on(&driver, driver.tcp_recv(&second, vec![0u8; 8]));
  assert_eq!(res.expect("recv zc"), 4);
  assert_eq!(&buf[..4], b"zero");
}

#[test]
fn buf_pool_rejects_zero_geometry() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let err = driver
    .buf_pool_new(0, 32)
    .err()
    .expect("zero capacity must fail");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let err = driver
    .buf_pool_new(1, 0)
    .err()
    .expect("zero length must fail");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  let pool = driver.buf_pool_new(1, 32).expect("valid geometry");
  assert_eq!(pool.total_cap(), 1);
  assert_eq!(pool.buf_len(), 32);
}

#[test]
fn tcp_managed_pool_exhaustion() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (first, second) = driver.tcp_pair().expect("tcp pair");
  let pool = driver.buf_pool_new(1, 32).expect("buffer pool");

  let (res, _buf) = block_on(&driver, driver.tcp_send(&first, b"abc".to_vec()));
  res.expect("send");
  let buf = block_on(&driver, driver.tcp_recv_managed(&second, &pool)).expect("managed recv");
  assert_eq!(buf.as_slice(), b"abc");
  assert_eq!(buf.cap(), 32);
  drop(buf);
  assert_eq!(pool.free_cnt(), 1);

  let (res, _buf) = block_on(&driver, driver.tcp_send(&first, b"xyz".to_vec()));
  res.expect("send");
  let first_fut = driver.tcp_recv_managed(&second, &pool);
  let mut first_fut = Box::pin(first_fut);
  assert!(poll_once(first_fut.as_mut()).is_pending());
  assert_eq!(pool.free_cnt(), 0);

  let err =
    block_on(&driver, driver.tcp_recv_managed(&second, &pool)).expect_err("pool must be empty");
  assert!(is_enobufs(&err));
  assert!(driver.chaos_stat().enobufs_cnt > 0);

  drop(first_fut);
  let _ = driver.tick();
  let _ = driver.tick();
  assert_eq!(pool.free_cnt(), 1);
}

#[test]
fn tcp_vector_short_io_leaves_the_remainder() {
  let (driver, _wake) = MockDriver::with_chaos(
    &DriverCfg::new(),
    ChaosCfg::new(7)
      .with_short_io_pct(100)
      .with_short_max_len(3),
  )
  .expect("new driver");
  let (first, second) = driver.tcp_pair().expect("tcp pair");
  let payload = b"0123456789";

  // The fault is global, so the seed write is short as well and is retried until
  // the whole payload is queued.
  let mut sent = 0;
  while sent < payload.len() {
    let (res, _buf) = block_on(&driver, driver.tcp_send(&first, payload[sent..].to_vec()));
    sent += res.expect("seed send");
  }
  // A scatter receive is a transfer too: the short fault caps it below the
  // summed capacity and the rest stays in the stream ring.
  let (res, buf) = block_on(
    &driver,
    driver.tcp_recv_vec(&second, [vec![0u8; 4], vec![0u8; 6]]),
  );
  let n = res.expect("short recv vec");
  assert!((1..=3).contains(&n), "short vector read returned {n}");
  assert_eq!(buf[0].len() + buf[1].len(), n);
  let mut got: Vec<u8> = buf
    .iter()
    .flat_map(|part| part.as_slice())
    .copied()
    .collect();
  while got.len() < payload.len() {
    let want = payload.len() - got.len();
    let (res, rest) = block_on(&driver, driver.tcp_recv(&second, vec![0u8; want]));
    let read = res.expect("follow-up read");
    assert!((1..=3).contains(&read));
    got.extend_from_slice(&rest[..read]);
  }
  assert_eq!(got, payload);

  // A gather write accepts only a short prefix of the vector.
  let (res, buf) = block_on(
    &driver,
    driver.tcp_send_vec(&first, [&b"abcdef"[..], &b"ghij"[..]]),
  );
  let n = res.expect("short send vec");
  assert!((1..=3).contains(&n), "short vector write returned {n}");
  assert_eq!(buf[0], b"abcdef");
  assert_eq!(buf[1], b"ghij");
  let mut echoed = Vec::with_capacity(n);
  while echoed.len() < n {
    let want = n - echoed.len();
    let (res, rest) = block_on(&driver, driver.tcp_recv(&second, vec![0u8; want]));
    let read = res.expect("read back the short write");
    assert!((1..=3).contains(&read));
    echoed.extend_from_slice(&rest[..read]);
  }
  assert_eq!(echoed, &b"abcdefghij"[..n]);
  assert!(driver.chaos_stat().short_io_cnt >= 2);
}

#[test]
fn tcp_shutdown_and_close() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (first, second) = driver.tcp_pair().expect("tcp pair");
  block_on(&driver, driver.tcp_shutdown(&first, Shutdown::Write)).expect("shutdown");
  let (res, _buf) = block_on(&driver, driver.tcp_recv(&second, vec![0u8; 4]));
  assert_eq!(res.expect("recv after shutdown"), 0);

  let (first, second) = driver.tcp_pair().expect("second pair");
  block_on(&driver, driver.sock_close(first)).expect("close");
  let (res, _buf) = block_on(&driver, driver.tcp_send(&second, b"x".to_vec()));
  assert_eq!(
    res.expect_err("send to closed peer").kind(),
    ErrorKind::BrokenPipe
  );
}

#[test]
fn reorder_completes_every_ready_candidate() {
  let chaos = ChaosCfg::new(1).with_reorder_pct(100);
  let (driver, _wake) = MockDriver::with_chaos(&DriverCfg::new(), chaos).expect("new driver");
  let (first, second) = driver.tcp_pair().expect("tcp pair");
  let mut a = pin!(driver.tcp_send(&first, b"a".to_vec()));
  let mut b = pin!(driver.tcp_send(&first, b"b".to_vec()));
  assert!(matches!(poll_once(a.as_mut()), Poll::Pending));
  assert!(matches!(poll_once(b.as_mut()), Poll::Pending));

  assert_eq!(
    driver.tick(),
    2,
    "reordering must not defer a ready candidate"
  );
  assert!(matches!(poll_once(a.as_mut()), Poll::Ready((Ok(1), _))));
  assert!(matches!(poll_once(b.as_mut()), Poll::Ready((Ok(1), _))));
  assert!(driver.chaos_stat().reorder_cnt > 0);

  // Both bytes reached the peer.
  let (res, buf) = block_on(&driver, driver.tcp_recv(&second, vec![0u8; 4]));
  assert_eq!(res.expect("recv"), 2);
  let mut got = buf[..2].to_vec();
  got.sort_unstable();
  assert_eq!(got, b"ab", "completion order must not drop a payload");
}

#[test]
fn reorder_completes_dropped_inflight_future_once() {
  let chaos = ChaosCfg::new(7).with_reorder_pct(100);
  let (driver, _wake) = MockDriver::with_chaos(&DriverCfg::new(), chaos).expect("new driver");
  let (first, second) = driver.tcp_pair().expect("tcp pair");
  let mut a = pin!(driver.tcp_send(&first, b"a".to_vec()));
  {
    let mut b = pin!(driver.tcp_send(&first, b"b".to_vec()));
    assert!(matches!(poll_once(a.as_mut()), Poll::Pending));
    assert!(matches!(poll_once(b.as_mut()), Poll::Pending));
  }

  // Dropping an in-flight future must cancel exactly its own operation while
  // the reordered completion still finishes every other ready candidate once.
  assert_eq!(
    driver.tick(),
    2,
    "live and cancelled ops each complete once"
  );
  assert_eq!(driver.chaos_stat().complete_cnt, 2);
  assert!(matches!(poll_once(a.as_mut()), Poll::Ready((Ok(1), _))));
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "every slot was released exactly once"
  );

  // The cancelled send never wrote its byte.
  let (res, buf) = block_on(&driver, driver.tcp_recv(&second, vec![0u8; 4]));
  assert_eq!(res.expect("recv"), 1);
  assert_eq!(&buf[..1], b"a");
}

/// A full pipe defers every stream write to a later retry tick. Reporting no
/// completion for those retries keeps the step's completion count honest, even
/// when reordering re-pops the deferred candidate in the same pass.
#[test]
fn wouldblock_retry_does_not_count_as_completion() {
  const CAP: usize = 4;
  let chaos = ChaosCfg::new(3).with_pipe_cap(CAP).with_reorder_pct(100);
  let (driver, _wake) = MockDriver::with_chaos(&DriverCfg::new(), chaos).expect("new driver");
  let (tx, rx) = driver.tcp_pair().expect("tcp pair");

  // Fill the pipe, so every later write parks on its retry tick.
  let (res, _buf) = block_on(&driver, driver.tcp_send(&tx, vec![0u8; CAP]));
  assert_eq!(res.expect("fill"), CAP);
  let before = driver.chaos_stat().complete_cnt;

  let mut first = pin!(driver.tcp_send(&tx, vec![1u8; 2 * CAP]));
  let mut second = pin!(driver.tcp_send(&tx, vec![2u8; 2 * CAP]));
  let mut blocked = pin!(driver.tcp_recv(&tx, vec![0u8; CAP]));
  assert!(poll_once(first.as_mut()).is_pending());
  assert!(poll_once(second.as_mut()).is_pending());
  assert!(poll_once(blocked.as_mut()).is_pending());

  // Full-pipe retries must not report a completion nor inflate the counter.
  assert_eq!(driver.tick(), 0, "a WouldBlock retry is not a completion");
  assert_eq!(driver.tick(), 0, "the retry backoff must survive reorder");
  assert_eq!(driver.chaos_stat().complete_cnt, before);

  // Draining the pipe lets both writes finish on their next retry tick.
  let (res, _buf) = block_on(&driver, driver.tcp_recv(&rx, vec![0u8; CAP]));
  assert_eq!(res.expect("drain"), CAP);
  let mut drain_cnt = 1;
  let mut first_done = false;
  let mut second_done = false;
  for _ in 0..4 {
    let _ = driver.tick();
    if !first_done && let Poll::Ready((res, _)) = poll_once(first.as_mut()) {
      assert_eq!(res.expect("first send"), CAP);
      first_done = true;
    }
    if !second_done && let Poll::Ready((res, _)) = poll_once(second.as_mut()) {
      assert_eq!(res.expect("second send"), CAP);
      second_done = true;
    }
    if first_done && second_done {
      break;
    }
    // Free the room the first retry used so the other one can progress too.
    let (res, _buf) = block_on(&driver, driver.tcp_recv(&rx, vec![0u8; CAP]));
    assert_eq!(res.expect("drain retry"), CAP);
    drain_cnt += 1;
  }
  assert!(
    first_done && second_done,
    "drained pipe must complete both writes"
  );
  // Only the two writes joined the drains in completing.
  assert_eq!(driver.chaos_stat().complete_cnt, before + 2 + drain_cnt);
}

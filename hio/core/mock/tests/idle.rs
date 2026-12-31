#![cfg(feature = "idle")]
//! Inline idle fast-path I/O of the mock backend.
//!
//! The parked fast path must move queued bytes and report `WouldBlock` only for
//! an empty or full pipe, matching every native backend.

use std::rc::Rc;

use hio_mock::{ChaosCfg, MockDriver};
use hio_trait::{DriverCfg, ErrorKind, IdlePoll, IdlePollDriver};

/// Builds a driver whose pipes hold at most `cap` bytes.
fn driver_with_cap(cap: usize) -> Rc<MockDriver> {
  MockDriver::with_chaos(&DriverCfg::new(), ChaosCfg::new(1).with_pipe_cap(cap))
    .expect("mock driver")
    .0
}

/// Parks `sock` on a fresh idle set and returns the set plus its key.
fn park(
  driver: &MockDriver,
  sock: hio_mock::MockSock,
) -> (
  <MockDriver as IdlePollDriver>::IdleSet<()>,
  hio_trait::IdleKey,
) {
  let mut set = driver.idle_set_new::<()>().expect("idle set");
  let key = driver
    .idle_park(&mut set, sock, ())
    .map_err(|(_, err)| err)
    .expect("park socket");
  (set, key)
}

#[test]
fn idle_try_recv_moves_queued_bytes_and_blocks_on_empty() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client, server) = driver.tcp_pair().expect("tcp pair");
  let (mut set, key) = park(&driver, server);
  let mut buf = [0u8; 8];

  // An empty ring is backpressure, never EOF.
  assert!(
    matches!(
      driver.idle_try_recv(&mut set, key, &mut buf),
      Err(err) if err.kind() == ErrorKind::WouldBlock
    ),
    "an empty pipe must report WouldBlock"
  );

  assert_eq!(driver.idle_send(&client, b"abc").expect("queue"), 3);
  assert_eq!(
    driver
      .idle_try_recv(&mut set, key, &mut buf)
      .expect("inline recv"),
    3
  );
  assert_eq!(&buf[..3], b"abc");
  assert!(
    matches!(
      driver.idle_try_recv(&mut set, key, &mut buf),
      Err(err) if err.kind() == ErrorKind::WouldBlock
    ),
    "a drained pipe must report WouldBlock again"
  );
}

#[test]
fn idle_try_recv_reports_eof_after_peer_close() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client, server) = driver.tcp_pair().expect("tcp pair");
  let (mut set, key) = park(&driver, server);

  drop(client);

  assert_eq!(
    driver
      .idle_try_recv(&mut set, key, &mut [0u8; 8])
      .expect("peer close is EOF"),
    0
  );
}

#[test]
fn idle_try_send_takes_short_writes_then_reports_would_block() {
  const CAP: usize = 8;
  let driver = driver_with_cap(CAP);
  let (client, server) = driver.tcp_pair().expect("tcp pair");
  let (mut set, key) = park(&driver, server);
  let mut buf = [0u8; CAP];

  // The pipe accepts only its remaining room and reports the short count.
  assert_eq!(
    driver
      .idle_try_send(&mut set, key, &[7u8; CAP + 3])
      .expect("short inline send"),
    CAP
  );
  assert!(
    matches!(
      driver.idle_try_send(&mut set, key, b"x"),
      Err(err) if err.kind() == ErrorKind::WouldBlock
    ),
    "a full pipe must report WouldBlock"
  );

  let mut client = client;
  assert_eq!(driver.idle_recv(&mut client, &mut buf).expect("drain"), CAP);
  assert!(buf.iter().all(|&b| b == 7));
  assert_eq!(
    driver
      .idle_try_send(&mut set, key, b"z")
      .expect("send after drain"),
    1
  );
}

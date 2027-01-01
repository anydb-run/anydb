#![cfg(all(target_os = "windows", feature = "idle"))]

//! Unit and integration tests for `WinIdleSet` rearm and batch rearm paths.

use std::{
  future::Future,
  net::{Ipv4Addr, SocketAddr, SocketAddrV4},
  rc::Rc,
  sync::Arc,
  task::{Context, Poll, Wake as TaskWake, Waker},
  time::{Duration, Instant},
};

use hio_trait::{
  Domain, DriverCfg, IdleEvent, IdleKey, IdlePollDriver, IoDriver, IoError, NetDriver, RemoteWake,
  SockCfg, SockType, TcpDriver,
};
use hio_win::{WinDriver, WinWake};

const TEST_TIMEOUT: Duration = Duration::from_secs(5);
const LOOPBACK_V4: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0));

struct LoopWake {
  wake: WinWake,
}

impl TaskWake for LoopWake {
  #[inline]
  fn wake(self: Arc<Self>) {
    self.wake.wake().expect("wake loop");
  }

  #[inline]
  fn wake_by_ref(self: &Arc<Self>) {
    self.wake.wake().expect("wake loop");
  }
}

fn block_on<F: Future>(driver: &WinDriver, wake: &WinWake, future: F) -> F::Output {
  let waker = Waker::from(Arc::new(LoopWake { wake: wake.clone() }));
  let mut cx = Context::from_waker(&waker);
  let mut pinned = Box::pin(future);
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Poll::Ready(out) = pinned.as_mut().poll(&mut cx) {
      return out;
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(!remain.is_zero(), "idle future exceeded test deadline");
    driver.submit_wait(Some(remain)).expect("drive iocp");
  }
}

fn open_pair(
  driver: &WinDriver,
  wake: &WinWake,
) -> (
  <WinDriver as NetDriver>::Sock,
  <WinDriver as NetDriver>::Sock,
) {
  let listener = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open listener"),
    )
    .expect("adopt listener");
  driver
    .tcp_bind(&listener, LOOPBACK_V4)
    .expect("bind listener");
  driver.tcp_listen(&listener, 16).expect("listen");
  let addr = driver.tcp_local_addr(&listener).expect("local addr");

  let client = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open client"),
    )
    .expect("adopt client");
  block_on(driver, wake, Box::pin(driver.tcp_connect(&client, addr))).expect("connect");
  let (unbound, _) =
    block_on(driver, wake, Box::pin(driver.tcp_accept_unbound(&listener))).expect("accept unbound");
  let server = driver.sock_adopt(unbound).expect("adopt server");
  (client, server)
}

#[test]
fn idle_rearm_and_batch_reject_stale_keys() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("win driver");
  let mut set = driver.idle_set_new::<u32>().expect("idle set");
  let stale = IdleKey::from_u64(1u64 << 32);
  let stale2 = IdleKey::from_u64((2u64 << 32) | 1);

  let err = driver
    .idle_rearm(&mut set, stale)
    .expect_err("stale key must fail rearm");
  assert_eq!(err.kind(), IoError::closed().kind());

  assert!(driver.idle_rearm_batch(&mut set, &[]).is_ok());
  let batch_err = driver
    .idle_rearm_batch(&mut set, &[stale, stale2])
    .expect_err("batch must return first closed error");
  assert_eq!(batch_err.kind(), IoError::closed().kind());
}

#[test]
fn idle_rearm_and_batch_rearm_live_parked_sockets() {
  let (driver, wake) = WinDriver::new(&DriverCfg::new()).expect("win driver");
  let (client1, server1) = open_pair(&driver, &wake);
  let (client2, server2) = open_pair(&driver, &wake);

  let mut set = driver.idle_set_new::<u32>().expect("idle set");
  let k1 = driver
    .idle_park(&mut set, server1, 1)
    .map_err(|(_, err)| err)
    .expect("park server1");
  let k2 = driver
    .idle_park(&mut set, server2, 2)
    .map_err(|(_, err)| err)
    .expect("park server2");

  // Single and batch rearm on already-armed slots are no-ops.
  driver.idle_rearm(&mut set, k1).expect("noop rearm");
  driver
    .idle_rearm_batch(&mut set, &[k1, k2])
    .expect("noop batch rearm");

  // Trigger readability on server1, consume inline, then rearm with idle_rearm.
  let (res, _) = block_on(
    &driver,
    &wake,
    Box::pin(driver.tcp_send(&client1, vec![0xAA])),
  );
  assert_eq!(res.expect("send1"), 1);

  let mut ev = [IdleEvent {
    key: IdleKey::from_u64(0),
    hup: false,
  }; 2];
  let cnt = block_on(
    &driver,
    &wake,
    Box::pin(driver.idle_wait(&mut set, &mut ev)),
  )
  .expect("wait first event");
  assert_eq!(cnt, 1);
  assert_eq!(ev[0].key, k1);
  assert!(!ev[0].hup);

  let mut buf = [0u8; 4];
  assert_eq!(
    driver.idle_try_recv(&mut set, k1, &mut buf).expect("recv1"),
    1
  );
  driver.idle_rearm(&mut set, k1).expect("rearm server1");

  // Trigger readability on server2, consume inline, then test batch rearm
  // mixed with a stale key (must continue and rearm k2 while returning first error).
  let (res, _) = block_on(
    &driver,
    &wake,
    Box::pin(driver.tcp_send(&client2, vec![0xBB])),
  );
  assert_eq!(res.expect("send2"), 1);
  let cnt = block_on(
    &driver,
    &wake,
    Box::pin(driver.idle_wait(&mut set, &mut ev)),
  )
  .expect("wait second event");
  assert_eq!(cnt, 1);
  assert_eq!(ev[0].key, k2);
  assert_eq!(
    driver.idle_try_recv(&mut set, k2, &mut buf).expect("recv2"),
    1
  );

  let stale = IdleKey::from_u64(99u64 << 32);
  let batch_err = driver
    .idle_rearm_batch(&mut set, &[stale, k2])
    .expect_err("stale key in batch must report error");
  assert_eq!(batch_err.kind(), IoError::closed().kind());

  // k2 must still have been rearmed and fire on subsequent data.
  let (res, _) = block_on(
    &driver,
    &wake,
    Box::pin(driver.tcp_send(&client2, vec![0xCC])),
  );
  assert_eq!(res.expect("send3"), 1);
  let cnt = block_on(
    &driver,
    &wake,
    Box::pin(driver.idle_wait(&mut set, &mut ev)),
  )
  .expect("wait rearmed k2");
  assert_eq!(cnt, 1);
  assert_eq!(ev[0].key, k2);

  assert_eq!(driver.idle_close(&mut set, k1), Some(1));
  assert_eq!(driver.idle_close(&mut set, k2), Some(2));
  let _ = Rc::strong_count(&driver);
}

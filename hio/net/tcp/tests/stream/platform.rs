use std::{
  future::Future,
  net::TcpListener,
  pin::pin,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as OsDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as OsDriver;
use hio_trait::{AsKtlsFd, IoDriver, KtlsCipher, KtlsKey, KtlsVersion};
#[cfg(target_os = "windows")]
use hio_win::WinDriver as OsDriver;

use super::*;

/// Wall-clock bound of one real loopback step.
const OS_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum time one loop wait may park.
const WAIT_SLICE: Duration = Duration::from_millis(100);

/// Payload echoed through the real loopback connection.
const ECHO_LEN: usize = 8 * 1024;

/// Drives `fut` on the platform loop until it is ready.
fn os_block_on<F: Future>(driver: &OsDriver, fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  let deadline = Instant::now() + OS_TIMEOUT;
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    assert!(Instant::now() < deadline, "platform stream timed out");
    driver.flush_submit().expect("submit queued operations");
    driver
      .submit_wait(Some(WAIT_SLICE))
      .expect("wait for a completion");
  }
}

/// kTLS key material filled with a fixed test pattern.
fn ktls_key(seq: u64) -> KtlsKey {
  KtlsKey {
    version: KtlsVersion::Tls13,
    cipher: KtlsCipher::Aes128Gcm,
    key: [1u8; 32],
    iv: [2u8; 12],
    salt: [3u8; 4],
    seq,
  }
}

#[test]
fn loopback_echo_from_std_and_into_split() {
  let (driver, _wake) = OsDriver::new(&DriverCfg::new()).expect("create the platform driver");
  // The 32-byte backend handle, one core pointer and one empty window slot
  // leave the idle stream well inside the 128-byte budget.
  const {
    assert!(
      size_of::<TcpStream<OsDriver>>() <= 64,
      "idle platform stream must stay far under 128 bytes"
    );
  }
  let core = NetCore::new(Rc::clone(&driver));
  let std_listener = TcpListener::bind("127.0.0.1:0").expect("bind std listener");
  let addr = std_listener.local_addr().expect("listener address");

  // One side connects through the async stack, the other is adopted from a
  // plain standard stream.
  let client = os_block_on(&driver, TcpStream::connect(core.clone(), addr)).expect("connect");
  let (std_server, _peer) = std_listener.accept().expect("accept std peer");
  let mut server = TcpStream::from_std(core, std_server).expect("adopt std stream");

  // A standalone `hio_tcp` build has no kTLS offload, but a workspace build
  // can unify `hio_linux/ktls` on Linux and expose a descriptor.
  let ktls_fd = client.ktls_raw_fd();
  #[cfg(not(target_os = "linux"))]
  assert!(ktls_fd.is_none());
  if ktls_fd.is_none() {
    let err = client
      .install_ktls(&ktls_key(0), &ktls_key(1))
      .expect_err("no kTLS offload in this build");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
  }

  let (mut rd, wr) = client.into_split();
  // Both owning halves forward the kTLS descriptor view of the shared socket.
  assert_eq!(rd.ktls_raw_fd(), ktls_fd);
  assert_eq!(wr.ktls_raw_fd(), ktls_fd);
  let payload = vec![0x5a; ECHO_LEN];
  {
    let mut wr = &wr;
    let (res, _buf) = os_block_on(&driver, wr.write_all(payload.clone()));
    res.expect("client write");
  }

  let (res, got) = os_block_on(&driver, server.read_exact(vec![0u8; ECHO_LEN]));
  res.expect("server read");
  assert_eq!(got, payload);

  let (res, _buf) = os_block_on(&driver, server.write_all(got));
  res.expect("server echo");

  let (res, back) = os_block_on(&driver, rd.read_exact(vec![0u8; ECHO_LEN]));
  res.expect("client read");
  assert_eq!(back, payload);

  os_block_on(&driver, wr.shutdown(Shutdown::Write)).expect("half close");
  let (res, _buf) = os_block_on(&driver, server.read(vec![0u8; 1]));
  assert_eq!(res.expect("peer sees end of input"), 0);

  // Dropping the last half closes the descriptor without an explicit
  // shutdown, so the peer reads end of input as well.
  let (server_rd, server_wr) = server.into_split();
  drop(server_rd);
  drop(server_wr);
  let (res, _buf) = os_block_on(&driver, rd.read(vec![0u8; 1]));
  assert_eq!(res.expect("client sees the close"), 0);
}

/// Verifies `OwnedReadHalf::read_shared` across drained and partial `RxWindow`
/// boundaries on `driver`, ensuring `EBUSY` never occurs and bytes stay ordered.
fn verify_read_shared_across_rx_windows(driver: &Rc<OsDriver>) {
  // Case 1: enter managed mode on `TcpStream`, drain its initial `RxWindow`
  // completely (`self.rx` stays `Some(empty)`), split, and cross multiple
  // subsequent windows through `read_shared`.
  {
    let core = NetCore::new(Rc::clone(driver));
    let std_listener = TcpListener::bind("127.0.0.1:0").expect("bind std listener");
    let addr = std_listener.local_addr().expect("listener address");

    let mut client = os_block_on(driver, TcpStream::connect(core.clone(), addr)).expect("connect");
    let (std_server, _) = std_listener.accept().expect("accept std peer");
    let mut server = TcpStream::from_std(core, std_server).expect("adopt std stream");

    let total = 12 * 1024 + 57;
    let payload: Vec<u8> = (0..total)
      .map(|i: usize| (i.wrapping_mul(37) & 0xff) as u8)
      .collect();
    let (res, _buf) = os_block_on(driver, client.write_all(payload.clone()));
    res.expect("client write");

    let mut got = Vec::with_capacity(total);
    let first_consumed = {
      let win = os_block_on(driver, server.fill_buf()).expect("initial fill_buf");
      got.extend_from_slice(win);
      win.len()
    };
    server.consume(first_consumed);
    assert!(!server.has_buffered_read());

    let (rd, _wr) = server.into_split();
    while got.len() < total {
      let step = (total - got.len()).min(1_024);
      let mut rd_ref = &rd;
      let (res, buf) = os_block_on(driver, rd_ref.read(vec![0u8; step]));
      let cnt = res.expect("read_shared after RxWindow drain must not return EBUSY");
      assert!(cnt > 0, "unexpected EOF at {}", got.len());
      got.extend_from_slice(&buf[..cnt]);
    }
    assert_eq!(got, payload);

    drop(client);
    let mut rd_ref = &rd;
    let (res, _) = os_block_on(driver, rd_ref.read(vec![0u8; 8]));
    assert_eq!(res.expect("EOF via read_shared"), 0);
  }

  // Case 2: split first, enter managed mode on `OwnedReadHalf`, consume part of
  // the window, drain the exact remaining prefix via `read_shared`, and continue
  // across subsequent `RxWindow` boundaries.
  {
    let core = NetCore::new(Rc::clone(driver));
    let std_listener = TcpListener::bind("127.0.0.1:0").expect("bind std listener");
    let addr = std_listener.local_addr().expect("listener address");

    let mut client = os_block_on(driver, TcpStream::connect(core.clone(), addr)).expect("connect");
    let (std_server, _) = std_listener.accept().expect("accept std peer");
    let server = TcpStream::from_std(core, std_server).expect("adopt std stream");

    let total = 11 * 1024 + 13;
    let payload: Vec<u8> = (0..total)
      .map(|i: usize| (i.wrapping_mul(53) & 0xff) as u8)
      .collect();
    let (res, _buf) = os_block_on(driver, client.write_all(payload.clone()));
    res.expect("client write");

    let (mut rd, _wr) = server.into_split();
    let mut got = Vec::with_capacity(total);
    let (head, rem) = {
      let win = os_block_on(driver, rd.fill_buf()).expect("owned half fill_buf");
      assert!(!win.is_empty());
      let head = win.len() / 2;
      got.extend_from_slice(&win[..head]);
      (head, win.len() - head)
    };
    rd.consume(head);

    if rem > 0 {
      let mut rd_ref = &rd;
      let (res, buf) = os_block_on(driver, rd_ref.read(vec![0u8; rem]));
      let cnt = res.expect("drain window tail via read_shared");
      assert_eq!(cnt, rem);
      got.extend_from_slice(&buf[..cnt]);
    }

    while got.len() < total {
      let step = (total - got.len()).min(997);
      let mut rd_ref = &rd;
      let (res, buf) = os_block_on(driver, rd_ref.read(vec![0u8; step]));
      let cnt = res.expect("cross-window read_shared must not return EBUSY");
      assert!(cnt > 0, "unexpected EOF at {}", got.len());
      got.extend_from_slice(&buf[..cnt]);
    }
    assert_eq!(got, payload);

    drop(client);
    let mut rd_ref = &rd;
    let (res, _) = os_block_on(driver, rd_ref.read(vec![0u8; 8]));
    assert_eq!(res.expect("EOF via read_shared"), 0);
  }
}

#[test]
fn owned_read_half_read_shared_managed_mode_across_windows_avoids_ebusy() {
  let (driver, _wake) = OsDriver::new(&DriverCfg::new()).expect("create the platform driver");
  verify_read_shared_across_rx_windows(&driver);
}

#[cfg(target_os = "linux")]
#[test]
fn linux_io_uring_read_shared_across_rx_window_boundaries() {
  use hio_linux::{LinuxBackend, LinuxDriver};

  let Ok((driver, _wake)) = LinuxDriver::with_backend(&DriverCfg::new(), LinuxBackend::IoUring)
  else {
    return;
  };
  assert_eq!(driver.backend(), LinuxBackend::IoUring);
  verify_read_shared_across_rx_windows(&driver);
}

#[cfg(target_os = "linux")]
#[test]
fn linux_epoll_read_shared_across_rx_window_boundaries() {
  use hio_linux::{LinuxBackend, LinuxDriver};

  let (driver, _wake) =
    LinuxDriver::with_backend(&DriverCfg::new(), LinuxBackend::Epoll).expect("epoll driver");
  assert_eq!(driver.backend(), LinuxBackend::Epoll);
  verify_read_shared_across_rx_windows(&driver);
}

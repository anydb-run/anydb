use std::{
  fs,
  io::Read,
  net::{SocketAddr, TcpListener},
  thread,
  time::Duration,
};
#[cfg(feature = "uring")]
use std::{
  pin::pin,
  task::{Context, Waker},
};

use hio_linux::{LinuxBackend, LinuxDriver, LinuxFile, LinuxSock};
use hio_trait::{
  Domain, DriverCfg, ErrorKind, FsDriver, NetDriver, OpenOpt, SendFileDriver, Shutdown, SockCfg,
  SockType, TcpDriver,
};

use super::{TempDir, block_on, fd_lock, new_driver, open_fd_cnt, open_rw, view};
#[cfg(any(feature = "uring", feature = "poll"))]
use crate::support::try_driver;
#[cfg(feature = "uring")]
use crate::support::{pump_until_idle, try_uring};

/// Opens, adopts and connects one IPv4 stream socket with `cfg`.
fn connect_hio_cfg(driver: &LinuxDriver, addr: SocketAddr, cfg: &SockCfg) -> LinuxSock {
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, cfg)
    .expect("socket open failed");
  let sock = driver.sock_adopt(unbound).expect("socket adopt failed");
  block_on(driver, driver.tcp_connect(&sock, addr)).expect("connect failed");
  sock
}

/// Opens, adopts and connects one default-configured IPv4 stream socket.
fn connect_hio(driver: &LinuxDriver, addr: SocketAddr) -> LinuxSock {
  connect_hio_cfg(driver, addr, &SockCfg::new())
}

/// Starts a thread that accepts one connection and drains it to end of file.
fn spawn_receiver(listener: TcpListener) -> thread::JoinHandle<Vec<u8>> {
  thread::spawn(move || {
    let (mut stream, _) = listener.accept().expect("receiver accept failed");
    let mut out = Vec::new();
    stream.read_to_end(&mut out).expect("receiver read failed");
    out
  })
}

/// Runs one loopback transfer and returns the count and the received bytes.
fn transfer(driver: &LinuxDriver, file: &LinuxFile, off: u64, len: u64) -> (u64, Vec<u8>) {
  let listener = TcpListener::bind("127.0.0.1:0").expect("listener bind failed");
  let addr = listener.local_addr().expect("local address failed");
  let receiver = spawn_receiver(listener);
  let sock = connect_hio(driver, addr);
  let sent =
    block_on(driver, driver.send_file_raw(file, &sock, off, len)).expect("send_file failed");
  // Under `IORING_SETUP_DEFER_TASKRUN`, the last `io-wq` splice request may
  // defer its final `fput` until the next ring enter; shutting down the write
  // half guarantees TCP `FIN` reaches the receiver before this thread parks in
  // `join`.
  block_on(driver, driver.tcp_shutdown(&sock, Shutdown::Write)).expect("shutdown failed");
  block_on(driver, driver.sock_close(sock)).expect("socket close failed");
  (sent, receiver.join().expect("receiver thread panicked"))
}

/// Creates a payload file inside `dir` and opens it for reading.
fn payload_file(driver: &LinuxDriver, dir: &TempDir, byte_cnt: usize) -> LinuxFile {
  let path = dir.path().join("payload.bin");
  fs::write(&path, vec![0x5Au8; byte_cnt]).expect("payload write failed");
  block_on(
    driver,
    driver.file_open(view(&path), OpenOpt::new().with_read(true)),
  )
  .expect("payload open failed")
}

/// A full-length transfer starts at a non-zero offset and copies every byte.
#[test]
fn full_range_and_eof_truncation() {
  let _lock = fd_lock();
  let dir = TempDir::new("sendfile_full");
  let driver = new_driver(DriverCfg::new());
  let content: Vec<u8> = (0..300 * 1024usize).map(|i| (i % 251) as u8).collect();
  let path = dir.path().join("payload.bin");
  fs::write(&path, &content).expect("payload write failed");
  let file = block_on(
    &driver,
    driver.file_open(view(&path), OpenOpt::new().with_read(true)),
  )
  .expect("payload open failed");

  const OFF: u64 = 1024;
  let want = content.len() as u64 - OFF;
  let (sent, got) = transfer(&driver, &file, OFF, want);
  assert_eq!(sent, want, "the transfer stopped early");
  assert_eq!(got.as_slice(), &content[OFF as usize..]);

  // A length past the end stops at the real end of the file.
  let (sent, got) = transfer(&driver, &file, OFF, want + 65_536);
  assert_eq!(sent, want, "the truncated transfer reported too much");
  assert_eq!(got.as_slice(), &content[OFF as usize..]);

  block_on(&driver, driver.file_close(file)).expect("close failed");
}

/// Repeated transfers reuse one pooled pipe pair instead of creating new ones.
#[cfg(feature = "uring")]
#[test]
fn pooled_pipe_is_reused() {
  let _lock = fd_lock();
  let baseline = open_fd_cnt();
  let dir = TempDir::new("sendfile_pool");
  let Some(driver) = try_uring(DriverCfg::new()) else {
    return;
  };
  let file = payload_file(&driver, &dir, 128 * 1024);

  let before = open_fd_cnt();
  let mut settled = 0;
  for round in 0..5 {
    let (sent, got) = transfer(&driver, &file, 0, 64 * 1024);
    assert_eq!(sent, 64 * 1024, "round {round} stopped early");
    assert_eq!(got.len(), 64 * 1024, "round {round} lost bytes");
    let now = open_fd_cnt();
    if round == 0 {
      settled = now;
    } else {
      assert_eq!(now, settled, "round {round} changed the descriptor count");
    }
  }
  assert_eq!(
    settled,
    before + 2,
    "a completed transfer did not retain exactly one pipe pair"
  );

  block_on(&driver, driver.file_close(file)).expect("close failed");
  drop(driver);
  assert_eq!(
    open_fd_cnt(),
    baseline,
    "the splice path leaked a descriptor"
  );
}

/// A cancelled transfer releases its pipe pair with the completion.
#[cfg(feature = "uring")]
#[test]
fn cancel_leaves_no_descriptor() {
  let _lock = fd_lock();
  let baseline = open_fd_cnt();
  let dir = TempDir::new("sendfile_cancel");
  {
    let Some(driver) = try_uring(DriverCfg::new()) else {
      return;
    };
    let file = payload_file(&driver, &dir, 300 * 1024);

    let listener = TcpListener::bind("127.0.0.1:0").expect("listener bind failed");
    let addr = listener.local_addr().expect("local address failed");
    // The receiver accepts and then holds the connection without draining it,
    // so the transfer cannot finish on its own.
    let receiver = thread::spawn(move || {
      let (stream, _) = listener.accept().expect("receiver accept failed");
      thread::sleep(Duration::from_millis(200));
      drop(stream);
    });

    let sock = connect_hio(&driver, addr);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    {
      let mut send_fut = pin!(driver.send_file_raw(&file, &sock, 0, 300 * 1024));
      // The first poll submits the first splice step and parks the transfer.
      assert!(send_fut.as_mut().poll(&mut cx).is_pending());
    }
    pump_until_idle(&driver);

    block_on(&driver, driver.sock_close(sock)).expect("socket close failed");
    block_on(&driver, driver.file_close(file)).expect("close failed");
    drop(driver);
    receiver.join().expect("receiver thread panicked");
  }
  assert_eq!(
    open_fd_cnt(),
    baseline,
    "the splice path leaked a descriptor"
  );
}

/// A slow receiver fills the small send buffer, so the pipe-to-socket step
/// waits for writability and then finishes the transfer instead of failing.
#[test]
fn send_file_backpressure() {
  let _lock = fd_lock();
  let baseline = open_fd_cnt();
  let dir = TempDir::new("sendfile_backpressure");
  const TOTAL: usize = 512 * 1024;
  {
    let driver = new_driver(DriverCfg::new().with_fixed_fd_cap(8));
    let file = payload_file(&driver, &dir, TOTAL);

    let listener = TcpListener::bind("127.0.0.1:0").expect("listener bind failed");
    let addr = listener.local_addr().expect("local address failed");
    // The receiver pauses after the handshake, so the sender saturates its
    // small send buffer before a single byte is drained.
    let receiver = thread::spawn(move || {
      let (mut stream, _) = listener.accept().expect("receiver accept failed");
      thread::sleep(Duration::from_millis(50));
      let mut out = Vec::new();
      stream.read_to_end(&mut out).expect("receiver read failed");
      out
    });

    let cfg = SockCfg::new()
      .with_snd_buf(Some(16_384))
      .with_rcv_buf(Some(16_384))
      .with_nodelay(true);
    let sock = connect_hio_cfg(&driver, addr, &cfg);
    let sent = block_on(&driver, driver.send_file_raw(&file, &sock, 0, TOTAL as u64))
      .expect("send_file failed");
    assert_eq!(sent, TOTAL as u64, "the transfer stopped early");
    // Under `IORING_SETUP_DEFER_TASKRUN`, the last `io-wq` splice request may
    // defer its final `fput` until the next ring enter; shutting down the
    // write half guarantees TCP `FIN` reaches the receiver before `join`.
    block_on(&driver, driver.tcp_shutdown(&sock, Shutdown::Write)).expect("shutdown failed");
    block_on(&driver, driver.sock_close(sock)).expect("socket close failed");

    let got = receiver.join().expect("receiver thread panicked");
    assert_eq!(got.len(), TOTAL, "the receiver lost bytes");
    assert!(
      got.iter().all(|&byte| byte == 0x5A),
      "the receiver got different bytes"
    );

    block_on(&driver, driver.file_close(file)).expect("close failed");
  }
  assert_eq!(
    open_fd_cnt(),
    baseline,
    "the splice path leaked a descriptor"
  );
}

/// A multi-MiB transfer across multiple 1 MiB linked chunks with fixed file and
/// socket descriptors completes with exact payload integrity.
#[cfg(feature = "uring")]
#[test]
fn multi_mib_linked_fixed_fd_transfer() {
  let _lock = fd_lock();
  let baseline = open_fd_cnt();
  let dir = TempDir::new("sendfile_multi_mib");
  const TOTAL: usize = 2 * 1024 * 1024 + 123 * 1024;
  {
    let Some(driver) = try_uring(DriverCfg::new().with_fixed_fd_cap(8)) else {
      return;
    };
    let path = dir.path().join("multi.bin");
    let content: Vec<u8> = (0..TOTAL).map(|i| ((i * 31) % 251) as u8).collect();
    fs::write(&path, &content).expect("payload write failed");
    let file = block_on(
      &driver,
      Box::pin(driver.file_open(view(&path), OpenOpt::new().with_read(true))),
    )
    .expect("payload open failed");
    assert!(
      driver.as_uring().is_some_and(|u| u.fixed_fd_active()),
      "fixed fd table must register"
    );

    let (sent, got) = transfer(&driver, &file, 0, TOTAL as u64);
    assert_eq!(sent, TOTAL as u64, "multi-MiB transfer stopped early");
    assert_eq!(got, content, "multi-MiB payload mismatch");

    block_on(&driver, Box::pin(driver.file_close(file))).expect("close failed");
    drop(driver);
  }
  assert_eq!(
    open_fd_cnt(),
    baseline,
    "multi-MiB splice leaked a descriptor"
  );
}

/// Async block geometry and discard_range work on both Linux backends without
/// blocking on the event-loop thread.
#[cfg(any(feature = "uring", feature = "poll"))]
#[test]
fn linux_driver_async_block_and_discard() {
  let _lock = fd_lock();
  let dir = TempDir::new("linux_block_async");
  let backends = [
    #[cfg(feature = "uring")]
    LinuxBackend::IoUring,
    #[cfg(feature = "poll")]
    LinuxBackend::Epoll,
  ];
  for backend in backends {
    let Some(driver) = try_driver(backend) else {
      continue;
    };
    let path = dir.path().join(format!("blk-{backend:?}.bin"));
    let file = open_rw(&driver, &path);
    let target = 64 * 1024_u64;
    block_on(&driver, Box::pin(driver.preallocate(&file, target))).expect("preallocate failed");
    assert_eq!(
      block_on(&driver, Box::pin(driver.block_size_byte(&file))).expect("block_size_byte failed"),
      target
    );
    let sector = block_on(&driver, Box::pin(driver.logical_sector_byte(&file)))
      .expect("logical_sector_byte failed");
    assert!(sector >= 4096 && sector.is_power_of_two());

    block_on(&driver, Box::pin(driver.discard_range(&file, 0, 16 * 1024)))
      .expect("discard_range failed");
    assert_eq!(
      block_on(&driver, Box::pin(driver.discard_range(&file, u64::MAX, 1)))
        .expect_err("overflow discard should fail")
        .kind(),
      ErrorKind::InvalidInput
    );

    block_on(&driver, Box::pin(driver.file_close(file))).expect("close failed");
  }
}

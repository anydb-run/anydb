use std::{
  fs,
  io::Read,
  net::{SocketAddr, TcpListener},
  pin::pin,
  task::{Context, Waker},
  thread,
  time::Duration,
};

use hio_trait::{
  Domain, FsDriver, NetDriver, OpenOpt, SendFileDriver, SockCfg, SockType, TcpDriver,
};
use hio_win::WinDriver;

use super::{TempDir, block_on, new_driver, payload, pump_until_idle, vp};

/// Byte count of the file transferred by the range test.
const FILE_LEN: usize = 256 * 1024;

/// Offset the transfer starts from.
const FILE_OFF: u64 = 4096;

/// Bytes moved by one transfer.
const SEND_LEN: u64 = 64 * 1024;

/// Bound the receiver puts on its read.
const RECV_TIMEOUT: Duration = Duration::from_secs(10);

/// Payload of the cancellation test, far above the loopback send buffer.
const CANCEL_LEN: usize = 4 * 1024 * 1024;

/// Socket buffer size that forces backpressure in the cancellation test.
const TIGHT_BUF: usize = 16 * 1024;

/// Opens, adopts and connects one IPv4 stream socket.
fn connect(driver: &WinDriver, addr: SocketAddr) -> <WinDriver as NetDriver>::Sock {
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open the client socket");
  let sock = driver.sock_adopt(unbound).expect("adopt the client socket");
  block_on(driver, driver.tcp_connect(&sock, addr)).expect("connect the receiver");
  sock
}

#[test]
fn send_file_range() {
  let dir = TempDir::new("send_file");
  let path = dir.path().join("payload.bin");
  let body = payload(FILE_LEN);
  fs::write(&path, &body).expect("write the payload");

  let listener = TcpListener::bind("127.0.0.1:0").expect("bind the listener");
  let addr = listener.local_addr().expect("read the listener address");
  let recv_len = SEND_LEN as usize;
  let receiver = thread::spawn(move || {
    let (mut stream, _) = listener.accept().expect("accept the sender");
    stream
      .set_read_timeout(Some(RECV_TIMEOUT))
      .expect("bound the receiver read");
    let mut got = vec![0u8; recv_len];
    stream
      .read_exact(&mut got)
      .expect("read the transferred range");
    got
  });

  let driver = new_driver();
  let sock = connect(&driver, addr);
  let file = block_on(
    &driver,
    driver.file_open(vp(&path), OpenOpt::new().with_read(true)),
  )
  .expect("open the payload file");
  let sent = block_on(
    &driver,
    driver.send_file_raw(&file, &sock, FILE_OFF, SEND_LEN),
  )
  .expect("send the file range");
  assert_eq!(sent, SEND_LEN, "the whole range must reach the socket");
  let got = receiver.join().expect("receiver thread panicked");
  assert_eq!(
    got.as_slice(),
    &body[FILE_OFF as usize..][..recv_len],
    "the received bytes must be the requested range"
  );

  block_on(&driver, driver.sock_close(sock)).expect("close the socket");
  block_on(&driver, driver.file_close(file)).expect("close the file");
}

#[test]
fn empty_and_past_end_range_move_nothing() {
  let dir = TempDir::new("send_file_empty");
  let path = dir.path().join("payload.bin");
  let body = payload(1024);
  fs::write(&path, &body).expect("write the payload");

  // The listener completes the loopback handshake from its backlog; no byte
  // ever reaches it, so it needs no receiver thread.
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind the listener");
  let addr = listener.local_addr().expect("read the listener address");
  let driver = new_driver();
  let sock = connect(&driver, addr);
  let file = block_on(
    &driver,
    driver.file_open(vp(&path), OpenOpt::new().with_read(true)),
  )
  .expect("open the payload file");

  assert_eq!(
    block_on(&driver, driver.send_file_raw(&file, &sock, 0, 0))
      .expect("an empty range must succeed"),
    0,
    "a zero length must move nothing"
  );
  for off in [body.len() as u64, body.len() as u64 + 4096] {
    assert_eq!(
      block_on(&driver, driver.send_file_raw(&file, &sock, off, 512))
        .expect("an end-of-file range must succeed"),
      0,
      "a range at or past the end must move nothing"
    );
  }

  block_on(&driver, driver.sock_close(sock)).expect("close the socket");
  block_on(&driver, driver.file_close(file)).expect("close the file");
}

#[test]
fn size_probe_runs_on_offload_worker() {
  let dir = TempDir::new("send_file_probe");
  let path = dir.path().join("payload.bin");
  let body = payload(1024);
  fs::write(&path, &body).expect("write the payload");

  let listener = TcpListener::bind("127.0.0.1:0").expect("bind the listener");
  let addr = listener.local_addr().expect("read the listener address");
  let driver = new_driver();
  let sock = connect(&driver, addr);
  let file = block_on(
    &driver,
    driver.file_open(vp(&path), OpenOpt::new().with_read(true)),
  )
  .expect("open the payload file");
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut future = Box::pin(driver.send_file_raw(&file, &sock, body.len() as u64, 512));
  assert!(
    future.as_mut().poll(&mut cx).is_pending(),
    "the file size probe must run on the offload worker"
  );
  assert_eq!(
    driver.fs_offload_pending_cnt(),
    1,
    "the size probe must own one offload slot"
  );
  assert_eq!(
    block_on(&driver, future).expect("a range past the end must succeed"),
    0,
    "a range at the end must move nothing"
  );
  assert_eq!(
    driver.fs_offload_pending_cnt(),
    0,
    "the size probe must release its offload slot"
  );

  block_on(&driver, driver.sock_close(sock)).expect("close the socket");
  block_on(&driver, driver.file_close(file)).expect("close the file");
}

#[test]
fn cancel_releases_socket_and_file() {
  let dir = TempDir::new("send_file_cancel");
  let path = dir.path().join("payload.bin");
  fs::write(&path, payload(CANCEL_LEN)).expect("write the payload");

  let listener = TcpListener::bind("127.0.0.1:0").expect("bind the listener");
  let addr = listener.local_addr().expect("read the listener address");
  let receiver = thread::spawn(move || {
    let (stream, _) = listener.accept().expect("accept the sender");
    // Hold the connection without draining it, so the transfer cannot finish.
    thread::sleep(Duration::from_millis(200));
    drop(stream);
  });

  let driver = new_driver();
  let unbound = driver
    .sock_open(
      Domain::V4,
      SockType::Stream,
      &SockCfg::new().with_snd_buf(Some(TIGHT_BUF)),
    )
    .expect("open the client socket");
  let sock = driver.sock_adopt(unbound).expect("adopt the client socket");
  block_on(&driver, driver.tcp_connect(&sock, addr)).expect("connect the receiver");
  let file = block_on(
    &driver,
    driver.file_open(vp(&path), OpenOpt::new().with_read(true)),
  )
  .expect("open the payload file");

  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  {
    let mut future = pin!(driver.send_file_raw(&file, &sock, 0, CANCEL_LEN as u64));
    assert!(
      future.as_mut().poll(&mut cx).is_pending(),
      "a stalled peer must park the transfer"
    );
  }

  block_on(&driver, driver.sock_close(sock)).expect("close the socket");
  block_on(&driver, driver.file_close(file)).expect("close the file");
  pump_until_idle(&driver);
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "the cancelled transfer must release its orphan"
  );
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "the cancelled transfer must release its slot"
  );
  receiver.join().expect("receiver thread panicked");
}

#![cfg(all(target_os = "linux", feature = "fs", feature = "tcp"))]
#![cfg(not(miri))]
#![expect(
  clippy::disallowed_methods,
  reason = "the loopback peer must run on another thread while the disk worker is parked"
)]

//! Cross-layer latency of the Linux `epoll` backend.
//!
//! An open that parks on a slow path has to stay on the disk worker, so the
//! same core keeps driving network readiness while the lookup waits.

use std::{
  ffi::CString,
  fs::OpenOptions,
  io::Write,
  net::TcpStream,
  os::unix::ffi::OsStrExt,
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use hio_epoll::EpollPlatform;
use hio_exec::{Executor, join};
use hio_test_support::tmp_path;
use hio_trait::{
  Domain, DriverCfg, FsDriver, NetDriver, OpenOpt, PathView, Platform, SockCfg, SockType, TcpDriver,
};

/// Pause the loopback peer takes before it sends its message.
const PEER_DELAY: Duration = Duration::from_millis(50);

/// Latency bound of the loopback receive while the disk worker is parked.
const NET_LATENCY_BOUND: Duration = Duration::from_millis(500);

#[test]
fn slow_open_on_a_fifo_does_not_delay_a_loopback_receive() {
  let (driver, _wake) =
    EpollPlatform::new_driver(&DriverCfg::new().with_inline_open(false)).expect("create driver");
  let exec = Executor::new(Rc::clone(&driver));
  let dir = tmp_path("fs_slow_open");
  let fifo = dir.join("gate.fifo");
  exec.block_on(async {
    driver
      .fs_mkdir_all(PathView::from(dir.as_path()))
      .await
      .expect("create the directory");
    let cpath = CString::new(fifo.as_os_str().as_bytes()).expect("the FIFO path has no NUL");
    // SAFETY: `cpath` owns a NUL-terminated path that stays alive across the
    // call, and `mkfifo` only creates the node.
    let rc = unsafe { libc::mkfifo(cpath.as_ptr(), 0o600) };
    assert_eq!(rc, 0, "create the FIFO");

    let unbound = driver
      .sock_open(
        Domain::V4,
        SockType::Stream,
        &SockCfg::new().with_reuse_addr(true),
      )
      .expect("open the listener socket");
    let listener = driver.sock_adopt(unbound).expect("adopt the listener");
    let addr = "127.0.0.1:0".parse().expect("parse the bind address");
    driver.tcp_bind(&listener, addr).expect("bind the listener");
    driver.tcp_listen(&listener, 8).expect("listen");
    let local = driver
      .tcp_local_addr(&listener)
      .expect("read the bound port");
    let peer = thread::spawn(move || {
      let mut stream = TcpStream::connect(local).expect("connect the loopback listener");
      thread::sleep(PEER_DELAY);
      stream.write_all(b"ping").expect("write ping");
    });
    let (client_unbound, _peer) = driver
      .tcp_accept_unbound(&listener)
      .await
      .expect("accept the peer");
    let client = driver.sock_adopt(client_unbound).expect("adopt the client");

    // The read end has no writer yet, so the worker's open parks until the
    // writing end appears below.
    let open_fut = driver.file_open(
      PathView::from(fifo.as_path()),
      OpenOpt::new().with_read(true),
    );
    let net_fut = async {
      let started = Instant::now();
      let (res, buf) = driver.tcp_recv(&client, vec![0u8; 4]).await;
      assert_eq!(res.expect("receive the ping"), 4);
      assert_eq!(&buf[..], b"ping");
      let elapsed = started.elapsed();
      // Pair with the parked reader so the queued open can finish.
      let writer = OpenOptions::new()
        .write(true)
        .open(&fifo)
        .expect("open the FIFO writer");
      (elapsed, writer)
    };
    let (opened, (elapsed, writer)) = join(open_fut, net_fut).await;
    assert!(
      elapsed < NET_LATENCY_BOUND,
      "a parked file open must not delay the same-core loopback receive: {elapsed:?}"
    );
    let file = opened.expect("open the FIFO reader");
    driver
      .file_close(file)
      .await
      .expect("close the FIFO reader");
    drop(writer);
    peer.join().expect("the peer thread finished");
    driver
      .fs_unlink(PathView::from(fifo.as_path()))
      .await
      .expect("remove the FIFO");
    driver
      .fs_rmdir(PathView::from(dir.as_path()))
      .await
      .expect("remove the directory");
  });
}

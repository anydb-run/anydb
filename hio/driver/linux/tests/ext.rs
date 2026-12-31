#![cfg(all(target_os = "linux", feature = "fs", feature = "net", feature = "uds"))]
#![cfg(not(miri))]

//! Integration tests for the extended Linux capabilities: `fs_stat` and
//! open-file-description locks, scatter/gather file I/O, socket option
//! round-trips, non-consuming peek, scatter/gather UDP and `SCM_RIGHTS`
//! descriptor passing.
//!
//! Every case runs against both event loops and skips a loop the host cannot
//! create, so an `io_uring`-less kernel still exercises the `epoll` backend.

pub mod support;

#[cfg(any(feature = "tcp", feature = "udp"))]
use std::net::SocketAddr;
use std::{
  cell::Cell,
  env, fs, io,
  net::Ipv4Addr,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  path::{Path, PathBuf},
  process, thread,
  time::Duration,
};
#[cfg(feature = "tcp")]
use std::{io::Write, net::TcpStream};

use hio_linux::{LinuxBackend, LinuxDriver, LinuxSock};
// `LinuxDriver` implements `TcpDriver` / `UdpDriver` only when the matching
// transport feature is enabled.
#[cfg(feature = "tcp")]
use hio_trait::TcpDriver;
#[cfg(feature = "udp")]
use hio_trait::UdpDriver;
use hio_trait::{
  Domain, FileStat, FsDriver, FsExtDriver, MAX_PASS_FD, NetDriver, NetExtDriver, SockCfg,
  SockKeepAlive, SockType, UdsDriver, UdsHandlePassDriver,
};
use libc::{
  EBADF, F_GETFD, FD_CLOEXEC, MFD_CLOEXEC, c_void, fcntl, ftruncate, memfd_create, pipe, pread,
  pwrite, read, write,
};
use support::{block_on, file::open_rw, try_driver, view};

thread_local! {
  /// Per-thread sequence keeping temporary directory names distinct across
  /// parallel test threads without cross-thread atomics.
  static DIR_SEQ: Cell<u32> = const { Cell::new(0) };
}

/// Temporary directory removed when the case that created it ends.
struct TempDir {
  /// Root of the tree this guard owns.
  path: PathBuf,
}

impl TempDir {
  /// Creates one empty tree under the system temporary directory.
  fn new(tag: &str) -> Self {
    let id = DIR_SEQ.with(|seq| {
      let cur = seq.get();
      seq.set(cur.wrapping_add(1));
      cur
    });
    let tid = thread::current().id();
    let path = env::temp_dir().join(format!("hio_ext_{tag}_{}_{tid:?}_{id}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("temporary directory creation failed");
    Self { path }
  }

  /// Root of the tree.
  fn path(&self) -> &Path {
    &self.path
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.path);
  }
}

/// Runs `case` against both event loops, skipping an unavailable one.
fn run_both(mut case: impl FnMut(&LinuxDriver, &Path)) {
  for backend in [LinuxBackend::IoUring, LinuxBackend::Epoll] {
    let Some(driver) = try_driver(backend) else {
      continue;
    };
    let dir = TempDir::new(&format!("{backend:?}"));
    case(&driver, dir.path());
  }
}

/// Whether `fd` is still an open descriptor.
fn is_open(fd: RawFd) -> bool {
  // SAFETY: `F_GETFD` only reads the descriptor flags.
  (unsafe { fcntl(fd, F_GETFD) }) >= 0
}

/// Wraps one raw descriptor this test owns.
fn own(fd: RawFd) -> OwnedFd {
  assert!(fd >= 0, "descriptor creation failed");
  // SAFETY: `fd` is a fresh descriptor and this value is its only owner.
  unsafe { OwnedFd::from_raw_fd(fd) }
}

/// Creates one pipe and returns its read and write ends.
fn pipe_pair() -> [OwnedFd; 2] {
  let mut fd_li = [0 as RawFd; 2];
  // SAFETY: `fd_li` holds two writable slots and a successful call fills both.
  assert_eq!(unsafe { pipe(fd_li.as_mut_ptr()) }, 0);
  [own(fd_li[0]), own(fd_li[1])]
}

/// Creates one `memfd` holding `payload`.
fn mem_fd(payload: &[u8]) -> OwnedFd {
  // SAFETY: the name is a valid NUL-terminated string and the flags are valid.
  let fd = own(unsafe { memfd_create(c"hio_ext".as_ptr(), MFD_CLOEXEC) });
  // SAFETY: `fd` is an open `memfd` this test owns.
  assert_eq!(unsafe { ftruncate(fd.as_raw_fd(), payload.len() as _) }, 0);
  // SAFETY: `payload` is readable and `fd` is a writable `memfd`.
  let wrote = unsafe {
    pwrite(
      fd.as_raw_fd(),
      payload.as_ptr().cast::<c_void>(),
      payload.len(),
      0,
    )
  };
  assert_eq!(wrote as usize, payload.len(), "memfd write failed");
  fd
}

/// Opens one TCP listener bound to `127.0.0.1:0` through `driver`.
#[cfg(feature = "tcp")]
fn tcp_listener(driver: &LinuxDriver) -> (LinuxSock, SocketAddr) {
  let unbound = driver
    .sock_open(
      Domain::V4,
      SockType::Stream,
      &SockCfg::new().with_reuse_addr(true),
    )
    .expect("tcp socket open failed");
  let sock = driver
    .sock_adopt(unbound)
    .expect("tcp socket adoption failed");
  let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
  driver.tcp_bind(&sock, addr).expect("tcp bind failed");
  driver.tcp_listen(&sock, 8).expect("tcp listen failed");
  let local = driver.tcp_local_addr(&sock).expect("tcp local addr failed");
  (sock, local)
}

/// `fs_stat` describes a regular file and open-file-description locks isolate
/// independent handles.
#[test]
fn fs_stat_and_lock() {
  run_both(|driver, dir| {
    let path = dir.join("stat.txt");
    let payload = b"open file description";
    fs::write(&path, payload).expect("file creation failed");

    let stat: FileStat = block_on(driver, driver.fs_stat(view(&path))).expect("stat failed");
    assert!(stat.is_file, "stat did not report a regular file");
    assert!(!stat.is_dir, "stat reported a directory");
    assert_eq!(stat.size, payload.len() as u64, "stat size mismatch");
    assert!(stat.mtime_ns > 0, "modification time was not reported");
    assert!(stat.atime_ns > 0, "access time was not reported");
    assert!(stat.ctime_ns > 0, "change time was not reported");
    // A supported volume reports a birth time; a `tmpfs` may not, and either
    // answer is a successful stat.
    let _birth = stat.birthtime_ns;

    let first = open_rw(driver, &path);
    assert!(
      block_on(driver, driver.file_try_lock_range(&first, 0, 16, true)).expect("first lock failed"),
      "first handle could not lock the range"
    );
    let second = open_rw(driver, &path);
    assert!(
      !block_on(driver, driver.file_try_lock_range(&second, 0, 16, true))
        .expect("second lock probe failed"),
      "an independent handle acquired a conflicting lock"
    );
    let third = open_rw(driver, &path);
    block_on(driver, driver.file_close(third)).expect("third close failed");
    assert!(
      !block_on(driver, driver.file_try_lock_range(&second, 0, 16, true))
        .expect("lock probe after unrelated close failed"),
      "closing an unrelated handle released the open-file-description lock"
    );
    block_on(driver, driver.file_unlock_range(&first, 0, 16)).expect("unlock failed");
    assert!(
      block_on(driver, driver.file_try_lock_range(&second, 0, 16, true))
        .expect("lock after unlock failed"),
      "the range stayed locked after the owner unlocked it"
    );
  });
}

/// Scatter/gather file I/O round-trips across several slices.
#[test]
fn file_vec_io() {
  run_both(|driver, dir| {
    let path = dir.join("vec.bin");
    let file = open_rw(driver, &path);
    let seg_li = vec![b"abc".to_vec(), b"DEFG".to_vec(), b"hi".to_vec()];
    let total: usize = seg_li.iter().map(Vec::len).sum();
    let (res, _seg_li) = block_on(driver, driver.file_writev_at(&file, seg_li, 0));
    assert_eq!(res.expect("scatter write failed"), total);

    let dst_li = vec![vec![0u8; 3], vec![0u8; 4], vec![0u8; 2]];
    let (res, dst_li) = block_on(driver, driver.file_readv_at(&file, dst_li, 0));
    assert_eq!(res.expect("scatter read failed"), total);
    let got: Vec<u8> = dst_li.into_iter().flatten().collect();
    assert_eq!(got, b"abcDEFGhi", "scatter round-trip changed the payload");
  });
}

/// Socket option round-trips hold on a stream and on a datagram socket.
#[test]
fn socket_option_round_trip() {
  run_both(|driver, _dir| {
    let tcp = driver
      .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
      .and_then(|unbound| driver.sock_adopt(unbound))
      .expect("tcp socket failed");
    let cfg = SockKeepAlive {
      enabled: true,
      idle_sec: 30,
      interval_sec: 5,
      probe_cnt: None,
    };
    driver
      .set_keepalive(&tcp, cfg)
      .expect("keepalive set failed");
    let got = driver.sock_keepalive(&tcp).expect("keepalive get failed");
    assert!(got.enabled, "keepalive was not enabled");
    assert_eq!(got.idle_sec, cfg.idle_sec, "keepalive idle mismatch");
    assert_eq!(
      got.interval_sec, cfg.interval_sec,
      "keepalive interval mismatch"
    );

    let udp = driver
      .sock_open(
        Domain::V4,
        SockType::Dgram,
        &SockCfg::new().with_reuse_addr(true),
      )
      .and_then(|unbound| driver.sock_adopt(unbound))
      .expect("udp socket failed");
    // Binding needs `UdpDriver`, which the `udp` feature alone enables.
    #[cfg(feature = "udp")]
    driver
      .udp_bind(&udp, SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)))
      .expect("udp bind failed");

    assert_eq!(
      driver.sock_linger(&tcp).expect("linger get failed"),
      None,
      "a fresh socket reported a linger timeout"
    );
    driver
      .set_linger(&tcp, Some(Duration::from_secs(2)))
      .expect("linger set failed");
    assert_eq!(
      driver.sock_linger(&tcp).expect("linger get failed"),
      Some(Duration::from_secs(2)),
      "linger round-trip changed the timeout"
    );
    driver.set_linger(&tcp, None).expect("linger clear failed");
    assert_eq!(
      driver.sock_linger(&tcp).expect("linger get failed"),
      None,
      "linger was not cleared"
    );

    driver
      .set_broadcast(&udp, true)
      .expect("broadcast set failed");
    assert!(
      driver.sock_broadcast(&udp).expect("broadcast get failed"),
      "broadcast was not enabled"
    );
    driver
      .set_broadcast(&udp, false)
      .expect("broadcast clear failed");
    assert!(
      !driver.sock_broadcast(&udp).expect("broadcast get failed"),
      "broadcast was not cleared"
    );

    driver.set_ip_ttl(&udp, 42).expect("ttl set failed");
    assert_eq!(
      driver.sock_ip_ttl(&udp).expect("ttl get failed"),
      42,
      "ttl round-trip changed the hop limit"
    );

    let group = Ipv4Addr::new(239, 255, 0, 1);
    let iface = Ipv4Addr::LOCALHOST;
    driver
      .sock_join_multicast_v4(&udp, group, iface)
      .expect("multicast join failed");
    driver
      .sock_leave_multicast_v4(&udp, group, iface)
      .expect("multicast leave failed");
  });
}

/// `FIONREAD` and `MSG_PEEK` inspect queued bytes without advancing the stream.
#[cfg(feature = "tcp")]
#[test]
fn fionread_and_peek() {
  run_both(|driver, _dir| {
    let (listener, addr) = tcp_listener(driver);
    // The blocking connect completes from the listen backlog, so the same
    // thread can accept afterwards.
    let mut peer = TcpStream::connect(addr).expect("peer connect failed");
    let (unbound, _peer) =
      block_on(driver, driver.tcp_accept_unbound(&listener)).expect("accept failed");
    let sock = driver.sock_adopt(unbound).expect("accept adoption failed");

    let payload = b"peek me twice";
    peer.write_all(payload).expect("peer write failed");
    assert_eq!(
      driver.sock_fionread(&sock).expect("fionread failed"),
      payload.len(),
      "fionread did not report the queued bytes"
    );

    let (res, first) = block_on(
      driver,
      driver.sock_recv_peek(&sock, vec![0u8; payload.len()]),
    );
    let first_len = res.expect("first peek failed");
    assert_eq!(
      &first[..first_len],
      payload,
      "first peek returned other bytes"
    );
    let (res, second) = block_on(
      driver,
      driver.sock_recv_peek(&sock, vec![0u8; payload.len()]),
    );
    let second_len = res.expect("second peek failed");
    assert_eq!(
      &second[..second_len],
      payload,
      "a repeated peek advanced the stream"
    );
    assert_eq!(
      driver.sock_fionread(&sock).expect("fionread failed"),
      payload.len(),
      "peeking consumed queued bytes"
    );

    let (res, consumed) = block_on(driver, driver.tcp_recv(&sock, vec![0u8; payload.len()]));
    let consumed_len = res.expect("receive failed");
    assert_eq!(
      &consumed[..consumed_len],
      payload,
      "receive changed the bytes"
    );
    assert_eq!(
      driver.sock_fionread(&sock).expect("fionread failed"),
      0,
      "the stream still reports queued bytes"
    );
  });
}

/// Scatter/gather UDP moves one datagram as several slices.
#[test]
#[cfg(feature = "udp")]
fn udp_vec_transfer() {
  run_both(|driver, _dir| {
    let recv = driver
      .sock_open(
        Domain::V4,
        SockType::Dgram,
        &SockCfg::new().with_reuse_addr(true),
      )
      .and_then(|unbound| driver.sock_adopt(unbound))
      .expect("receiver socket failed");
    driver
      .udp_bind(&recv, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
      .expect("receiver bind failed");
    let recv_addr = driver.udp_local_addr(&recv).expect("receiver addr failed");

    let send = driver
      .sock_open(
        Domain::V4,
        SockType::Dgram,
        &SockCfg::new().with_reuse_addr(true),
      )
      .and_then(|unbound| driver.sock_adopt(unbound))
      .expect("sender socket failed");
    driver
      .udp_bind(&send, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
      .expect("sender bind failed");
    let send_addr = driver.udp_local_addr(&send).expect("sender addr failed");
    let seg_li = vec![b"ab".to_vec(), b"cde".to_vec()];
    let (res, _seg_li) = block_on(driver, driver.udp_send_vec_to(&send, seg_li, recv_addr));
    assert_eq!(res.expect("scatter datagram send failed"), 5);

    let dst_li = vec![vec![0u8; 2], vec![0u8; 3]];
    let (res, dst_li) = block_on(driver, driver.udp_recv_vec_from(&recv, dst_li));
    let (len, peer) = res.expect("scatter datagram receive failed");
    assert_eq!(len, 5, "datagram length mismatch");
    assert_eq!(peer, send_addr, "peer mismatch");
    let got: Vec<u8> = dst_li.into_iter().flatten().collect();
    assert_eq!(got, b"abcde", "scatter datagram payload changed");
  });
}

/// `SCM_RIGHTS` passes descriptors atomically with the payload.
#[test]
fn uds_handle_pass() {
  run_both(|driver, dir| {
    let path = dir.join("pass.sock");
    let listener = driver.uds_bind(view(&path)).expect("uds bind failed");
    driver.uds_listen(&listener, 4).expect("uds listen failed");
    let client = block_on(driver, driver.uds_connect(view(&path))).expect("uds connect failed");
    let unbound =
      block_on(driver, driver.uds_accept_unbound(&listener)).expect("uds accept failed");
    let server = driver.sock_adopt(unbound).expect("uds adoption failed");

    let pipe_li = pipe_pair();
    let share = mem_fd(b"shared");
    let handle_li = [share.as_raw_fd(), pipe_li[0].as_raw_fd()];
    let payload = b"handles";
    let (res, _payload) = block_on(
      driver,
      driver.uds_send_with_handle(&client, payload.to_vec(), &handle_li),
    );
    assert_eq!(res.expect("handle send failed"), payload.len());

    let mut out_handle_li = Vec::new();
    let (res, got) = block_on(
      driver,
      driver.uds_recv_with_handle(&server, vec![0u8; 64], &mut out_handle_li),
    );
    let got_len = res.expect("handle receive failed");
    assert_eq!(&got[..got_len], payload, "payload bytes changed");
    assert_eq!(
      out_handle_li.len(),
      handle_li.len(),
      "descriptor count mismatch"
    );
    for &fd in &out_handle_li {
      // SAFETY: `F_GETFD` only reads the descriptor flags.
      let flag = unsafe { fcntl(fd, F_GETFD) };
      assert!(flag >= 0, "received descriptor {fd} is closed");
      assert!(
        flag & FD_CLOEXEC != 0,
        "received descriptor {fd} is not close-on-exec"
      );
    }

    let recv_share = own(out_handle_li[0]);
    let recv_read = own(out_handle_li[1]);
    let mut share_buf = [0u8; 6];
    // SAFETY: `share_buf` is writable and `recv_share` is an open `memfd`.
    let read_len = unsafe {
      pread(
        recv_share.as_raw_fd(),
        share_buf.as_mut_ptr().cast::<c_void>(),
        share_buf.len(),
        0,
      )
    };
    assert_eq!(read_len as usize, share_buf.len(), "memfd read failed");
    assert_eq!(&share_buf, b"shared", "memfd contents changed");

    // SAFETY: `pipe_li[1]` is the writable end of the pipe the peer received.
    let wrote = unsafe { write(pipe_li[1].as_raw_fd(), b"ping".as_ptr().cast(), 4) };
    assert_eq!(wrote, 4, "pipe write failed");
    let mut pipe_buf = [0u8; 4];
    // SAFETY: `pipe_buf` is writable and `recv_read` is the received read end.
    let read_len = unsafe {
      read(
        recv_read.as_raw_fd(),
        pipe_buf.as_mut_ptr().cast::<c_void>(),
        pipe_buf.len(),
      )
    };
    assert_eq!(read_len, 4, "pipe read failed");
    assert_eq!(&pipe_buf, b"ping", "pipe contents changed");

    // The kernel rejects an invalid handle with `EBADF`, and the valid handles
    // the caller offered stay open.
    let invalid = [-1 as RawFd];
    let (res, _payload) = block_on(
      driver,
      driver.uds_send_with_handle(&client, b"bad".to_vec(), &invalid),
    );
    let err = res.expect_err("an invalid descriptor was accepted");
    assert_eq!(
      err.raw_os_error(),
      Some(EBADF),
      "wrong error for an invalid handle"
    );
    assert!(is_open(handle_li[0]), "a valid handle was closed");
    assert!(is_open(handle_li[1]), "a valid handle was closed");

    let too_many = vec![-1 as RawFd; MAX_PASS_FD + 1];
    let (res, _payload) = block_on(
      driver,
      driver.uds_send_with_handle(&client, b"bad".to_vec(), &too_many),
    );
    let err = res.expect_err("an oversized descriptor list was accepted");
    assert_eq!(
      err.kind(),
      io::ErrorKind::InvalidInput,
      "wrong error for an oversized descriptor list"
    );
    assert!(is_open(handle_li[0]), "a valid handle was closed");
    assert!(is_open(handle_li[1]), "a valid handle was closed");
  });
}

#![cfg(all(target_os = "macos", feature = "net", feature = "uds"))]

//! Integration tests for [`NetExtDriver`] options/peek/vec and [`UdsHandlePassDriver`] `SCM_RIGHTS`.

use std::{
  env,
  fs::{self, File},
  io::{ErrorKind, Read, Write},
  mem::{size_of, size_of_val, zeroed},
  os::{
    fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    unix::net::UnixListener as StdUnixListener,
  },
  path::{Path, PathBuf},
  process,
  ptr::copy_nonoverlapping,
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};

use hio_exec::Executor;
use hio_mac::{MacDriver, MacSock};
#[cfg(feature = "udp")]
use hio_trait::UdpDriver;
use hio_trait::{
  Domain, DriverCfg, MAX_PASS_FD, NetDriver, NetExtDriver, PathView, SockCfg, SockKeepAlive,
  SockType, UdsDriver, UdsHandlePassDriver,
};
use libc::{
  CMSG_DATA, CMSG_FIRSTHDR, CMSG_LEN, CMSG_SPACE, F_GETFD, FD_CLOEXEC, SCM_RIGHTS, SOL_SOCKET,
  c_uint, c_void, fcntl, iovec, msghdr, pipe, sendmsg,
};

mod support;

use support::{open_fd_cnt, process_guard};

/// Backlog used by test UDS listeners.
const LISTEN_BACKLOG: i32 = 8;

/// Descriptor count sent in the `MSG_CTRUNC` test (1 past Darwin's 512B 125-fd capacity).
const TRUNC_FD_CNT: usize = 126;
#[expect(
  clippy::disallowed_types,
  reason = "integration tests generate unique temporary directory suffixes"
)]
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Borrows `path` as the contract view.
fn vp<T: AsRef<Path> + ?Sized>(path: &T) -> PathView<'_> {
  PathView::from(path.as_ref())
}

/// Opens a pipe and wraps its read and write ends safely.
fn pipe_pair() -> (OwnedFd, File) {
  let mut raw_li = [0; 2];
  // SAFETY: `raw_li` has two writable slots and a successful `pipe` initializes both.
  assert_eq!(unsafe { pipe(raw_li.as_mut_ptr()) }, 0);
  // SAFETY: fresh descriptors created by `pipe` and owned solely here.
  unsafe {
    (
      OwnedFd::from_raw_fd(raw_li[0]),
      File::from_raw_fd(raw_li[1]),
    )
  }
}

/// Opens a connected UDS stream pair `(listener, client, server)` at `path`.
async fn uds_pair(driver: &MacDriver, path: &Path) -> (MacSock, MacSock, MacSock) {
  let listener = driver.uds_bind(vp(path)).expect("bind");
  driver
    .uds_listen(&listener, LISTEN_BACKLOG)
    .expect("listen");
  let client = driver.uds_connect(vp(path)).await.expect("connect");
  let unbound = driver.uds_accept_unbound(&listener).await.expect("accept");
  let server = driver.sock_adopt(unbound).expect("adopt");
  (listener, client, server)
}

/// Closes every socket in `sock_li`.
async fn close_sock_li(driver: &MacDriver, sock_li: impl IntoIterator<Item = MacSock>) {
  for sock in sock_li {
    driver.sock_close(sock).await.expect("close sock");
  }
}

/// Serializes `handle_li` into `ctrl` as one `SCM_RIGHTS` message of any length.
///
/// The production helper bounds the descriptor count; the truncation test
/// needs a message larger than the receiver's control buffer.
fn write_oversized_rights(msg: &mut msghdr, ctrl: &mut [u64], handle_li: &[RawFd]) {
  let byte_len = size_of_val(handle_li);
  // SAFETY: `byte_len` of a test descriptor list fits `c_uint`.
  let space = unsafe { CMSG_SPACE(byte_len as c_uint) } as usize;
  ctrl[..space.div_ceil(size_of::<u64>())].fill(0);
  msg.msg_control = ctrl.as_mut_ptr().cast::<c_void>();
  msg.msg_controllen = space as _;
  // SAFETY: `msg.msg_control` names `space` writable word-aligned bytes.
  unsafe {
    let hdr = CMSG_FIRSTHDR(&raw const *msg);
    (*hdr).cmsg_level = SOL_SOCKET;
    (*hdr).cmsg_type = SCM_RIGHTS;
    (*hdr).cmsg_len = CMSG_LEN(byte_len as c_uint) as _;
    copy_nonoverlapping(handle_li.as_ptr().cast::<u8>(), CMSG_DATA(hdr), byte_len);
  }
}

/// Sends a 1-byte payload with `handle_li` over `fd`.
fn send_oversized_rights(fd: RawFd, handle_li: &[RawFd]) {
  // SAFETY: the descriptor byte count of the test list fits `c_uint`.
  let space = unsafe { CMSG_SPACE(size_of_val(handle_li) as c_uint) } as usize;
  let mut cbuf = vec![0u64; space.div_ceil(size_of::<u64>())];
  let mut byte = [b'T'; 1];
  let mut iov = iovec {
    iov_base: byte.as_mut_ptr().cast::<c_void>(),
    iov_len: 1,
  };
  // SAFETY: zeroed `msghdr` POD before assigning valid pointers and lengths.
  let mut msg: msghdr = unsafe { zeroed() };
  msg.msg_iov = &raw mut iov;
  msg.msg_iovlen = 1;
  write_oversized_rights(&mut msg, &mut cbuf, handle_li);
  // SAFETY: `msg`, `iov`, and `cbuf` remain live across `sendmsg`.
  assert_eq!(unsafe { sendmsg(fd, &raw const msg, 0) }, 1);
}

struct TempDir {
  dir: PathBuf,
}

impl TempDir {
  fn new(tag: &str) -> Self {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = env::temp_dir().join(format!("hio_mac_net_ext_{}_{tag}_{seq}", process::id()));
    fs::create_dir_all(&dir).expect("create temp dir");
    Self { dir }
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

#[test]
fn sock_opt_keepalive_linger_broadcast_ttl_fionread_peek() {
  let _guard = process_guard();
  let tmp = TempDir::new("opts");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  exec.block_on(async {
    // Verify stream options on TCP socket.
    let unbound_tcp = exec
      .driver()
      .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
      .expect("open tcp");
    let tcp_sock = exec.driver().sock_adopt(unbound_tcp).expect("adopt tcp");
    exec
      .driver()
      .set_keepalive(
        &tcp_sock,
        SockKeepAlive {
          enabled: true,
          idle_sec: 15,
          interval_sec: 3,
          probe_cnt: None,
        },
      )
      .expect("set keepalive");
    let ka = exec
      .driver()
      .sock_keepalive(&tcp_sock)
      .expect("get keepalive");
    assert!(ka.enabled);
    assert_eq!(ka.idle_sec, 15);
    assert_eq!(ka.interval_sec, 3);

    exec
      .driver()
      .set_linger(&tcp_sock, Some(Duration::from_secs(2)))
      .expect("set linger");
    assert_eq!(
      exec.driver().sock_linger(&tcp_sock).expect("get linger"),
      Some(Duration::from_secs(2))
    );
    exec
      .driver()
      .set_linger(&tcp_sock, None)
      .expect("disable linger");
    assert_eq!(
      exec.driver().sock_linger(&tcp_sock).expect("get disabled"),
      None
    );

    exec.driver().set_ip_ttl(&tcp_sock, 42).expect("set ip ttl");
    assert_eq!(exec.driver().sock_ip_ttl(&tcp_sock).expect("get ttl"), 42);
    exec.driver().sock_close(tcp_sock).await.expect("close tcp");

    // Verify UDP broadcast opt.
    let unbound_udp = exec
      .driver()
      .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
      .expect("open udp");
    let udp_sock = exec.driver().sock_adopt(unbound_udp).expect("adopt udp");
    exec
      .driver()
      .set_broadcast(&udp_sock, true)
      .expect("set broadcast");
    assert!(
      exec
        .driver()
        .sock_broadcast(&udp_sock)
        .expect("get broadcast")
    );
    exec.driver().sock_close(udp_sock).await.expect("close udp");

    // Verify FIONREAD + MSG_PEEK preserves receive cursor over UDS pair.
    let (listener, client, server) = uds_pair(exec.driver(), &tmp.dir.join("peek.sock")).await;
    let (w_res, _) = exec
      .driver()
      .uds_send(&client, b"hello_peek".to_vec())
      .await;
    assert_eq!(w_res.expect("send"), 10);

    let (p_res, p_buf) = exec.driver().sock_recv_peek(&server, vec![0u8; 5]).await;
    assert_eq!(p_res.expect("peek"), 5);
    assert_eq!(&p_buf, b"hello");

    let avail = exec.driver().sock_fionread(&server).expect("fionread");
    assert_eq!(avail, 10);

    let (r_res, r_buf) = exec.driver().uds_recv(&server, vec![0u8; 16]).await;
    assert_eq!(r_res.expect("recv"), 10);
    assert_eq!(&r_buf, b"hello_peek");

    close_sock_li(exec.driver(), [client, server, listener]).await;
  });
}

#[cfg(feature = "udp")]
#[test]
fn udp_scatter_gather_vec_roundtrip() {
  let _guard = process_guard();
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  exec.block_on(async {
    let srv_u = exec
      .driver()
      .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
      .expect("open");
    let cli_u = exec
      .driver()
      .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
      .expect("open");
    let srv = exec.driver().sock_adopt(srv_u).expect("adopt srv");
    let cli = exec.driver().sock_adopt(cli_u).expect("adopt cli");

    exec
      .driver()
      .udp_bind(&srv, "127.0.0.1:0".parse().expect("addr"))
      .expect("bind");
    let dst = exec.driver().udp_local_addr(&srv).expect("local addr");

    let chunk_li = vec![b"PART1-".to_vec(), b"PART2".to_vec()];
    let (s_res, _) = exec.driver().udp_send_vec_to(&cli, chunk_li, dst).await;
    assert_eq!(s_res.expect("send vec"), 11);

    let r_buf_li = vec![vec![0u8; 6], vec![0u8; 8]];
    let (r_res, r_buf_li) = exec.driver().udp_recv_vec_from(&srv, r_buf_li).await;
    let (n, _peer) = r_res.expect("recv vec");
    assert_eq!(n, 11);
    assert_eq!(&r_buf_li[0], b"PART1-");
    assert_eq!(&r_buf_li[1], b"PART2");

    close_sock_li(exec.driver(), [cli, srv]).await;
  });
}

#[test]
fn uds_pass_multi_fd_cloexec() {
  let _guard = process_guard();
  let tmp = TempDir::new("pass");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  exec.block_on(async {
    let (listener, client, server) = uds_pair(exec.driver(), &tmp.dir.join("pass.sock")).await;
    let (rd_a, mut wr_a) = pipe_pair();
    let (rd_b, mut wr_b) = pipe_pair();
    let send_handle_li = [rd_a.as_raw_fd(), rd_b.as_raw_fd()];

    let (s_res, _) = exec
      .driver()
      .uds_send_with_handle(&client, b"fds!".to_vec(), &send_handle_li)
      .await;
    assert_eq!(s_res.expect("send handles"), 4);

    let mut recv_handle_li = Vec::new();
    let (r_res, r_buf) = exec
      .driver()
      .uds_recv_with_handle(&server, vec![0u8; 16], &mut recv_handle_li)
      .await;
    assert_eq!(r_res.expect("recv handles"), 4);
    assert_eq!(&r_buf, b"fds!");
    assert_eq!(recv_handle_li.len(), 2);

    // Verify FD_CLOEXEC set on received descriptors and data transfers across them cleanly.
    wr_a.write_all(b"A").expect("write a");
    wr_b.write_all(b"B").expect("write b");
    for (fd, expected) in [(recv_handle_li[0], b"A"), (recv_handle_li[1], b"B")] {
      // SAFETY: `fd` is an open received descriptor owned here.
      let flag = unsafe { fcntl(fd, F_GETFD) };
      assert_ne!(flag & FD_CLOEXEC, 0, "received fd missing FD_CLOEXEC");
      // SAFETY: transferring ownership of `fd` to `File` for read + drop.
      let mut rx_file = unsafe { File::from_raw_fd(fd) };
      let mut one = [0u8; 1];
      rx_file.read_exact(&mut one).expect("read passed pipe");
      assert_eq!(&one, expected);
    }

    drop((rd_a, wr_a, rd_b, wr_b));
    close_sock_li(exec.driver(), [client, server, listener]).await;
  });
}

#[test]
fn uds_pass_empty_handle_roundtrip() {
  let _guard = process_guard();
  let tmp = TempDir::new("empty_pass");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  exec.block_on(async {
    let (listener, client, server) = uds_pair(exec.driver(), &tmp.dir.join("empty.sock")).await;
    let (s_res, _) = exec
      .driver()
      .uds_send_with_handle(&client, b"plain".to_vec(), &[])
      .await;
    assert_eq!(s_res.expect("send without handles"), 5);

    let mut recv_handle_li = Vec::new();
    let (r_res, r_buf) = exec
      .driver()
      .uds_recv_with_handle(&server, vec![0u8; 16], &mut recv_handle_li)
      .await;
    assert_eq!(r_res.expect("recv without handles"), 5);
    assert_eq!(&r_buf, b"plain");
    assert!(recv_handle_li.is_empty());

    close_sock_li(exec.driver(), [client, server, listener]).await;
  });
}

#[test]
fn uds_pass_max_batch_leak_free() {
  let _guard = process_guard();
  let tmp = TempDir::new("batch64");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  let base_cnt = open_fd_cnt();
  {
    let (b_rd, b_wr) = pipe_pair();
    let batch_handle_li = [b_rd.as_raw_fd(); MAX_PASS_FD];
    exec.block_on(async {
      let (listener, cli, srv) = uds_pair(exec.driver(), &tmp.dir.join("batch64.sock")).await;
      let (s_res, _) = exec
        .driver()
        .uds_send_with_handle(&cli, b"64".to_vec(), &batch_handle_li)
        .await;
      assert_eq!(s_res.expect("send 64"), 2);
      let mut got_li = Vec::new();
      let (r_res, r_buf) = exec
        .driver()
        .uds_recv_with_handle(&srv, vec![0u8; 8], &mut got_li)
        .await;
      assert_eq!(r_res.expect("recv 64"), 2);
      assert_eq!(&r_buf, b"64");
      assert_eq!(got_li.len(), MAX_PASS_FD);
      for fd in got_li {
        // SAFETY: `fd` is a newly received open descriptor transferred cleanly.
        let _owned = unsafe { OwnedFd::from_raw_fd(fd) };
      }
      close_sock_li(exec.driver(), [cli, srv, listener]).await;
    });
    drop((b_rd, b_wr));
  }
  assert_eq!(open_fd_cnt(), base_cnt, "64-fd pass leaked descriptors");
}

#[test]
fn uds_pass_ctrunc_leak_free() {
  let _guard = process_guard();
  let tmp = TempDir::new("ctrunc");
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);

  // XNU `unp_externalize` allocates all 126 fds in the receiver before truncating
  // the user cmsg buffer to 125 visible slots, so our guard closes all 125
  // visible descriptors without OOB or double-close, leaving at most 1 truncated
  // kernel fd unreachable.
  let base_cnt = open_fd_cnt();
  {
    let trunc_sock = tmp.dir.join("trunc.sock");
    let std_listener = StdUnixListener::bind(&trunc_sock).expect("bind std");
    let (p_rd, p_wr) = pipe_pair();
    let pass_li = vec![p_rd.as_raw_fd(); TRUNC_FD_CNT];

    exec.block_on(async {
      let cli = exec
        .driver()
        .uds_connect(vp(&trunc_sock))
        .await
        .expect("mac connect");
      let (std_srv, _) = std_listener.accept().expect("std accept");
      send_oversized_rights(std_srv.as_raw_fd(), &pass_li);

      let mut out_li = Vec::new();
      let (res, _) = exec
        .driver()
        .uds_recv_with_handle(&cli, vec![0u8; 8], &mut out_li)
        .await;
      assert_eq!(
        res.expect_err("must fail on MSG_CTRUNC").kind(),
        ErrorKind::InvalidData
      );
      assert!(out_li.is_empty());
      close_sock_li(exec.driver(), [cli]).await;
    });
    drop((p_rd, p_wr, std_listener));
  }
  assert!(
    open_fd_cnt() <= base_cnt + 1,
    "MSG_CTRUNC leaked visible descriptors: after={} base={}",
    open_fd_cnt(),
    base_cnt
  );
}

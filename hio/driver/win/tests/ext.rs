#![cfg(all(
  target_os = "windows",
  feature = "fs",
  feature = "net",
  feature = "uds"
))]

//! Integration tests of the Windows extended file, socket and handle-passing
//! layers.
//!
//! The suite pins the observable contracts: metadata of an NTFS entry, mutually
//! exclusive byte-range locks, unaligned scatter/gather file transfers, every
//! extended socket option, non-consuming `FIONREAD` / `MSG_PEEK`, scatter/gather
//! datagrams, and atomic handle transfer both inside one process and across a
//! real child process.

#![expect(
  clippy::disallowed_methods,
  reason = "the test spawns a real child process to exercise handle passing"
)]
use std::{
  env,
  fs::{self, File},
  future::Future,
  io::{Read, Write},
  net::{Ipv4Addr, SocketAddr},
  os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
  path::{Path, PathBuf},
  pin::pin,
  process::{self, Command},
  ptr::{null_mut, without_provenance_mut},
  rc::Rc,
  sync::atomic::{AtomicU64, Ordering},
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_trait::{
  Domain, DriverCfg, ErrorKind, FsDriver, FsExtDriver, IoDriver, MAX_PASS_FD, NetDriver,
  NetExtDriver, OpenOpt, PathView, SockCfg, SockKeepAlive, SockType, TcpDriver, UdpDriver,
  UdsDriver, UdsHandlePassDriver,
};
use hio_win::WinDriver;
use windows_sys::Win32::{
  Foundation::{GetHandleInformation, HANDLE},
  System::Pipes::CreatePipe,
};

/// Wall-clock bound of one asynchronous step.
const TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Listener backlog used by every stream test.
const BACKLOG: i32 = 128;

/// Environment variable naming the parent listener of the cross-process test.
const CROSS_PATH_ENV: &str = "HIO_WIN_EXT_CHILD_PATH";

/// Payload the cross-process child reads from the transferred pipe.
const CROSS_PAYLOAD: &[u8] = b"cross_proc_pass";

/// Payload the same-process receiver reads from the transferred pipe.
const PIPE_PAYLOAD: &[u8] = b"pipe_secret";

/// Bytes of each unaligned scatter/gather file segment.
const FILE_SEG_LEN: [usize; 3] = [5, 7, 11];

/// Offset of the unaligned file transfer.
const FILE_OFF: u64 = 3;

/// Socket handle of the Windows driver.
type Sock = <WinDriver as NetDriver>::Sock;

/// Counter that keeps temporary directory names unique inside one process.
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Borrows a standard path as the byte view the driver contract takes.
fn vp(path: &Path) -> PathView<'_> {
  PathView::try_from(path).expect("test path is valid UTF-8")
}

/// Temporary directory removed when the test ends.
struct TempDir {
  /// Directory owned by this guard.
  path: PathBuf,
}

impl TempDir {
  /// Creates one empty directory named after the test that owns it.
  fn new(tag: &str) -> Self {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("hio_win_ext_{tag}_{}_{seq}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create the temporary directory");
    Self { path }
  }

  /// Root of the directory.
  fn path(&self) -> &Path {
    &self.path
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.path);
  }
}

/// Creates one loop on the calling thread.
fn new_driver() -> Rc<WinDriver> {
  WinDriver::new(&DriverCfg::new())
    .expect("create the Windows driver")
    .0
}

/// Drives `future` on this core until it is ready.
fn block_on<F: Future>(driver: &WinDriver, future: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut future = pin!(future);
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
      return out;
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(!remain.is_zero(), "an operation exceeded the test deadline");
    driver.submit_wait(Some(remain)).expect("drive the loop");
  }
}

/// Opens an empty file for reading and writing.
fn create_rw(driver: &WinDriver, path: &Path) -> <WinDriver as FsDriver>::File {
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true);
  block_on(driver, driver.file_open(vp(path), opt)).expect("open the temporary file")
}

/// Creates one bound IPv4 datagram socket on the loopback interface.
fn bind_udp(driver: &WinDriver) -> Sock {
  let unbound = driver
    .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
    .expect("open a datagram socket");
  let sock = driver
    .sock_adopt(unbound)
    .expect("adopt the datagram socket");
  driver
    .udp_bind(&sock, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
    .expect("bind the datagram socket");
  sock
}

/// Creates one connected TCP loopback pair.
fn tcp_pair(driver: &WinDriver) -> (Sock, Sock) {
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open the listener");
  let listener = driver.sock_adopt(unbound).expect("adopt the listener");
  driver
    .tcp_bind(&listener, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
    .expect("bind the listener");
  driver.tcp_listen(&listener, BACKLOG).expect("listen");
  let addr = driver
    .tcp_local_addr(&listener)
    .expect("read the listener address");

  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open the client");
  let client = driver.sock_adopt(unbound).expect("adopt the client");
  block_on(driver, driver.tcp_connect(&client, addr)).expect("connect the client");
  let (unbound, _peer) =
    block_on(driver, driver.tcp_accept_unbound(&listener)).expect("accept the client");
  let server = driver.sock_adopt(unbound).expect("adopt the server");
  (client, server)
}

/// Creates one connected local stream pair listening at `path`.
fn uds_pair(driver: &WinDriver, path: &Path) -> (Sock, Sock) {
  let listener = driver.uds_bind(vp(path)).expect("bind the listener");
  driver.uds_listen(&listener, BACKLOG).expect("listen");
  let client = block_on(driver, driver.uds_connect(vp(path))).expect("connect the client");
  let unbound = block_on(driver, driver.uds_accept_unbound(&listener)).expect("accept the client");
  let server = driver.sock_adopt(unbound).expect("adopt the server");
  (client, server)
}

/// Creates one anonymous pipe whose handles are owned by the caller.
fn make_pipe() -> (OwnedHandle, OwnedHandle) {
  let mut read: HANDLE = null_mut();
  let mut write: HANDLE = null_mut();
  // SAFETY: `read` and `write` are two writable handle slots, the attribute
  // pointer is null for default attributes, and a success returns two fresh
  // handles owned by this call.
  let ok = unsafe { CreatePipe(&raw mut read, &raw mut write, null_mut(), 0) };
  assert_ne!(ok, 0, "create the anonymous pipe");
  // SAFETY: `read` and `write` were just returned by `CreatePipe` and no other
  // owner exists yet.
  unsafe {
    (
      OwnedHandle::from_raw_handle(read),
      OwnedHandle::from_raw_handle(write),
    )
  }
}

#[test]
fn fs_stat_reports_windows_metadata() {
  let dir = TempDir::new("stat");
  let path = dir.path().join("data.bin");
  fs::write(&path, b"hello").expect("write the file");
  let driver = new_driver();

  let st = block_on(&driver, driver.fs_stat(vp(&path))).expect("stat the file");
  assert!(st.is_file, "a regular file must report itself as a file");
  assert!(
    !st.is_dir,
    "a regular file must not report itself as a directory"
  );
  assert_eq!(st.size, 5, "the size must match the written payload");
  assert_ne!(st.ino, 0, "a file identifier must be reported");
  assert!(
    st.nlink >= 1,
    "a regular file must have at least one link, got {}",
    st.nlink
  );
  assert!(
    st.birthtime_ns.is_some(),
    "NTFS reports a creation time for a directory entry"
  );

  let dir_st = block_on(&driver, driver.fs_stat(vp(dir.path()))).expect("stat the directory");
  assert!(
    dir_st.is_dir,
    "a directory must report itself as a directory"
  );
  assert!(
    dir_st.birthtime_ns.is_some(),
    "NTFS reports a creation time for a directory"
  );
}

#[test]
fn file_lock_conflict_and_release() {
  let dir = TempDir::new("lock");
  let path = dir.path().join("lock.bin");
  fs::write(&path, [0u8; 64]).expect("write the locked file");
  let driver = new_driver();
  let first = create_rw(&driver, &path);
  let second = create_rw(&driver, &path);

  let locked = block_on(&driver, driver.file_try_lock_range(&first, 0, 16, true))
    .expect("lock the first handle");
  assert!(locked, "an uncontended exclusive lock must succeed");

  let conflicted = block_on(&driver, driver.file_try_lock_range(&second, 0, 16, true))
    .expect("probe the conflicting lock");
  assert!(
    !conflicted,
    "a second handle must observe the exclusive conflict"
  );

  block_on(&driver, driver.file_unlock_range(&first, 0, 16)).expect("unlock the first handle");
  let relocked = block_on(&driver, driver.file_try_lock_range(&second, 0, 16, true))
    .expect("lock the second handle after release");
  assert!(
    relocked,
    "the range must lock once the first holder released it"
  );
  block_on(&driver, driver.file_unlock_range(&second, 0, 16)).expect("unlock the second handle");
}

#[test]
fn file_vectored_unaligned_roundtrip() {
  let dir = TempDir::new("vec");
  let path = dir.path().join("vec.bin");
  let driver = new_driver();
  let file = create_rw(&driver, &path);

  let payload = b"alphabeta-gammadelta".to_vec();
  let write_li = vec![
    payload[..5].to_vec(),
    payload[5..15].to_vec(),
    payload[15..].to_vec(),
  ];
  let (res, _write_li) = block_on(&driver, driver.file_writev_at(&file, write_li, FILE_OFF));
  assert_eq!(res.expect("write the scatter/gather vector"), payload.len());

  let read_li = FILE_SEG_LEN
    .iter()
    .map(|len| vec![0u8; *len])
    .collect::<Vec<_>>();
  let (res, read_li) = block_on(&driver, driver.file_readv_at(&file, read_li, FILE_OFF));
  let total = res.expect("read the scatter/gather vector");
  assert_eq!(total, payload.len());

  let mut got = Vec::with_capacity(total);
  let mut remain = total;
  for seg in &read_li {
    let take = remain.min(seg.len());
    got.extend_from_slice(&seg[..take]);
    remain -= take;
  }
  assert_eq!(remain, 0, "every reported byte must belong to a segment");
  assert_eq!(got, payload, "the unaligned vector must round-trip exactly");
}

#[test]
fn net_ext_option_roundtrip() {
  let driver = new_driver();

  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open a stream socket");
  let stream = driver.sock_adopt(unbound).expect("adopt the stream socket");

  let cfg = SockKeepAlive {
    enabled: true,
    idle_sec: 30,
    interval_sec: 5,
    probe_cnt: None,
  };
  driver
    .set_keepalive(&stream, cfg)
    .expect("enable keep-alive");
  let got = driver
    .sock_keepalive(&stream)
    .expect("read the keep-alive schedule");
  assert!(got.enabled, "keep-alive must be enabled");
  assert_eq!(got.idle_sec, 30, "the idle delay must round-trip");
  assert_eq!(got.interval_sec, 5, "the probe interval must round-trip");

  driver
    .set_linger(&stream, Some(Duration::from_secs(3)))
    .expect("set the linger timeout");
  assert_eq!(
    driver
      .sock_linger(&stream)
      .expect("read the linger timeout"),
    Some(Duration::from_secs(3)),
    "the linger timeout must round-trip"
  );
  driver
    .set_linger(&stream, None)
    .expect("clear the linger timeout");
  assert_eq!(
    driver
      .sock_linger(&stream)
      .expect("read the cleared linger"),
    None,
    "clearing linger must round-trip"
  );

  let unbound = driver
    .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
    .expect("open a datagram socket");
  let dgram = driver
    .sock_adopt(unbound)
    .expect("adopt the datagram socket");
  driver
    .set_broadcast(&dgram, true)
    .expect("enable broadcast");
  assert!(
    driver
      .sock_broadcast(&dgram)
      .expect("read the broadcast setting"),
    "broadcast must round-trip"
  );
  driver.set_ip_ttl(&dgram, 42).expect("set the hop limit");
  assert_eq!(
    driver.sock_ip_ttl(&dgram).expect("read the hop limit"),
    42,
    "the hop limit must round-trip"
  );

  driver
    .udp_bind(&dgram, SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)))
    .expect("bind the datagram socket");
  let group = Ipv4Addr::new(239, 1, 2, 3);
  let iface = Ipv4Addr::UNSPECIFIED;
  driver
    .sock_join_multicast_v4(&dgram, group, iface)
    .expect("join the multicast group");
  driver
    .sock_leave_multicast_v4(&dgram, group, iface)
    .expect("leave the multicast group");
}

#[test]
fn sock_fionread_and_peek_preserve_cursor() {
  let driver = new_driver();
  let (client, server) = tcp_pair(&driver);

  let payload = b"peek-payload".to_vec();
  let (res, _sent) = block_on(&driver, driver.tcp_send(&client, payload.clone()));
  assert_eq!(res.expect("send the payload"), payload.len());

  // Loopback delivery may trail the send completion by one scheduling turn, so
  // the queue is observed up to the test deadline.
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    let avail = driver.sock_fionread(&server).expect("read FIONREAD");
    if avail == payload.len() {
      break;
    }
    assert!(
      Instant::now() < deadline,
      "FIONREAD never reported the queued payload, saw {avail}"
    );
    driver
      .submit_wait(Some(Duration::from_millis(5)))
      .expect("drive the loop");
  }

  let (res, peeked) = block_on(&driver, driver.sock_recv_peek(&server, vec![0u8; 32]));
  let peeked_len = res.expect("peek the payload");
  assert_eq!(&peeked[..peeked_len], &payload[..]);
  assert_eq!(
    driver
      .sock_fionread(&server)
      .expect("read FIONREAD after peek"),
    payload.len(),
    "a peek must not consume the queued bytes"
  );

  let (res, received) = block_on(&driver, driver.tcp_recv(&server, vec![0u8; 32]));
  let received_len = res.expect("receive the payload");
  assert_eq!(received_len, payload.len());
  assert_eq!(&received[..received_len], &payload[..]);
  assert_eq!(
    driver
      .sock_fionread(&server)
      .expect("read FIONREAD after receive"),
    0,
    "a real receive must drain the queue"
  );
}

#[test]
fn udp_scatter_gather_datagram() {
  let driver = new_driver();
  let client = bind_udp(&driver);
  let server = bind_udp(&driver);
  let client_addr = driver
    .udp_local_addr(&client)
    .expect("read the client address");
  let server_addr = driver
    .udp_local_addr(&server)
    .expect("read the server address");

  let payload = b"alphabeta-gammadelta".to_vec();
  let send_li = vec![
    payload[..5].to_vec(),
    payload[5..15].to_vec(),
    payload[15..].to_vec(),
  ];
  let (res, _send_li) = block_on(
    &driver,
    driver.udp_send_vec_to(&client, send_li, server_addr),
  );
  assert_eq!(res.expect("send the datagram"), payload.len());

  let recv_li = FILE_SEG_LEN
    .iter()
    .map(|len| vec![0u8; *len])
    .collect::<Vec<_>>();
  let (res, recv_li) = block_on(&driver, driver.udp_recv_vec_from(&server, recv_li));
  let (total, from) = res.expect("receive the datagram");
  assert_eq!(total, payload.len());
  assert_eq!(from, client_addr, "the source address must be the client");

  let mut got = Vec::with_capacity(total);
  let mut remain = total;
  for seg in &recv_li {
    let take = remain.min(seg.len());
    got.extend_from_slice(&seg[..take]);
    remain -= take;
  }
  assert_eq!(remain, 0, "every reported byte must belong to a segment");
  assert_eq!(got, payload, "the datagram must round-trip exactly");
}

#[test]
fn uds_handle_pass_same_process() {
  let dir = TempDir::new("pass");
  let path = dir.path().join("s");
  let driver = new_driver();
  let (client, server) = uds_pair(&driver, &path);

  let (pipe_read, pipe_write) = make_pipe();
  {
    let mut writer = File::from(pipe_write);
    writer.write_all(PIPE_PAYLOAD).expect("write the pipe");
  }
  let source = pipe_read.as_raw_handle();
  let mut out_handle_li = Vec::new();
  let (res, _payload) = block_on(
    &driver,
    driver.uds_send_with_handle(&client, b"go".to_vec(), &[source]),
  );
  assert_eq!(res.expect("send the file handle"), 2);

  let (res, _payload) = block_on(
    &driver,
    driver.uds_recv_with_handle(&server, vec![0u8; 8], &mut out_handle_li),
  );
  assert_eq!(res.expect("receive the frame"), 2);
  assert_eq!(out_handle_li.len(), 1, "one handle must arrive");
  // The source handle must outlive the transfer: the receiver duplicates it out
  // of this process's handle table.
  drop(pipe_read);

  // SAFETY: the driver transferred exclusive ownership of one live pipe handle.
  let mut reader = unsafe { File::from_raw_handle(out_handle_li[0]) };
  let mut got = Vec::new();
  reader
    .read_to_end(&mut got)
    .expect("read the transferred pipe");
  assert_eq!(
    got, PIPE_PAYLOAD,
    "the transferred handle must read the pipe"
  );
}

#[test]
fn uds_handle_pass_rejects_bad_input() {
  let dir = TempDir::new("badpass");
  let path = dir.path().join("s");
  let driver = new_driver();
  let (client, _server) = uds_pair(&driver, &path);
  let (pipe_read, _pipe_write) = make_pipe();
  let valid = pipe_read.as_raw_handle();

  let null: HANDLE = null_mut();
  let (res, _) = block_on(
    &driver,
    driver.uds_send_with_handle(&client, b"x".to_vec(), &[valid, null]),
  );
  assert_eq!(
    res.expect_err("a null handle must be rejected").kind(),
    ErrorKind::InvalidInput
  );

  let bogus: HANDLE = without_provenance_mut(0xDEAD_BEEF);
  let (res, _) = block_on(
    &driver,
    driver.uds_send_with_handle(&client, b"x".to_vec(), &[valid, bogus]),
  );
  assert!(
    res.is_err(),
    "a value that is not an open handle must be rejected"
  );

  let too_many = vec![valid; MAX_PASS_FD + 1];
  let (res, _) = block_on(
    &driver,
    driver.uds_send_with_handle(&client, b"x".to_vec(), &too_many),
  );
  assert_eq!(
    res
      .expect_err("an oversize handle list must be rejected")
      .kind(),
    ErrorKind::InvalidInput
  );

  let mut flag: u32 = 0;
  // SAFETY: `valid` is the live source handle created above, and the call only
  // reads its handle table entry and writes one flag word.
  let still_open = unsafe { GetHandleInformation(valid, &raw mut flag) };
  assert_ne!(
    still_open, 0,
    "a rejected send must never close the caller's source handle"
  );
}

#[test]
fn uds_handle_pass_cross_process() {
  let dir = TempDir::new("xproc");
  let path = dir.path().join("s");
  let driver = new_driver();
  let listener = driver.uds_bind(vp(&path)).expect("bind the child listener");
  driver.uds_listen(&listener, BACKLOG).expect("listen");

  let mut child = Command::new(env::current_exe().expect("locate the test binary"))
    .arg("--exact")
    .arg("child_entry")
    .arg("--ignored")
    .arg("--nocapture")
    .env(CROSS_PATH_ENV, &path)
    .spawn()
    .expect("spawn the child test");

  let unbound = block_on(&driver, driver.uds_accept_unbound(&listener)).expect("accept the child");
  let server = driver.sock_adopt(unbound).expect("adopt the child socket");

  let (pipe_read, pipe_write) = make_pipe();
  {
    let mut writer = File::from(pipe_write);
    writer.write_all(CROSS_PAYLOAD).expect("write the pipe");
  }
  let source = pipe_read.as_raw_handle();
  let (res, _payload) = block_on(
    &driver,
    driver.uds_send_with_handle(&server, b"go".to_vec(), &[source]),
  );
  assert_eq!(res.expect("send the file handle to the child"), 2);

  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Some(status) = child.try_wait().expect("poll the child") {
      assert!(
        status.success(),
        "the child must read the transferred handle and exit cleanly: {status:?}"
      );
      break;
    }
    if Instant::now() >= deadline {
      let _ = child.kill();
      panic!("the child did not finish within the test deadline");
    }
    thread::sleep(Duration::from_millis(10));
  }
  // The child duplicates the handle out of this process, so the source must
  // stay open until the transfer completed on its side.
  drop(pipe_read);
}

#[test]
#[ignore = "spawned as child for uds handle passing"]
fn child_entry() {
  let path = env::var(CROSS_PATH_ENV).expect("the parent sets the listener path");
  let driver = new_driver();
  let sock = block_on(&driver, driver.uds_connect(vp(Path::new(&path))))
    .expect("connect to the parent listener");

  let mut handle_li = Vec::new();
  let (res, _payload) = block_on(
    &driver,
    driver.uds_recv_with_handle(&sock, vec![0u8; 8], &mut handle_li),
  );
  assert_eq!(res.expect("receive the frame"), 2);
  assert_eq!(handle_li.len(), 1, "one handle must arrive");

  // SAFETY: the parent kept exactly one live pipe handle open for this transfer
  // and the receiver duplicated it into this process with exclusive ownership.
  let mut reader = unsafe { File::from_raw_handle(handle_li[0]) };
  let mut got = Vec::new();
  reader
    .read_to_end(&mut got)
    .expect("read the transferred pipe");
  assert_eq!(
    got, CROSS_PAYLOAD,
    "the cross-process handle must read the pipe"
  );
}

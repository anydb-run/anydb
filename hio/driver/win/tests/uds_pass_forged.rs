#![cfg(all(target_os = "windows", feature = "uds"))]
#![expect(
  clippy::disallowed_methods,
  reason = "the test spawns a real child process to forge a handle frame"
)]

//! Integration test of the Windows handle-passing frame boundary.
//!
//! A child process writes a frame whose handle field names a live handle of the
//! parent. The receiver must resolve that value inside the sender's handle
//! table, so the frame has to be rejected instead of closing or adopting the
//! parent's handle. The test pins the observable contract: the forged frame
//! reports invalid data, the named handle stays open, and the very next frame
//! on the same stream still arrives with a working handle.

use std::{
  env,
  fs::{self, File},
  future::Future,
  io::{Read, Write},
  os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
  path::{Path, PathBuf},
  pin::pin,
  process::{self, Command},
  ptr::null_mut,
  rc::Rc,
  str,
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_trait::{
  DriverCfg, ErrorKind, IoDriver, NetDriver, PathView, UdsDriver, UdsHandlePassDriver,
};
use hio_win::WinDriver;
use windows_sys::Win32::{
  Foundation::{CloseHandle, DUPLICATE_SAME_ACCESS, DuplicateHandle, GetHandleInformation, HANDLE},
  System::{
    Pipes::CreatePipe,
    Threading::{GetCurrentProcess, GetProcessHandleCount, OpenProcess, PROCESS_DUP_HANDLE},
  },
};

/// Wall-clock bound of one asynchronous step.
const TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Listener backlog of the forged-frame listener.
const BACKLOG: i32 = 128;

/// Environment variable naming the parent listener of the child.
const FORGE_PATH_ENV: &str = "HIO_WIN_FORGE_PATH";

/// Environment variable carrying the pid of the parent process.
const FORGE_PARENT_ENV: &str = "HIO_WIN_FORGE_PARENT";

/// Frame marker the receiver expects.
const PASS_FRAME_MAGIC: u32 = 0x5149_4F50;

/// Bytes of the frame header: magic, handle count, payload length, reserved.
const HDR_LEN: usize = 16;

/// Bytes one handle value occupies in a frame.
const HANDLE_WIRE_LEN: usize = 8;

/// Capacity of every receive buffer of this test.
const RECV_CAP: usize = 16;

/// Pipes the parent keeps open to lift its next free handle slot.
///
/// The child injects a handle into this process and forges the frame with the
/// value it got. Holding this many handles first pushes that value far above
/// anything the child itself allocates, so the forged value is guaranteed to
/// name nothing on the sending side, which is exactly the attack shape.
const SPAN_PIPE_CNT: usize = 32;

/// Payload of the forged frame.
const FORGED_PAYLOAD: &[u8] = b"fake";

/// Payload carried by the legitimate frame after the forged one.
const LEGIT_PAYLOAD: &[u8] = b"after";

/// Payload the child writes into the pipe it transfers.
const PIPE_PAYLOAD: &[u8] = b"forged_ok";

/// Socket handle of the Windows driver.
type Sock = <WinDriver as NetDriver>::Sock;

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

/// Borrows a standard path as the byte view the driver contract takes.
fn vp(path: &Path) -> PathView<'_> {
  PathView::try_from(path).expect("test path is valid UTF-8")
}

/// Path of the listener this test binds, removed on both sides of the run.
fn socket_path(tag: &str) -> PathBuf {
  // Each test binds its own path: the two parent tests run in parallel, and a
  // shared path would let one listener replace the other's socket.
  env::temp_dir().join(format!("hio_win_uds_forge_{}_{tag}.sock", process::id()))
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

/// Whether `handle` names an entry of this process's handle table.
fn is_open(handle: HANDLE) -> bool {
  let mut flag: u32 = 0;
  // SAFETY: the call only reads the table entry of the value it is given and
  // writes one flag word.
  unsafe { GetHandleInformation(handle, &raw mut flag) != 0 }
}

/// Number of handles currently open in this process.
fn handle_count() -> u32 {
  let mut cnt = 0u32;
  // SAFETY: the call only writes one counter word of this process.
  let ok = unsafe { GetProcessHandleCount(GetCurrentProcess(), &raw mut cnt) };
  assert_ne!(ok, 0, "read this process's handle count");
  cnt
}

/// Writes every byte of `data` to `sock`.
fn write_all(driver: &WinDriver, sock: &Sock, data: Vec<u8>) {
  let mut left = data;
  while !left.is_empty() {
    let (res, back) = block_on(driver, driver.uds_send(sock, left));
    let n = res.expect("write to the stream");
    assert_ne!(n, 0, "the peer closed the stream");
    left = back[n..].to_vec();
  }
}

/// Waits for one non-empty read on `sock`.
fn wait_byte(driver: &WinDriver, sock: &Sock) {
  let (res, _back) = block_on(driver, driver.uds_recv(sock, vec![0u8; RECV_CAP]));
  assert_ne!(res.expect("wait for the peer byte"), 0, "the peer closed");
}

/// Reads the decimal handle value the child announces.
fn read_handle_value(driver: &WinDriver, sock: &Sock) -> usize {
  let mut txt = Vec::with_capacity(8);
  loop {
    let (res, byte) = block_on(driver, driver.uds_recv(sock, vec![0u8; 1]));
    assert_eq!(
      res.expect("read the announced handle value"),
      1,
      "the child announced no handle value"
    );
    if byte[0] == b'\n' {
      break;
    }
    txt.push(byte[0]);
  }
  str::from_utf8(&txt)
    .expect("the child announces an ascii value")
    .parse()
    .expect("the child announces a number")
}

/// Builds one frame naming `handle` and carrying `payload`.
///
/// The layout mirrors the sender in `hio_win::uds_pass`: magic, handle count,
/// payload length, reserved word, one handle value, then the payload.
fn forged_frame(handle: u64, payload: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(HDR_LEN + HANDLE_WIRE_LEN + payload.len());
  out.extend_from_slice(&PASS_FRAME_MAGIC.to_le_bytes());
  out.extend_from_slice(&1u32.to_le_bytes());
  out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
  out.extend_from_slice(&0u32.to_le_bytes());
  out.extend_from_slice(&handle.to_le_bytes());
  out.extend_from_slice(payload);
  out
}

/// Duplicates `handle` into the process `pid` and returns the value it got.
///
/// Any same-user process can do this to this process's handle table, which is
/// what makes the forged frame realistic.
fn inject_into(pid: u32, handle: HANDLE) -> HANDLE {
  // SAFETY: `OpenProcess` takes no pointer and returns a fresh handle owned by
  // this call, or null on failure.
  let proc = unsafe { OpenProcess(PROCESS_DUP_HANDLE, 0, pid) };
  assert!(!proc.is_null(), "open the parent for handle duplication");
  let mut dup: HANDLE = null_mut();
  // SAFETY: `handle` is a live handle of this process, `proc` carries
  // `PROCESS_DUP_HANDLE` on the parent, and `dup` receives the new parent-side
  // handle value.
  let ok = unsafe {
    DuplicateHandle(
      GetCurrentProcess(),
      handle,
      proc,
      &raw mut dup,
      0,
      0,
      DUPLICATE_SAME_ACCESS,
    )
  };
  assert_ne!(ok, 0, "duplicate the handle into the parent");
  // SAFETY: `proc` is a fresh handle of this call and the duplicate above does
  // not depend on it.
  let closed = unsafe { CloseHandle(proc) };
  assert_ne!(closed, 0, "close the parent handle");
  dup
}

#[test]
fn forged_frame_is_rejected_and_leaves_the_handle_open() {
  let path = socket_path("forged");
  let _ = fs::remove_file(&path);
  let driver = new_driver();

  // Fill the low half of this process's handle table first: the child injects
  // one handle below and forges its value, which must then be far above every
  // handle the child itself owns.
  let mut span_li: Vec<OwnedHandle> = Vec::with_capacity(SPAN_PIPE_CNT * 2);
  for _ in 0..SPAN_PIPE_CNT {
    let (read, write) = make_pipe();
    span_li.push(read);
    span_li.push(write);
  }

  let listener = driver.uds_bind(vp(&path)).expect("bind the listener");
  driver.uds_listen(&listener, BACKLOG).expect("listen");

  let mut child = Command::new(env::current_exe().expect("locate the test binary"))
    .arg("--exact")
    .arg("forged_child")
    .arg("--ignored")
    .arg("--nocapture")
    .env(FORGE_PATH_ENV, &path)
    .env(FORGE_PARENT_ENV, process::id().to_string())
    .spawn()
    .expect("spawn the child test");

  let unbound = block_on(&driver, driver.uds_accept_unbound(&listener)).expect("accept the child");
  let server = driver.sock_adopt(unbound).expect("adopt the child socket");

  // The child duplicated one of its own handles into this process and forged
  // the frame with the value it received. That value is live here and names
  // nothing on the sending side: no receiver may close it.
  let victim = read_handle_value(&driver, &server);
  let victim_raw: HANDLE = victim as HANDLE;

  let mut handle_li = Vec::new();
  let (res, _payload) = block_on(
    &driver,
    driver.uds_recv_with_handle(&server, vec![0u8; RECV_CAP], &mut handle_li),
  );
  assert_eq!(
    res
      .expect_err("a frame naming a handle of this process must be rejected")
      .kind(),
    ErrorKind::InvalidData,
    "a frame value the sender cannot duplicate is malformed data"
  );
  assert!(
    handle_li.is_empty(),
    "a rejected frame must transfer no handle"
  );
  assert!(
    is_open(victim_raw),
    "the forged frame must not close a handle of this process"
  );

  // Report the rejection so the child builds its next frame only after the
  // forged one was consumed whole.
  write_all(&driver, &server, b"g".to_vec());

  let mut handle_li = Vec::new();
  let (res, _payload) = block_on(
    &driver,
    driver.uds_recv_with_handle(&server, vec![0u8; RECV_CAP], &mut handle_li),
  );
  assert_eq!(
    res.expect("receive the legitimate frame after the forged one"),
    LEGIT_PAYLOAD.len(),
    "the rejection must leave the stream aligned"
  );
  assert_eq!(handle_li.len(), 1, "one handle must arrive");
  // SAFETY: the child duplicated exactly one live pipe handle into this process
  // and transferred exclusive ownership of it.
  let mut reader = unsafe { File::from_raw_handle(handle_li[0]) };
  let mut got = Vec::new();
  reader
    .read_to_end(&mut got)
    .expect("read the transferred pipe");
  assert_eq!(
    got, PIPE_PAYLOAD,
    "the frame after a forged one must still carry a usable handle"
  );

  // The acknowledgement is what lets the child close its source handle.
  write_all(&driver, &server, b"a".to_vec());
  drop(reader);

  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Some(status) = child.try_wait().expect("poll the child") {
      assert!(
        status.success(),
        "the child must forge, transfer and exit cleanly: {status:?}"
      );
      break;
    }
    if Instant::now() >= deadline {
      let _ = child.kill();
      panic!("the child did not finish within the test deadline");
    }
    thread::sleep(Duration::from_millis(10));
  }

  // The injected handle lives in this process, so this side releases it.
  // SAFETY: `victim_raw` is the handle the child created here and nothing else
  // closed it.
  let released = unsafe { CloseHandle(victim_raw) };
  assert_ne!(released, 0, "release the injected handle");
  drop(span_li);
  drop(server);
  drop(listener);
  let _ = fs::remove_file(&path);
}

#[test]
#[ignore = "spawned as child for the forged-frame test"]
fn forged_child() {
  let path = env::var(FORGE_PATH_ENV).expect("the parent sets the listener path");
  let parent: u32 = env::var(FORGE_PARENT_ENV)
    .expect("the parent sends its pid")
    .parse()
    .expect("the parent sends a pid");
  let driver = new_driver();
  let sock = block_on(&driver, driver.uds_connect(vp(Path::new(&path))))
    .expect("connect to the parent listener");

  let (pipe_read, pipe_write) = make_pipe();
  {
    let mut writer = File::from(pipe_write);
    writer.write_all(PIPE_PAYLOAD).expect("write the pipe");
  }

  // Duplicate one of this process's handles into the parent and use the value
  // the parent received as the forged one. It lives in the receiving table and
  // in no table of this process, so it is exactly what an attacker who knows a
  // small integer of the receiver would write.
  let victim = inject_into(parent, pipe_read.as_raw_handle());
  assert!(
    !is_open(victim),
    "the forged value must name nothing in this process"
  );
  let txt = (victim as usize).to_string() + "\n";
  write_all(&driver, &sock, txt.into_bytes());
  write_all(
    &driver,
    &sock,
    forged_frame(victim as usize as u64, FORGED_PAYLOAD),
  );

  // The parent only starts its next frame after the rejection, so no handle
  // created below can shadow the forged value before the kernel resolves it.
  wait_byte(&driver, &sock);

  let (res, _payload) = block_on(
    &driver,
    driver.uds_send_with_handle(&sock, LEGIT_PAYLOAD.to_vec(), &[pipe_read.as_raw_handle()]),
  );
  assert_eq!(res.expect("send the legitimate frame"), LEGIT_PAYLOAD.len());

  // The source handle must outlive the transfer: the parent duplicates it out
  // of this process, so it stays open until the acknowledgement arrives.
  wait_byte(&driver, &sock);
  drop(pipe_read);
}

#[test]
fn zero_payload_frame_is_rejected_without_copying_handles() {
  let path = socket_path("zero");
  let _ = fs::remove_file(&path);
  let driver = new_driver();

  let listener = driver.uds_bind(vp(&path)).expect("bind the listener");
  driver.uds_listen(&listener, BACKLOG).expect("listen");

  let mut child = Command::new(env::current_exe().expect("locate the test binary"))
    .arg("--exact")
    .arg("zero_payload_child")
    .arg("--ignored")
    .arg("--nocapture")
    .env(FORGE_PATH_ENV, &path)
    .env(FORGE_PARENT_ENV, process::id().to_string())
    .spawn()
    .expect("spawn the zero-payload child test");

  let unbound = block_on(&driver, driver.uds_accept_unbound(&listener)).expect("accept the child");
  let server = driver.sock_adopt(unbound).expect("adopt the child socket");

  // The forged frame names a live handle of the child, so a receiver that
  // copied handles before validating the payload length would add one handle
  // to this process's table and never hand it back.
  let before = handle_count();
  let mut handle_li = Vec::new();
  let (res, _payload) = block_on(
    &driver,
    driver.uds_recv_with_handle(&server, vec![0u8; RECV_CAP], &mut handle_li),
  );
  let after = handle_count();

  assert_eq!(
    res
      .expect_err("a zero-payload frame must be rejected")
      .kind(),
    ErrorKind::InvalidData,
    "a frame with no payload violates the wire protocol"
  );
  assert!(
    handle_li.is_empty(),
    "a rejected frame must transfer no handle"
  );
  assert_eq!(
    after, before,
    "a rejected frame must not copy a handle into this process"
  );

  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Some(status) = child.try_wait().expect("poll the child") {
      assert!(
        status.success(),
        "the child must send the forged frame and exit cleanly: {status:?}"
      );
      break;
    }
    if Instant::now() >= deadline {
      let _ = child.kill();
      panic!("the child did not finish within the test deadline");
    }
    thread::sleep(Duration::from_millis(10));
  }

  drop(server);
  drop(listener);
  let _ = fs::remove_file(&path);
}

#[test]
#[ignore = "spawned as child for the zero-payload frame test"]
fn zero_payload_child() {
  let path = env::var(FORGE_PATH_ENV).expect("the parent sets the listener path");
  let driver = new_driver();
  let sock = block_on(&driver, driver.uds_connect(vp(Path::new(&path))))
    .expect("connect to the parent listener");

  // Hold one live handle so its value resolves in this process, then write a
  // frame whose header claims that handle but whose payload is empty.
  let (pipe_read, _pipe_write) = make_pipe();
  let mut frame = Vec::with_capacity(HDR_LEN + HANDLE_WIRE_LEN);
  frame.extend_from_slice(&PASS_FRAME_MAGIC.to_le_bytes());
  frame.extend_from_slice(&1u32.to_le_bytes());
  frame.extend_from_slice(&0u32.to_le_bytes());
  frame.extend_from_slice(&0u32.to_le_bytes());
  frame.extend_from_slice(&(pipe_read.as_raw_handle().addr() as u64).to_le_bytes());
  write_all(&driver, &sock, frame);

  drop(pipe_read);
  drop(sock);
}

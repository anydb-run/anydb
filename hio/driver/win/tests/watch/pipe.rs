//! Raw event, pipe, named-pipe wait and foreign dir-watch tests.

use super::*;

fn create_event() -> OwnedHandle {
  // SAFETY: a null attribute and name request a private manual-reset event.
  let raw = unsafe { CreateEventW(ptr::null(), 1, 0, ptr::null()) };
  assert!(!raw.is_null(), "create the wait event");
  // SAFETY: the event handle is fresh and adopted exactly once.
  unsafe { OwnedHandle::from_raw_handle(raw) }
}

/// Creates one anonymous pipe and returns its read and write ends.
fn create_pipe() -> (OwnedHandle, OwnedHandle) {
  let mut rd: HANDLE = ptr::null_mut();
  let mut wr: HANDLE = ptr::null_mut();
  // SAFETY: both out-parameters are writable handle slots and no security
  // attributes are requested.
  let ok = unsafe { CreatePipe(&raw mut rd, &raw mut wr, ptr::null(), 0) };
  assert_ne!(ok, 0, "create the anonymous pipe");
  // SAFETY: both handles are fresh and each is adopted exactly once.
  let rd = unsafe { OwnedHandle::from_raw_handle(rd) };
  // SAFETY: the second fresh handle is adopted exactly once.
  let wr = unsafe { OwnedHandle::from_raw_handle(wr) };
  (rd, wr)
}

/// Writes `byte_li` to a synchronous handle.
fn write_sync(handle: HANDLE, byte_li: &[u8]) {
  let mut wrote = 0u32;
  // SAFETY: `byte_li` is readable for its length, `wrote` is writable, and a
  // synchronous handle accepts a null overlapped pointer.
  let ok = unsafe {
    WriteFile(
      handle,
      byte_li.as_ptr().cast(),
      byte_li.len() as u32,
      &raw mut wrote,
      ptr::null_mut(),
    )
  };
  assert_ne!(ok, 0, "write to the pipe");
  assert_eq!(wrote as usize, byte_li.len(), "write the whole payload");
}

/// Reads one byte from a synchronous handle.
fn read_one(handle: HANDLE) -> u8 {
  let mut byte = 0u8;
  let mut got = 0u32;
  // SAFETY: `byte` is one writable byte, `got` is writable, and a synchronous
  // handle accepts a null overlapped pointer.
  let ok = unsafe {
    ReadFile(
      handle,
      (&raw mut byte).cast(),
      1,
      &raw mut got,
      ptr::null_mut(),
    )
  };
  assert_ne!(ok, 0, "read from the pipe");
  assert_eq!(got, 1, "read the buffered byte");
  byte
}

/// Copies the first byte of a pipe without consuming it.
fn peek_one(handle: HANDLE) -> (u32, u8) {
  let mut byte = 0u8;
  let mut read = 0u32;
  let mut avail = 0u32;
  // SAFETY: `byte` is one writable byte, `read` and `avail` are writable, and
  // peeking never consumes a byte.
  let ok = unsafe {
    PeekNamedPipe(
      handle,
      (&raw mut byte).cast(),
      1,
      &raw mut read,
      &raw mut avail,
      ptr::null_mut(),
    )
  };
  assert_ne!(ok, 0, "peek the named pipe");
  (read, byte)
}

#[test]
fn raw_fd_wait_event_pipe_and_cancel() {
  let driver = new_driver();
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);

  // An event wait that is cancelled before it fires leaves no association.
  let event = create_event();
  let event_raw = event.as_raw_handle();
  {
    let mut future = pin!(driver.raw_fd_wait(event_raw, RawPollKind::Read));
    assert!(
      future.as_mut().poll(&mut cx).is_pending(),
      "an unsignalled event must park the wait"
    );
    // Dropping the future cancels the association.
  }
  pump_until_idle(&driver);

  // SAFETY: `event` owns a live event handle; setting a manual-reset event only
  // changes its state.
  assert_ne!(unsafe { SetEvent(event_raw) }, 0, "signal the event");
  let ready = block_on(&driver, driver.raw_fd_wait(event_raw, RawPollKind::Read))
    .expect("report the signalled event");
  assert!(ready.readable && !ready.hup, "the event is readable");
  drop(event);
  pump_until_idle(&driver);

  // An anonymous pipe reports data without consuming it, then a hang-up.
  let (rd, wr) = create_pipe();
  write_sync(wr.as_raw_handle(), b"x");
  let ready = block_on(
    &driver,
    driver.raw_fd_wait(rd.as_raw_handle(), RawPollKind::Read),
  )
  .expect("report the buffered pipe byte");
  assert!(
    ready.readable && !ready.hup,
    "the buffered byte is readable"
  );
  assert_eq!(read_one(rd.as_raw_handle()), b'x', "the wait kept the byte");
  drop(wr);
  let ready = block_on(
    &driver,
    driver.raw_fd_wait(rd.as_raw_handle(), RawPollKind::Read),
  )
  .expect("report the closed pipe");
  assert!(ready.hup, "a closed writer reports a hang-up");
  drop(rd);
  pump_until_idle(&driver);
}

#[test]
fn wait_packet_drop_after_harvest_no_leak() {
  let driver = new_driver();
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let event = create_event();
  let event_raw = event.as_raw_handle();

  {
    let mut future = pin!(driver.raw_fd_wait(event_raw, RawPollKind::Read));
    assert!(
      future.as_mut().poll(&mut cx).is_pending(),
      "an unsignalled event must park the wait"
    );
    assert_eq!(driver.wait_packet_cnt(), 1, "the park owns one wait packet");

    // The loop harvests the completion without the future polling again, so the
    // slot records `done` while the future still owns its packet handle.
    // SAFETY: `event` owns a live event handle; setting a manual-reset event only
    // changes its state.
    assert_ne!(unsafe { SetEvent(event_raw) }, 0, "signal the event");
    let deadline = Instant::now() + TEST_TIMEOUT;
    loop {
      assert!(
        Instant::now() < deadline,
        "the wait completion never arrived"
      );
      if driver
        .submit_wait(Some(POLL_SLICE))
        .expect("drive the loop")
        > 0
      {
        break;
      }
    }
    assert_eq!(
      driver.wait_packet_cnt(),
      1,
      "a harvested wait keeps its slot until the future observes it"
    );
    // `future` drops here without a second poll.
  }

  assert_eq!(
    driver.wait_packet_cnt(),
    0,
    "a drop after harvesting must not leave an orphan"
  );
  pump_until_idle(&driver);
  drop(event);
  pump_until_idle(&driver);
}

/// Builds a unique named-pipe path.
fn pipe_name(tag: &str) -> Vec<u16> {
  let mut name: Vec<u16> = format!(r"\\.\pipe\hio_watch_{}_{tag}", process::id())
    .encode_utf16()
    .collect();
  name.push(0);
  name
}

/// Creates a connected byte-mode named pipe and returns both ends.
fn create_named_pipe(name: &[u16]) -> (OwnedHandle, OwnedHandle) {
  // SAFETY: `name` is a NUL-terminated UTF-16 pipe name, the mode is inbound
  // byte mode with overlapped access, and a fresh handle is returned or
  // `INVALID_HANDLE_VALUE` on failure.
  let server = unsafe {
    CreateNamedPipeW(
      name.as_ptr(),
      PIPE_ACCESS_INBOUND | FILE_FLAG_OVERLAPPED,
      PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT,
      1,
      4096,
      4096,
      0,
      ptr::null(),
    )
  };
  assert_ne!(server, INVALID_HANDLE_VALUE, "create the named pipe");
  // SAFETY: `name` is a NUL-terminated UTF-16 path and the call opens the other
  // end of the pipe created just above.
  let client = unsafe {
    CreateFileW(
      name.as_ptr(),
      GENERIC_WRITE,
      0,
      ptr::null(),
      OPEN_EXISTING,
      0,
      ptr::null_mut(),
    )
  };
  assert_ne!(
    client, INVALID_HANDLE_VALUE,
    "connect the named pipe client"
  );
  // SAFETY: both handles are fresh and each is adopted exactly once.
  let server = unsafe { OwnedHandle::from_raw_handle(server) };
  // SAFETY: the client handle is fresh and adopted exactly once.
  let client = unsafe { OwnedHandle::from_raw_handle(client) };
  (server, client)
}

#[test]
fn raw_fd_wait_overlapped_named_pipe_and_cancel() {
  let driver = new_driver();
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let (server, client) = create_named_pipe(&pipe_name("overlapped"));
  let server_raw = server.as_raw_handle();
  let deadline = Instant::now() + TEST_TIMEOUT;

  // A read armed before the peer writes parks, then cancels cleanly.
  {
    let mut future = pin!(driver.raw_fd_wait(server_raw, RawPollKind::Read));
    assert!(
      future.as_mut().poll(&mut cx).is_pending(),
      "a connected empty pipe must park the overlapped read"
    );
    // Dropping the future cancels the kernel request and its packet.
  }
  pump_until_idle(&driver);

  // The pipe stays usable: the next armed read fires when the client writes.
  {
    let mut future = pin!(driver.raw_fd_wait(server_raw, RawPollKind::Read));
    assert!(
      future.as_mut().poll(&mut cx).is_pending(),
      "the second read arms without data"
    );
    write_sync(client.as_raw_handle(), b"y");
    let ready =
      drive_pinned(&driver, future.as_mut(), &mut cx, deadline).expect("report the written byte");
    assert!(ready.readable && !ready.hup, "the written byte is readable");
  }
  let (read, byte) = peek_one(server_raw);
  assert_eq!(read, 1, "the wait must not consume the byte");
  assert_eq!(byte, b'y', "the buffered byte is intact");

  drop(client);
  drop(server);
  pump_until_idle(&driver);
}

#[test]
fn pipe_write_wait_is_unsupported() {
  let driver = new_driver();
  let (rd, wr) = create_pipe();
  let raw = rd.as_raw_handle();

  // An anonymous pipe exposes no waitable writable state; both write-bearing
  // kinds must fail explicitly instead of reporting fabricated readiness.
  let err = block_on(&driver, driver.raw_fd_wait(raw, RawPollKind::Write))
    .expect_err("a write wait on a pipe is unsupported");
  assert_eq!(err.kind(), ErrorKind::Unsupported);
  let err = block_on(&driver, driver.raw_fd_wait(raw, RawPollKind::ReadWrite))
    .expect_err("a read-write wait on a pipe is unsupported");
  assert_eq!(err.kind(), ErrorKind::Unsupported);

  // The read direction keeps working and reports queued bytes.
  write_sync(wr.as_raw_handle(), b"x");
  let ready = block_on(&driver, driver.raw_fd_wait(raw, RawPollKind::Read))
    .expect("report the buffered pipe byte");
  assert!(ready.readable && !ready.hup, "the byte is readable");
}

/// Closing a directory watch through another driver is rejected with
/// InvalidInput, and the owning driver can open and close a new watch cleanly.
#[test]
fn foreign_dir_watch_close_is_rejected() {
  let dir = TempDir::new("foreign");
  let owner = new_driver();
  let other = new_driver();
  let watch = owner
    .dir_watch_open(dir.view(), WatchFilter::ALL)
    .expect("open the directory watch");
  let err = other
    .dir_watch_close(watch)
    .expect_err("a foreign close must be rejected");
  assert_eq!(
    err.kind(),
    ErrorKind::InvalidInput,
    "a foreign close reports InvalidInput"
  );
  assert_eq!(owner.live_slot_cnt(), 0);
  assert_eq!(owner.orphan_cnt(), 0);

  let again = owner
    .dir_watch_open(dir.view(), WatchFilter::ALL)
    .expect("reopen on the owning driver");
  owner
    .dir_watch_close(again)
    .expect("close the reopened directory watch");
  pump_until_idle(&owner);
}

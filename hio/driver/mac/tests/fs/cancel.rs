//! Append, cancellation and descriptor-reuse regression tests.

use super::*;

#[test]
fn append_lands_at_end() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let dir = TempDir::new("append");
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");

    // Append alone grants write access, so the open must not be rejected as
    // no-access and every write must reach the end of the file.
    let solo_path = dir.path().join("solo.bin");
    let solo = block_on(
      &driver,
      driver.file_open(
        vp(&solo_path),
        OpenOpt::new().with_create(true).with_append(true),
      ),
    )
    .expect("open an append-only file");
    write_at(&driver, &solo, 0, b"alpha");
    write_at(&driver, &solo, 0, b"beta");
    block_on(&driver, driver.file_close(solo)).expect("close the append-only file");
    assert_eq!(
      fs::read(&solo_path)
        .expect("read the append-only file")
        .as_slice(),
      b"alphabeta".as_slice(),
      "an append-only handle must append every write"
    );

    // Write plus append behaves the same and is not mistaken for a plain
    // positional handle.
    let rw_path = dir.path().join("rw.bin");
    let rw = block_on(
      &driver,
      driver.file_open(
        vp(&rw_path),
        OpenOpt::new()
          .with_write(true)
          .with_create(true)
          .with_append(true),
      ),
    )
    .expect("open a write-append file");
    write_at(&driver, &rw, 0, b"one");
    write_at(&driver, &rw, 0, b"two");
    block_on(&driver, driver.file_close(rw)).expect("close the write-append file");
    assert_eq!(
      fs::read(&rw_path)
        .expect("read the write-append file")
        .as_slice(),
      b"onetwo".as_slice(),
      "a write-append handle must append every write"
    );

    // A pre-populated file keeps its bytes: the requested offset is ignored and
    // the payload follows the initial content.
    let read_path = dir.path().join("read.bin");
    let initial = payload(300);
    fs::write(&read_path, &initial).expect("seed the append target");
    let file = block_on(
      &driver,
      driver.file_open(
        vp(&read_path),
        OpenOpt::new().with_read(true).with_append(true),
      ),
    )
    .expect("open a read-append file");
    let extra = payload(120);
    let (res, _buf) = block_on(&driver, driver.file_write_at(&file, extra.clone(), 0));
    assert_eq!(res.expect("append the payload"), extra.len());
    let got = read_at(&driver, &file, 0, initial.len() + extra.len());
    let mut want = initial.clone();
    want.extend_from_slice(&extra);
    assert_eq!(got, want, "the appended payload must follow the seed bytes");
    assert_eq!(
      got[0], initial[0],
      "offset zero must keep its original byte"
    );
    block_on(&driver, driver.file_close(file)).expect("close the read-append file");
  }
  drop(dir);
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the append path leaked a descriptor"
  );
}

#[test]
fn cancel_pending_op() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let dir = TempDir::new("cancel_op");
  let path = dir.path().join("cancel.bin");
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let file = open_rw(&driver, &path);
    write_at(&driver, &file, 0, &payload(FILE_LEN));
    let pool = driver.fs_pool().expect("start the disk pool");
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // Each future is submitted by its first poll and then dropped while the
    // worker still owns its payload.
    {
      let mut write_fut = pin!(driver.file_write_at(&file, payload(4096), 0));
      assert!(
        write_fut.as_mut().poll(&mut cx).is_pending(),
        "the write must be in flight"
      );
    }
    pump_until_idle(&driver);
    {
      let mut sync_fut = pin!(driver.file_sync(&file, SyncMode::Full));
      assert!(
        sync_fut.as_mut().poll(&mut cx).is_pending(),
        "the flush must be in flight"
      );
    }
    pump_until_idle(&driver);
    {
      let mut alloc_fut = pin!(driver.file_alloc(&file, 0, ALLOC_LEN));
      assert!(
        alloc_fut.as_mut().poll(&mut cx).is_pending(),
        "the reservation must be in flight"
      );
    }
    pump_until_idle(&driver);

    assert_eq!(
      pool.live_slot_cnt(),
      0,
      "a cancelled operation kept its slot"
    );
    assert_eq!(pool.in_flight_cnt(), 0, "a cancelled job stayed in flight");

    // The handle still works after every cancellation.
    write_at(&driver, &file, 0, b"tail");
    assert_eq!(read_at(&driver, &file, 0, 4).as_slice(), b"tail".as_slice());
    block_on(&driver, driver.file_close(file)).expect("close the file");
  }
  drop(dir);
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "a cancelled operation leaked a descriptor"
  );
}

/// A tight open-and-drop loop releases each descriptor on the calling thread.
#[test]
fn high_frequency_open_drop_releases_descriptor() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let dir = TempDir::new("open_drop");
  let path = dir.path().join("loop.bin");
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let mut steady = 0;
    for i in 0..2000 {
      let file =
        block_on(&driver, driver.file_open(vp(&path), open_create())).expect("open the loop file");
      // The synchronous hook drops the handle on this thread, so no close job is
      // queued and the descriptor is released before the next open.
      driver.file_drop(file);
      if i == 4 {
        steady = open_fd_cnt();
      }
    }
    let pool = driver.fs_pool().expect("start the disk pool");
    assert_eq!(pool.live_slot_cnt(), 0, "an open kept its slot");
    assert_eq!(
      open_fd_cnt(),
      steady,
      "the open-and-drop loop leaked a descriptor"
    );
  }
  drop(dir);
  assert_eq!(open_fd_cnt(), base_cnt, "the driver leaked a descriptor");
}

/// A cancelled read that outlives its handle keeps the descriptor open.
#[test]
fn cancel_inflight_read_then_sync_drop_is_safe() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let dir = TempDir::new("cancel_sync_drop");
  let path = dir.path().join("cancel_sync_drop.bin");
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let file = open_rw(&driver, &path);
    let content = payload(FILE_LEN);
    write_at(&driver, &file, 0, &content);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // The first poll submits the read; dropping the future leaves the worker
    // holding a shared descriptor clone.
    {
      let mut read_fut = pin!(driver.file_read_at(&file, vec![0u8; FILE_LEN], 0));
      assert!(
        read_fut.as_mut().poll(&mut cx).is_pending(),
        "the read must be in flight"
      );
    }
    // The handle is dropped synchronously while the cancelled job still owns a
    // clone; the worker must finish and release the descriptor afterwards.
    driver.file_drop(file);
    pump_until_idle(&driver);
    let pool = driver.fs_pool().expect("start the disk pool");
    assert_eq!(pool.live_slot_cnt(), 0, "the cancelled read kept its slot");
    assert_eq!(
      pool.in_flight_cnt(),
      0,
      "the cancelled job stayed in flight"
    );

    // A new handle still works, which proves the descriptor number stayed
    // reserved until the cancelled job finished.
    let again = open_rw(&driver, &path);
    assert_eq!(read_at(&driver, &again, 0, 4).as_slice(), &content[..4]);
    block_on(&driver, driver.file_close(again)).expect("close the file");
  }
  drop(dir);
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the cancelled read leaked a descriptor"
  );
}

//! Descriptor-cancel and open-drop regression tests.

use super::*;

/// Cancelled operations and a foreign handle never release the wrong descriptor.
#[test]
fn cancel_and_foreign_handle_rejection() {
  let _lock = fd_lock();
  let baseline = open_fd_cnt();
  let dir = TempDir::new("cancel");
  let path = dir.path().join("cancel.bin");
  {
    // Every open of this test must stay an in-flight ring entry so dropping its
    // future exercises the cancel path, and every read must reach the ring for
    // the same reason.
    let driver = new_driver(
      DriverCfg::new()
        .with_inline_open(false)
        .with_inline_probe(false),
    );
    let file = open_rw(&driver, &path);
    #[cfg(feature = "uring")]
    if driver.as_uring().is_some() {
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);

      // The first poll submits the read and parks it, so dropping here exercises
      // the cancel path with the buffer still owned by the kernel.
      {
        let mut read_fut = pin!(driver.file_read_at(&file, vec![0u8; 64 * 1024], 0));
        assert!(read_fut.as_mut().poll(&mut cx).is_pending());
      }
      pump_until_idle(&driver);
      // An open that lands after its future vanished must close its fresh
      // descriptor instead of leaking it.
      {
        let mut open_fut = pin!(driver.file_open(view(&path), OpenOpt::new().with_read(true)));
        assert!(open_fut.as_mut().poll(&mut cx).is_pending());
      }
      pump_until_idle(&driver);
      // Phase two: the completion lands while the future is still parked, so the
      // fresh descriptor has no other owner once the future is dropped. The
      // operation's drop guard must close it and release the slot.
      {
        let mut open_fut = pin!(driver.file_open(view(&path), OpenOpt::new().with_read(true)));
        assert!(open_fut.as_mut().poll(&mut cx).is_pending());
        let deadline = Instant::now() + OP_TIMEOUT;
        let mut done = 0;
        while done == 0 {
          done = driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
          assert!(Instant::now() < deadline, "open completion never landed");
        }
        // Leaving scope without a second poll drops the future after the
        // completion landed.
      }
      assert_eq!(driver.live_slot_cnt(), 0, "completed open kept its slot");
    }

    // A handle of a second loop is rejected by this one.
    let other = new_driver(DriverCfg::new());
    let foreign = block_on(
      &other,
      other.file_open(view(&path), OpenOpt::new().with_read(true)),
    )
    .expect("foreign open failed");
    let (res, _buf) = block_on(&driver, driver.file_read_at(&foreign, vec![0u8; 4], 0));
    assert_eq!(
      res.expect_err("foreign handle was accepted").kind(),
      io::ErrorKind::InvalidInput
    );
    let res = block_on(&driver, driver.file_sync(&foreign, SyncMode::Data));
    assert_eq!(
      res.expect_err("foreign handle was synced").kind(),
      io::ErrorKind::InvalidInput
    );
    block_on(&other, other.file_close(foreign)).expect("foreign close failed");

    block_on(&driver, driver.file_close(file)).expect("close failed");
    drop(other);
    drop(driver);
  }
  assert_eq!(
    open_fd_cnt(),
    baseline,
    "the file-system paths leaked a descriptor"
  );
}

/// A tight open-and-drop loop releases each descriptor on the calling thread.
#[test]
fn high_frequency_open_drop_releases_descriptor() {
  let _lock = fd_lock();
  let baseline = open_fd_cnt();
  let dir = TempDir::new("open_drop");
  let path = dir.path().join("loop.bin");
  {
    // The probe is off so the read stays an in-flight entry instead of
    // completing inside its first poll.
    let driver = new_driver(DriverCfg::new().with_inline_probe(false));
    let opt = OpenOpt::new()
      .with_read(true)
      .with_write(true)
      .with_create(true);
    let mut steady = 0;
    for i in 0..2000 {
      let file = block_on(&driver, driver.file_open(view(&path), opt)).expect("open failed");
      // The synchronous hook closes the descriptor at once instead of queueing
      // a close entry, which is what keeps this loop clear of `EMFILE`.
      driver.file_drop(file);
      if i == 0 {
        steady = open_fd_cnt();
      }
    }
    #[cfg(feature = "uring")]
    if let Some(ring) = driver.as_uring() {
      assert_eq!(ring.live_slot_cnt(), 0, "open left a slot behind");
    }
    assert_eq!(
      open_fd_cnt(),
      steady,
      "the open-and-drop loop leaked a descriptor"
    );
  }
  assert_eq!(open_fd_cnt(), baseline, "the driver leaked a descriptor");
}

/// A cancelled read that outlives its handle keeps the descriptor open.
#[cfg(feature = "uring")]
#[test]
fn cancel_inflight_read_then_sync_drop_is_safe() {
  let _lock = fd_lock();
  let baseline = open_fd_cnt();
  let dir = TempDir::new("cancel_sync_drop");
  let path = dir.path().join("cancel_sync_drop.bin");
  {
    // The probe is off so the read stays an in-flight entry instead of
    // completing inside its first poll against the empty file.
    let Some(driver) = support::try_uring(DriverCfg::new().with_inline_probe(false)) else {
      return;
    };
    let file = open_rw(&driver, &path);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // The first poll submits the read and parks it, so the dropped future hands
    // its buffer and a shared descriptor clone to the orphan slot.
    {
      let mut read_fut = pin!(driver.file_read_at(&file, vec![0u8; 64 * 1024], 0));
      assert!(read_fut.as_mut().poll(&mut cx).is_pending());
    }
    // The handle is dropped synchronously while the cancelled entry is still in
    // flight; the descriptor must stay open until that completion lands.
    driver.file_drop(file);
    pump_until_idle(&driver);
    assert_eq!(driver.live_slot_cnt(), 0, "cancelled read kept its slot");

    // A new open still succeeds, which proves the number stayed reserved while
    // the cancelled completion was outstanding.
    let again = open_rw(&driver, &path);
    block_on(&driver, driver.file_close(again)).expect("close failed");
  }
  assert_eq!(
    open_fd_cnt(),
    baseline,
    "the cancelled read leaked a descriptor"
  );
}

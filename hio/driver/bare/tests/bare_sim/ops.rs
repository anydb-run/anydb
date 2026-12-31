//! Bare-metal file, slot exhaustion, process wait and idle-reclaim tests.

use super::*;

#[test]
fn file_stat_reads_aligned_result() {
  let sim = Arc::new(SimHook::new());
  let (driver, wake) = driver_new(&sim);
  let mut cx = Context::from_waker(Waker::noop());

  let mut open_fut =
    pin!(driver.file_open(PathView::new(b"/stat"), OpenOpt::new().with_read(true)));
  assert!(open_fut.as_mut().poll(&mut cx).is_pending());
  dispatch_blk(&driver, &sim, &wake, SIM_FD, None);
  let file = poll_until(driver.as_ref(), open_fut.as_mut()).expect("open");

  let want = FileStat {
    size: 4096,
    is_file: true,
    is_dir: false,
    mtime_ns: 11,
    birthtime_ns: Some(7),
    atime_ns: 3,
    ctime_ns: 5,
    ino: 99,
    mode: 0o644,
    nlink: 2,
  };
  let mut stat_fut = pin!(driver.file_stat(&file));
  assert!(stat_fut.as_mut().poll(&mut cx).is_pending());
  dispatch_blk_out(&driver, &sim, &wake, want);
  let got = poll_until(driver.as_ref(), stat_fut.as_mut()).expect("file stat");
  assert_eq!(got, want);
  assert_eq!(driver.live_slot_cnt(), 0);
}

#[cfg(feature = "fs")]
#[test]
fn fs_stat_reads_path_and_aligned_result() {
  let sim = Arc::new(SimHook::new());
  let (driver, _wake) = driver_new(&sim);
  let mut cx = Context::from_waker(Waker::noop());

  let path = b"/meta";
  let mut stat_fut = pin!(driver.fs_stat(PathView::new(path)));
  assert!(stat_fut.as_mut().poll(&mut cx).is_pending());
  let item = drain_blk_item(&driver);
  assert_eq!(item.len, path.len() as u32);
  let src = with_exposed_provenance::<u8>(item.addr as usize);
  // SAFETY: the descriptor points at the owned path copy, which the slot keeps
  // alive until the completion below.
  let got_path = unsafe { slice::from_raw_parts(src, item.len as usize) }.to_vec();
  assert_eq!(got_path, path);

  let want = FileStat {
    size: 12,
    is_file: true,
    ..FileStat::default()
  };
  let out = with_exposed_provenance_mut::<FileStat>(item.out_addr as usize);
  // SAFETY: the driver offered `out_len` writable bytes at `item.out_addr`, the
  // buffer is aligned for `FileStat`, and the loop thread reads only after the
  // completion is posted under the hook mutex.
  unsafe { out.write(want) };
  sim.push_blk(BareDoneItem {
    slot_key: item.slot_key,
    res: 0,
    flag: 0,
  });
  let got = poll_until(driver.as_ref(), stat_fut.as_mut()).expect("fs stat");
  assert_eq!(got, want);
  assert_eq!(driver.live_slot_cnt(), 0);
}

#[cfg(feature = "fs")]
#[test]
fn file_write_at_offers_initialized_bytes() {
  let sim = Arc::new(SimHook::new());
  let (driver, wake) = driver_new(&sim);
  let mut cx = Context::from_waker(Waker::noop());

  let mut open_fut = pin!(driver.file_open(PathView::new(b"/w"), OpenOpt::new().with_write(true)));
  assert!(open_fut.as_mut().poll(&mut cx).is_pending());
  dispatch_blk(&driver, &sim, &wake, SIM_FD, None);
  let file = poll_until(driver.as_ref(), open_fut.as_mut()).expect("open");

  let payload = b"bare dma write".to_vec();
  let mut write_fut = pin!(driver.file_write_at(&file, payload.clone(), 0));
  assert!(write_fut.as_mut().poll(&mut cx).is_pending());
  let (_, seen) = dispatch_blk_capture(&driver, &sim, &wake);
  assert_eq!(seen, payload);
  let (res, buf) = poll_until(driver.as_ref(), write_fut.as_mut());
  assert_eq!(res.expect("write"), payload.len());
  assert_eq!(buf, payload);
  assert_eq!(driver.live_slot_cnt(), 0);
}

#[cfg(feature = "fs")]
#[test]
fn cancel_read_device_writes_after_drop() {
  let sim = Arc::new(SimHook::new());
  let (driver, wake) = driver_new(&sim);
  let mut cx = Context::from_waker(Waker::noop());

  let mut open_fut = pin!(driver.file_open(PathView::new(b"/r"), OpenOpt::new().with_read(true)));
  assert!(open_fut.as_mut().poll(&mut cx).is_pending());
  dispatch_blk(&driver, &sim, &wake, SIM_FD, None);
  let file = poll_until(driver.as_ref(), open_fut.as_mut()).expect("open");

  let mut read_fut = Box::pin(driver.file_read_at(&file, vec![0u8; 32], 0));
  assert!(read_fut.as_mut().poll(&mut cx).is_pending());
  let item = drain_blk_item(&driver);
  drop(read_fut);
  // The future is gone, but the orphan slot still owns the buffer the device
  // was offered.
  assert_eq!(driver.live_slot_cnt(), 1);
  let payload = b"late dma";
  let dst = with_exposed_provenance_mut::<u8>(item.addr as usize);
  // SAFETY: the orphan slot keeps the offered capacity alive until this
  // completion is posted, which is exactly the cancellation contract.
  unsafe { copy_nonoverlapping(payload.as_ptr(), dst, payload.len()) };
  sim.push_blk(BareDoneItem {
    slot_key: item.slot_key,
    res: payload.len() as i32,
    flag: 0,
  });
  let reaped = driver
    .submit_wait(Some(Duration::ZERO))
    .expect("orphan read completion");
  assert_eq!(reaped, 1);
  assert_eq!(driver.orphan_cnt(), 1);
  assert_eq!(driver.live_slot_cnt(), 0);
}

#[cfg(feature = "fs")]
#[test]
fn cancel_open_reads_path_after_drop() {
  let sim = Arc::new(SimHook::new());
  let (driver, _wake) = driver_new(&sim);
  let mut cx = Context::from_waker(Waker::noop());

  let path_buf = b"/orphan-path".to_vec();
  let mut open_fut =
    Box::pin(driver.file_open(PathView::new(&path_buf), OpenOpt::new().with_read(true)));
  assert!(open_fut.as_mut().poll(&mut cx).is_pending());
  let item = drain_blk_item(&driver);
  drop(open_fut);
  // The caller buffer cannot be the owner any more: the device reads the copy
  // the orphan slot kept.
  drop(path_buf);
  let src = with_exposed_provenance::<u8>(item.addr as usize);
  // SAFETY: the orphan slot keeps the copied path alive until this completion.
  let got = unsafe { slice::from_raw_parts(src, item.len as usize) }.to_vec();
  assert_eq!(got, b"/orphan-path");
  sim.push_blk(BareDoneItem {
    slot_key: item.slot_key,
    res: SIM_FD,
    flag: 0,
  });
  let reaped = driver
    .submit_wait(Some(Duration::ZERO))
    .expect("orphan open completion");
  assert_eq!(reaped, 1);
  assert_eq!(driver.orphan_cnt(), 1);
  assert_eq!(driver.live_slot_cnt(), 0);
}

#[cfg(feature = "fs")]
#[test]
fn slot_table_reports_exhaustion() {
  let sim = Arc::new(SimHook::new());
  let (driver, _wake) = driver_new_cfg(&sim, &DriverCfg::new().with_sq_cap(1));
  let mut cx = Context::from_waker(Waker::noop());

  let mut first =
    Box::pin(driver.file_open(PathView::new(b"/one"), OpenOpt::new().with_read(true)));
  assert!(first.as_mut().poll(&mut cx).is_pending());
  let mut second =
    Box::pin(driver.file_open(PathView::new(b"/two"), OpenOpt::new().with_read(true)));
  match second.as_mut().poll(&mut cx) {
    Poll::Ready(Err(err)) => assert_eq!(err.kind(), ErrorKind::OutOfMemory),
    _ => panic!("second open should exhaust the slot table"),
  }
  drop(first);
  drop(second);
  assert_eq!(driver.live_slot_cnt(), 0);
}

#[cfg(feature = "watch")]
#[test]
fn proc_wait_exit_decodes_status() {
  let sim = Arc::new(SimHook::new());
  let (driver, wake) = driver_new(&sim);
  let mut cx = Context::from_waker(Waker::noop());

  let mut exited = pin!(driver.proc_wait_exit(11));
  assert!(exited.as_mut().poll(&mut cx).is_pending());
  dispatch_net(&driver, &sim, &wake, 11, 0);
  let status = poll_until(driver.as_ref(), exited.as_mut()).expect("proc exit");
  assert_eq!(status, ProcExitStatus::Exited(11));

  let mut signaled = pin!(driver.proc_wait_exit(12));
  assert!(signaled.as_mut().poll(&mut cx).is_pending());
  dispatch_net(&driver, &sim, &wake, 9, op::EXIT_SIGNALED);
  let status = poll_until(driver.as_ref(), signaled.as_mut()).expect("proc signal");
  assert_eq!(status, ProcExitStatus::Signaled(9));
}

#[cfg(feature = "watch")]
#[test]
fn proc_wait_exit_rejects_zero_pid() {
  let sim = Arc::new(SimHook::new());
  let (driver, _wake) = driver_new(&sim);
  let mut cx = Context::from_waker(Waker::noop());

  let mut fut = pin!(driver.proc_wait_exit(0));
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(Err(err)) => assert_eq!(err.kind(), ErrorKind::InvalidInput),
    _ => panic!("zero pid must fail with InvalidInput"),
  }
  assert_eq!(driver.live_slot_cnt(), 0);
  assert_eq!(driver.stage_cnt(), 0);
  assert_eq!(driver.submit_cnt(), 0);
}

#[cfg(feature = "fs")]
#[test]
fn idle_reclaim_reports_and_releases_slot_pages() {
  let sim = Arc::new(SimHook::new());
  let (driver, _wake) = driver_new(&sim);
  let mut cx = Context::from_waker(Waker::noop());

  // Three pages of live slots: two beyond the single page kept while idle.
  let mut fut_li = Vec::new();
  for _ in 0..3 * 64 {
    let mut fut =
      Box::pin(driver.file_open(PathView::new(b"/page"), OpenOpt::new().with_read(true)));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    fut_li.push(fut);
  }
  drop(fut_li);
  assert_eq!(driver.live_slot_cnt(), 0);
  assert!(driver.has_dirty_reclaim(), "idle pages are reported");

  // Each 1 Hz tick folds a lower live count into the watermark until every
  // extra page is released.
  for _ in 0..4 {
    sim.lock().now_ns += 1_000_000_000;
    driver.reclaim_idle();
    if !driver.has_dirty_reclaim() {
      break;
    }
  }
  assert!(
    !driver.has_dirty_reclaim(),
    "the idle tick released every extra page"
  );
  assert_eq!(driver.live_slot_cnt(), 0);
}

#[cfg(feature = "fs")]
#[test]
fn idle_reclaim_frees_an_oversized_waker_scratch() {
  let sim = Arc::new(SimHook::new());
  let (driver, _wake) = driver_new(&sim);
  let mut cx = Context::from_waker(Waker::noop());

  // One turn that wakes more tasks than the retained scratch capacity, while
  // the live count keeps every page and every result buffer in use.
  let burst = 80usize;
  let mut fut_li = Vec::new();
  for _ in 0..burst {
    let mut fut =
      Box::pin(driver.file_open(PathView::new(b"/burst"), OpenOpt::new().with_read(true)));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    fut_li.push(fut);
  }
  while driver.flush_submit().expect("flush") > 0 {}
  let mut key_li = Vec::with_capacity(burst);
  loop {
    let mut item_li = [BareSubmitItem::EMPTY; 32];
    let n = driver.drain_blk_submit_li(&mut item_li);
    if n == 0 {
      break;
    }
    key_li.extend(item_li[..n].iter().map(|item| item.slot_key));
  }
  assert_eq!(key_li.len(), burst);
  for &slot_key in &key_li {
    sim.push_blk(BareDoneItem {
      slot_key,
      res: 0,
      flag: 0,
    });
  }
  assert_eq!(
    driver
      .submit_wait(Some(Duration::ZERO))
      .expect("reap burst"),
    burst
  );
  assert!(
    driver.has_dirty_reclaim(),
    "the oversized waker scratch is reported"
  );

  driver.reclaim_idle();
  assert!(
    !driver.has_dirty_reclaim(),
    "the idle tick freed the waker scratch"
  );
}

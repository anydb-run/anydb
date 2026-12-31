//! Reentrant drop, idle reclaim, long open cancel and vectored I/O pool tests.

use std::sync::{Arc, Mutex, atomic::AtomicUsize};

use super::*;

/// Staged cancellations whose captured closures must be released at once.
const STAGED_CANCEL_CNT: usize = 100_000;

/// Counts its own drop and whether the guarded operation ran.
struct CancelProbe {
  /// Cancelled operations whose closure already dropped.
  drop_cnt: Arc<AtomicUsize>,
  /// Cancelled operations that reached the worker.
  exec_cnt: Arc<AtomicUsize>,
}

impl CancelProbe {
  /// Marks the operation as executed, which a cancelled job must never do.
  fn run(self) -> IoResult<usize> {
    self.exec_cnt.fetch_add(1, Ordering::Relaxed);
    Ok(0)
  }
}

impl Drop for CancelProbe {
  fn drop(&mut self) {
    self.drop_cnt.fetch_add(1, Ordering::Relaxed);
  }
}

#[test]
fn reentrant_orphan_drop_and_direct_pool_drop() {
  let _guard = process_guard();
  let main = thread::current().id();
  let drop_cnt = Rc::new(Cell::new(0));
  let reentrant_li = Rc::new(RefCell::new(Vec::new()));

  // (a) The destructor of an abandoned payload re-enters the pool while the
  // completion drain runs; it must not hit a live `PoolState` borrow.
  REENTRANT_GATE.store(false, Ordering::Release);
  REENTRANT_ENTERED.store(false, Ordering::Release);
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let pool = driver.fs_pool().expect("start the pool");
    let gated = pool.submit(
      FsOp::task(move || reentrant_gate_cb(0)),
      ReentrantOwner {
        main,
        pool: Rc::clone(pool),
        drop_cnt: Rc::clone(&drop_cnt),
        reentrant_li: Rc::clone(&reentrant_li),
      },
    );
    wait_flag(&REENTRANT_ENTERED);
    // The worker holds the job, so the abandoned payload parks beside the slot.
    drop(gated);
    REENTRANT_GATE.store(true, Ordering::Release);

    let reentrant = loop {
      if let Some(fut) = reentrant_li.borrow_mut().pop() {
        break fut;
      }
      driver
        .submit_wait(Some(TEST_TIMEOUT))
        .expect("drive the drain that releases the orphan");
    };
    let (outcome, ()) = block_on(&driver, reentrant);
    assert!(
      matches!(outcome, FsOutcome::Ok(0)),
      "the re-entrant op must succeed after the orphan drops"
    );
    assert_eq!(drop_cnt.get(), 1, "the orphan owner must drop exactly once");
    drain_to_idle(&driver, pool);
    assert_eq!(pool.live_slot_cnt(), 0, "no slot may leak");
    assert_eq!(pool.in_flight_cnt(), 0, "no job may stay in flight");
    drop(driver);
    wait_worker_cnt(0);
  }

  // (b) Dropping the driver with in-flight work and an abandoned payload must
  // join the worker and release the payload on this core without a drain.
  REENTRANT_GATE.store(false, Ordering::Release);
  REENTRANT_ENTERED.store(false, Ordering::Release);
  let fd_before = open_fd_cnt();
  let orphan_drop_cnt = Rc::new(Cell::new(0));
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let pool = driver.fs_pool().expect("start the pool");
    let gate = pool.submit(
      FsOp::task(move || reentrant_gate_cb(0)),
      LocalOwner {
        main,
        drop_cnt: Rc::clone(&orphan_drop_cnt),
      },
    );
    let queued = pool.submit(
      FsOp::task(move || scale_cb(1)),
      LocalOwner {
        main,
        drop_cnt: Rc::clone(&orphan_drop_cnt),
      },
    );
    wait_flag(&REENTRANT_ENTERED);
    // Both futures go away while the worker is parked in the gate.
    drop(queued);
    drop(gate);
    REENTRANT_GATE.store(true, Ordering::Release);
    drop(driver);
    wait_worker_cnt(0);
  }
  assert_eq!(
    orphan_drop_cnt.get(),
    2,
    "both abandoned payloads must drop on this core"
  );
  assert_eq!(open_fd_cnt(), fd_before, "no descriptor may leak");
}

#[test]
fn reclaim_idle_after_burst_and_staged_cancel() {
  let _guard = process_guard();
  STAGE_GATE.store(false, Ordering::Release);
  STAGE_ENTERED.store(false, Ordering::Release);
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let pool = driver.fs_pool().expect("start the pool");

  let mut fut_li = Vec::with_capacity(RECLAIM_CNT);
  fut_li.push(pool.submit(FsOp::task(move || stage_gate_cb(0)), 0usize));
  wait_flag(&STAGE_ENTERED);
  fut_li.extend((1..RECLAIM_CNT).map(|idx| pool.submit(FsOp::task(move || scale_cb(idx)), idx)));
  let staged_li = fut_li.split_off(STAGE_FIRST);
  assert!(!staged_li.is_empty(), "the burst must overflow the ring");
  drop(staged_li);

  STAGE_GATE.store(true, Ordering::Release);
  for fut in fut_li {
    let (outcome, arg) = block_on(&driver, fut);
    let expected = if arg == 0 { 0 } else { arg * 2 };
    assert!(
      matches!(outcome, FsOutcome::Ok(n) if n == expected),
      "job {arg} must report {expected}"
    );
  }
  drain_to_idle(&driver, pool);
  driver.reclaim_idle();
  assert_eq!(pool.live_slot_cnt(), 0, "no slot may survive the reclaim");
  assert_eq!(pool.in_flight_cnt(), 0, "no job may stay in flight");

  let (outcome, owner) = block_on(
    &driver,
    pool.submit(FsOp::task(move || scale_cb(21)), 0usize),
  );
  assert!(
    matches!(outcome, FsOutcome::Ok(42)),
    "the trimmed pool must still serve work"
  );
  assert_eq!(owner, 0, "the future must hand the payload back");
  drain_to_idle(&driver, pool);
  assert_eq!(pool.live_slot_cnt(), 0, "no slot may leak");
  assert_eq!(pool.in_flight_cnt(), 0, "no job may stay in flight");

  // With the gate closed the ring stays full, so every later job is staged.
  // Cancelling a staged job must unlink it at once and release its captured
  // closure, instead of leaving the operation in the queue until the pump.
  STAGE_GATE.store(false, Ordering::Release);
  STAGE_ENTERED.store(false, Ordering::Release);
  let hold_cnt = RING_CAP;
  let order = Arc::new(Mutex::new(Vec::with_capacity(hold_cnt + 1)));
  let mut survivor_li = Vec::with_capacity(hold_cnt + 2);
  survivor_li.push(pool.submit(FsOp::task(move || stage_gate_cb(0)), 0usize));
  wait_flag(&STAGE_ENTERED);
  for idx in 1..=hold_cnt {
    let order = Arc::clone(&order);
    survivor_li.push(pool.submit(
      FsOp::task(move || {
        order.lock().expect("lock the order log").push(idx);
        scale_cb(idx)
      }),
      idx,
    ));
  }
  let drop_cnt = Arc::new(AtomicUsize::new(0));
  let exec_cnt = Arc::new(AtomicUsize::new(0));
  for _ in 0..STAGED_CANCEL_CNT {
    let probe = CancelProbe {
      drop_cnt: Arc::clone(&drop_cnt),
      exec_cnt: Arc::clone(&exec_cnt),
    };
    let fut = pool.submit(FsOp::task(move || probe.run()), ());
    drop(fut);
  }
  assert_eq!(
    drop_cnt.load(Ordering::Relaxed),
    STAGED_CANCEL_CNT,
    "every cancelled staged closure must drop at once"
  );
  assert_eq!(
    exec_cnt.load(Ordering::Relaxed),
    0,
    "a cancelled staged job must never run"
  );
  let order_c = Arc::clone(&order);
  let tail_arg = hold_cnt + 1;
  survivor_li.push(pool.submit(
    FsOp::task(move || {
      order_c.lock().expect("lock the order log").push(tail_arg);
      scale_cb(tail_arg)
    }),
    tail_arg,
  ));

  STAGE_GATE.store(true, Ordering::Release);
  for fut in survivor_li {
    let (outcome, arg) = block_on(&driver, fut);
    let expected = if arg == 0 { 0 } else { arg * 2 };
    assert!(
      matches!(outcome, FsOutcome::Ok(n) if n == expected),
      "job {arg} must report {expected}"
    );
  }
  assert_eq!(
    *order.lock().expect("lock the order log"),
    (1..=tail_arg).collect::<Vec<_>>(),
    "surviving staged jobs must run in submission order"
  );
  drain_to_idle(&driver, pool);
  assert_eq!(pool.live_slot_cnt(), 0, "no slot may leak");
  assert_eq!(pool.in_flight_cnt(), 0, "no job may stay in flight");
}

#[test]
fn inline_and_long_open_cancel_release_descriptors() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let root = tmp_path("mac-fs-pool-dir");
  let short = root.join("short.bin");
  let long = long_path(&root);
  let opt = open_rw();
  // Distinct sizes prove which file a recycled path buffer really opened.
  const SHORT_LEN: usize = 7;
  const LONG_LEN: usize = 700;
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let before = open_fd_cnt();

    // The short path travels inside the job and releases on an inline close.
    let file = block_on(&driver, driver.file_open((&short).into_path_view(), opt))
      .expect("open the short path");
    assert!(file.as_raw_fd() >= 0, "an open file must own a descriptor");
    assert_eq!(
      open_fd_cnt(),
      before + 1,
      "the short open must own one descriptor"
    );
    block_on(&driver, driver.file_close(file)).expect("close the short path");
    assert_eq!(open_fd_cnt(), before, "the short path leaked a descriptor");

    // The long path spills to the heap fallback and closes the same way.
    let file = block_on(&driver, driver.file_open((&long).into_path_view(), opt))
      .expect("open the long path");
    assert_eq!(
      open_fd_cnt(),
      before + 1,
      "the long open must own one descriptor"
    );
    block_on(&driver, driver.file_close(file)).expect("close the long path");
    assert_eq!(open_fd_cnt(), before, "the long path leaked a descriptor");

    // A recycled path buffer must lose the heap path of its previous use, so
    // the short open after a long one must really reach the short file.
    fs::write(&short, [PATTERN; SHORT_LEN]).expect("write the short file");
    fs::write(&long, [PATTERN; LONG_LEN]).expect("write the long file");
    let keep = OpenOpt::new().with_read(true);
    let file = block_on(&driver, driver.file_open((&long).into_path_view(), keep))
      .expect("open the long path for reuse");
    let size = block_on(&driver, driver.file_stat(&file))
      .expect("stat the long file")
      .size;
    assert_eq!(size, LONG_LEN as u64, "the long open must reach its file");
    block_on(&driver, driver.file_close(file)).expect("close the long file");
    let file = block_on(&driver, driver.file_open((&short).into_path_view(), keep))
      .expect("reuse the heap buffer for a short path");
    let size = block_on(&driver, driver.file_stat(&file))
      .expect("stat the short file")
      .size;
    assert_eq!(
      size, SHORT_LEN as u64,
      "a recycled path buffer must drop the heap path of its previous use"
    );
    block_on(&driver, driver.file_close(file)).expect("close the short file");
    assert_eq!(
      open_fd_cnt(),
      before,
      "the reused opens leaked a descriptor"
    );

    // An idle reclaim drops the parked buffers; the next open must still work.
    driver.reclaim_idle();
    let file = block_on(&driver, driver.file_open((&short).into_path_view(), keep))
      .expect("open after an idle reclaim");
    block_on(&driver, driver.file_close(file)).expect("close after an idle reclaim");
    assert_eq!(
      open_fd_cnt(),
      before,
      "the reclaimed pool leaked a descriptor"
    );

    // A short open cancelled in flight must not keep its descriptor.
    let pool = driver.fs_pool().expect("start the pool");
    {
      let mut fut = pin!(driver.file_open((&short).into_path_view(), opt));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(
        fut.as_mut().poll(&mut cx).is_pending(),
        "the short open must be in flight"
      );
    }
    drain_to_idle(&driver, pool);
    assert_eq!(
      open_fd_cnt(),
      before,
      "a cancelled short open leaked a descriptor"
    );

    // The same holds for the heap-backed path.
    {
      let mut fut = pin!(driver.file_open((&long).into_path_view(), opt));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(
        fut.as_mut().poll(&mut cx).is_pending(),
        "the long open must be in flight"
      );
    }
    drain_to_idle(&driver, pool);
    assert_eq!(
      open_fd_cnt(),
      before,
      "a cancelled long open leaked a descriptor"
    );

    // A completed but unpolled open parks its descriptor in the outcome slot;
    // dropping the future must still close it on this core.
    {
      let mut fut = pin!(driver.file_open((&short).into_path_view(), opt));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(
        fut.as_mut().poll(&mut cx).is_pending(),
        "the open must be in flight"
      );
      let deadline = Instant::now() + TEST_TIMEOUT;
      while pool.in_flight_cnt() != 0 {
        assert!(Instant::now() < deadline, "the open must complete");
        driver
          .submit_wait(Some(TEST_TIMEOUT))
          .expect("drain the completion");
      }
      assert_eq!(
        open_fd_cnt(),
        before + 1,
        "the completed open owns its descriptor"
      );
    }
    assert_eq!(
      open_fd_cnt(),
      before,
      "the abandoned open leaked a descriptor"
    );
  }
  let _ = fs::remove_dir_all(&root);
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the open paths leaked a descriptor"
  );
}

#[test]
fn readv_writev_inline_and_spill_cancel_safe() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let path = tmp_path("mac-fs-pool");
  // Four segments fit the inline table; twelve spill to the heap.
  let inline_li: Vec<Vec<u8>> = vec![
    b"AAAA".to_vec(),
    b"BBBBBB".to_vec(),
    b"CC".to_vec(),
    vec![b'D'; 1],
  ];
  let spill_li: Vec<Vec<u8>> = (0..12u8)
    .map(|idx| vec![b'a' + idx; 5 + idx as usize])
    .collect();
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let before = open_fd_cnt();
    let file = block_on(
      &driver,
      driver.file_open((&path).into_path_view(), open_rw()),
    )
    .expect("open the vector file");
    assert_eq!(open_fd_cnt(), before + 1, "the open must own a descriptor");
    let pool = driver.fs_pool().expect("start the pool");

    // A short vector stays inline and round-trips its bytes.
    let (res, _) = block_on(&driver, driver.file_writev_at(&file, inline_li.clone(), 0));
    assert_eq!(res.expect("write the inline vector"), total_len(&inline_li));
    let read_li = read_slot_li(&inline_li);
    let (res, read_li) = block_on(&driver, driver.file_readv_at(&file, read_li, 0));
    assert_eq!(res.expect("read the inline vector"), total_len(&inline_li));
    assert_eq!(
      read_li.concat(),
      inline_li.concat(),
      "the inline bytes must match"
    );

    // A wide vector spills to the heap and round-trips as well.
    let (res, _) = block_on(&driver, driver.file_writev_at(&file, spill_li.clone(), 0));
    assert_eq!(res.expect("write the wide vector"), total_len(&spill_li));
    let read_li = read_slot_li(&spill_li);
    let (res, read_li) = block_on(&driver, driver.file_readv_at(&file, read_li, 0));
    assert_eq!(res.expect("read the wide vector"), total_len(&spill_li));
    assert_eq!(
      read_li.concat(),
      spill_li.concat(),
      "the spilled bytes must match"
    );

    // The spilled table returns to the idle pool; the next short vector must
    // turn it back into an inline table and still round-trip its bytes.
    let (res, _) = block_on(&driver, driver.file_writev_at(&file, inline_li.clone(), 0));
    assert_eq!(
      res.expect("rewrite the inline vector"),
      total_len(&inline_li)
    );
    let read_li = read_slot_li(&inline_li);
    let (res, read_li) = block_on(&driver, driver.file_readv_at(&file, read_li, 0));
    assert_eq!(
      res.expect("read the reused inline vector"),
      total_len(&inline_li)
    );
    assert_eq!(
      read_li.concat(),
      inline_li.concat(),
      "the reused inline bytes must match"
    );

    // Cancelling either vector op in flight keeps the descriptor and frees the
    // slot once the orphan drops.
    {
      let mut fut = pin!(driver.file_writev_at(&file, spill_li.clone(), 0));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(
        fut.as_mut().poll(&mut cx).is_pending(),
        "the vector write must be in flight"
      );
    }
    drain_to_idle(&driver, pool);
    {
      let mut fut = pin!(driver.file_readv_at(&file, read_slot_li(&spill_li), 0));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(
        fut.as_mut().poll(&mut cx).is_pending(),
        "the vector read must be in flight"
      );
    }
    drain_to_idle(&driver, pool);
    assert_eq!(pool.live_slot_cnt(), 0, "no vector slot may leak");
    assert_eq!(pool.in_flight_cnt(), 0, "no vector job may stay in flight");
    assert_eq!(
      open_fd_cnt(),
      before + 1,
      "a cancelled vector op leaked a descriptor"
    );

    block_on(&driver, driver.file_close(file)).expect("close the vector file");
    assert_eq!(open_fd_cnt(), before, "the vector path leaked a descriptor");
  }
  fs::remove_file(&path).expect("remove the temporary file");
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the vector path leaked a descriptor"
  );
}

/// Total byte count of one segment list.
fn total_len(li: &[Vec<u8>]) -> usize {
  li.iter().map(Vec::len).sum()
}

/// Empty buffers shaped like `li`, ready for a scatter read.
fn read_slot_li(li: &[Vec<u8>]) -> Vec<Vec<u8>> {
  li.iter().map(|chunk| vec![0u8; chunk.len()]).collect()
}

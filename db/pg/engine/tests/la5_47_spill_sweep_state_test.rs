//! LA5_47 regressions: orphan spill directory sweeps register completion only
//! after every orphan is removed, roll back on failure or cancellation, and
//! stay deduplicated across concurrent spill devices.

use std::{
  cell::RefCell,
  error,
  ffi::OsString,
  future,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread,
  time::Duration,
};

use anydb_pg_engine::tier2::HioSpill;
use hio::{
  ErrorKind, IoError, IoResult, MockRuntime,
  fs::{
    ActiveDriver, ActiveFile, ActiveFuture, ActiveOpenOpt, FileStat, swap_active_driver,
    try_active_driver,
  },
};
use hio_exec::sleep;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Fault-injection settings and counters of [`FaultDriver`].
#[derive(Default)]
struct FaultState {
  fail_list: bool,
  block_list: bool,
  list_cnt: usize,
  fail_remove: Option<PathBuf>,
}

/// Active driver wrapper that injects list and unlink failures in tests.
struct FaultDriver {
  inner: Rc<dyn ActiveDriver>,
  state: Rc<RefCell<FaultState>>,
}

impl FaultDriver {
  fn new(inner: Rc<dyn ActiveDriver>) -> (Rc<Self>, Rc<RefCell<FaultState>>) {
    let state = Rc::new(RefCell::new(FaultState::default()));
    (
      Rc::new(Self {
        inner,
        state: Rc::clone(&state),
      }),
      state,
    )
  }
}

impl ActiveDriver for FaultDriver {
  fn open(
    &self,
    path: PathBuf,
    opt: ActiveOpenOpt,
  ) -> ActiveFuture<'static, IoResult<Rc<dyn ActiveFile>>> {
    self.inner.open(path, opt)
  }

  fn create_scratch(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<Rc<dyn ActiveFile>>> {
    self.inner.create_scratch(path)
  }

  fn remove_file(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>> {
    let fail = {
      let mut state = self.state.borrow_mut();
      if state.fail_remove.as_deref() == Some(path.as_path()) {
        state.fail_remove = None;
        true
      } else {
        false
      }
    };
    if fail {
      return Box::pin(async { Err(IoError::new(ErrorKind::Other)) });
    }
    self.inner.remove_file(path)
  }

  fn create_dir_all(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>> {
    self.inner.create_dir_all(path)
  }

  fn list_file_li(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<Vec<OsString>>> {
    let (block, fail) = {
      let mut state = self.state.borrow_mut();
      state.list_cnt += 1;
      (state.block_list, state.fail_list)
    };
    let inner = Rc::clone(&self.inner);
    Box::pin(async move {
      if block {
        future::pending::<()>().await;
      }
      if fail {
        return Err(IoError::new(ErrorKind::Other));
      }
      inner.list_file_li(path).await
    })
  }

  fn metadata(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<FileStat>> {
    self.inner.metadata(path)
  }
}

/// Builds a same-process, same-thread unregistered spill file name.
fn orphan_name(tag: u64) -> String {
  format!(
    "transition-{}-{:?}-{tag}-0.spill",
    process::id(),
    thread::current().id()
  )
}

async fn create_file(driver: &Rc<dyn ActiveDriver>, path: &Path, data: &[u8]) -> TestResult {
  if let Some(parent) = path.parent() {
    driver.create_dir_all(parent.to_path_buf()).await?;
  }
  let file = driver
    .open(
      path.to_path_buf(),
      ActiveOpenOpt {
        write: true,
        create: true,
        truncate: true,
        ..ActiveOpenOpt::default()
      },
    )
    .await?;
  let (res, _raw) = file.write_all_at(data.to_vec(), 0).await;
  res?;
  file.close().await?;
  Ok(())
}

async fn exists(driver: &Rc<dyn ActiveDriver>, path: &Path) -> bool {
  driver.metadata(path.to_path_buf()).await.is_ok()
}

async fn wait_gone(driver: &Rc<dyn ActiveDriver>, path: &Path) -> bool {
  for _ in 0..80 {
    if !exists(driver, path).await {
      return true;
    }
    sleep(Duration::from_millis(5)).await;
  }
  false
}

#[test]
fn la5_47_list_failure_retries_same_directory_after_recovery() -> TestResult {
  let rt = MockRuntime::new()?;
  let dir = PathBuf::from("/anydb-la5-47-list");
  let orphan = dir.join(orphan_name(9_100_001));
  let (driver, state) = rt.block_on(Box::pin(async {
    let inner = try_active_driver().ok_or("missing active fs driver")?;
    create_file(&inner, &orphan, b"orphan").await?;
    let (fault, state) = FaultDriver::new(inner);
    state.borrow_mut().fail_list = true;
    let driver: Rc<dyn ActiveDriver> = fault;
    let _ = swap_active_driver(Some(Rc::clone(&driver)));
    let _spill = HioSpill::new(Some(dir.clone()));
    for _ in 0..20 {
      if state.borrow().list_cnt > 0 {
        break;
      }
      sleep(Duration::from_millis(2)).await;
    }
    if state.borrow().list_cnt == 0 {
      return Err("expected failed orphan sweep list attempt".into());
    }
    sleep(Duration::from_millis(10)).await;
    Ok::<_, Box<dyn error::Error>>((driver, state))
  }))?;

  state.borrow_mut().fail_list = false;
  let gone = rt.block_on(Box::pin(async {
    let _ = swap_active_driver(Some(Rc::clone(&driver)));
    sleep(Duration::from_millis(100)).await;
    let _spill = HioSpill::new(Some(dir.clone()));
    wait_gone(&driver, &orphan).await
  }));
  assert!(
    gone,
    "list failure must retry the same directory after backoff"
  );
  Ok(())
}

#[test]
fn la5_47_partial_delete_failure_retries_then_stops_rescanning() -> TestResult {
  let rt = MockRuntime::new()?;
  let dir = PathBuf::from("/anydb-la5-47-delete");
  let first = dir.join(orphan_name(9_200_001));
  let second = dir.join(orphan_name(9_200_002));
  let (first_after, second_after, cnt_during_backoff, retry_gone, cnt_after_retry, cnt_after_done) =
    rt.block_on(Box::pin(async {
      let inner = try_active_driver().ok_or("missing active fs driver")?;
      create_file(&inner, &first, b"orphan-a").await?;
      create_file(&inner, &second, b"orphan-b").await?;
      let (fault, state) = FaultDriver::new(inner);
      state.borrow_mut().fail_remove = Some(first.clone());
      let driver: Rc<dyn ActiveDriver> = fault;
      let _ = swap_active_driver(Some(Rc::clone(&driver)));

      let _initial = HioSpill::new(Some(dir.clone()));
      for _ in 0..20 {
        if state.borrow().list_cnt > 0 && !exists(&driver, &second).await {
          break;
        }
        sleep(Duration::from_millis(2)).await;
      }
      sleep(Duration::from_millis(5)).await;
      let first_after = exists(&driver, &first).await;
      let second_after = exists(&driver, &second).await;

      let _during_backoff = HioSpill::new(Some(dir.clone()));
      sleep(Duration::from_millis(10)).await;
      let cnt_during_backoff = state.borrow().list_cnt;

      sleep(Duration::from_millis(100)).await;
      let _retry = HioSpill::new(Some(dir.clone()));
      let retry_gone = wait_gone(&driver, &first).await;
      let cnt_after_retry = state.borrow().list_cnt;

      let _done = HioSpill::new(Some(dir.clone()));
      sleep(Duration::from_millis(20)).await;
      let cnt_after_done = state.borrow().list_cnt;
      Ok::<_, Box<dyn error::Error>>((
        first_after,
        second_after,
        cnt_during_backoff,
        retry_gone,
        cnt_after_retry,
        cnt_after_done,
      ))
    }))?;

  assert!(first_after, "injected unlink failure must leave its orphan");
  assert!(
    !second_after,
    "partial sweep must still remove healthy orphans"
  );
  assert_eq!(
    cnt_during_backoff, 1,
    "backoff must suppress immediate rescan"
  );
  assert!(
    retry_gone,
    "retry after backoff must remove the remaining orphan"
  );
  assert_eq!(cnt_after_retry, 2);
  assert_eq!(cnt_after_done, 2, "completed directory must not rescan");
  Ok(())
}

#[test]
fn la5_47_concurrent_devices_share_one_inflight_sweep() -> TestResult {
  let rt = MockRuntime::new()?;
  let dir = PathBuf::from("/anydb-la5-47-concurrent");
  let orphan = dir.join(orphan_name(9_300_001));
  let (cnt_after_done, cnt_after_reuse) = rt.block_on(Box::pin(async {
    let inner = try_active_driver().ok_or("missing active fs driver")?;
    create_file(&inner, &orphan, b"orphan").await?;
    let (fault, state) = FaultDriver::new(inner);
    let driver: Rc<dyn ActiveDriver> = fault;
    let _ = swap_active_driver(Some(Rc::clone(&driver)));

    let spill_li: Vec<_> = (0..100).map(|_| HioSpill::new(Some(dir.clone()))).collect();
    if !wait_gone(&driver, &orphan).await {
      return Err("concurrent devices must still sweep the orphan".into());
    }
    let cnt_after_done = state.borrow().list_cnt;
    drop(spill_li);

    let _reused = HioSpill::new(Some(dir.clone()));
    sleep(Duration::from_millis(20)).await;
    let cnt_after_reuse = state.borrow().list_cnt;
    Ok::<_, Box<dyn error::Error>>((cnt_after_done, cnt_after_reuse))
  }))?;

  assert_eq!(
    cnt_after_done, 1,
    "same directory allows one in-flight sweep"
  );
  assert_eq!(cnt_after_reuse, 1, "completed directory must not rescan");
  Ok(())
}

#[test]
fn la5_47_cancelled_sweep_rolls_back_and_retries_after_backoff() -> TestResult {
  let dir = PathBuf::from("/anydb-la5-47-cancel");
  let orphan = dir.join(orphan_name(9_400_001));
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let inner = try_active_driver().ok_or("missing active fs driver")?;
    create_file(&inner, &orphan, b"orphan").await?;
    let (fault, state) = FaultDriver::new(inner);
    state.borrow_mut().block_list = true;
    let driver: Rc<dyn ActiveDriver> = fault;
    let _ = swap_active_driver(Some(Rc::clone(&driver)));
    let _spill = HioSpill::new(Some(dir.clone()));
    for _ in 0..20 {
      if state.borrow().list_cnt > 0 {
        break;
      }
      sleep(Duration::from_millis(2)).await;
    }
    if state.borrow().list_cnt == 0 {
      return Err("expected the cancelled sweep to reach directory listing".into());
    }
    Ok::<_, Box<dyn error::Error>>(())
  }))?;
  drop(rt);

  thread::sleep(Duration::from_millis(100));
  let rt = MockRuntime::new()?;
  let (gone, list_cnt) = rt.block_on(Box::pin(async {
    let inner = try_active_driver().ok_or("missing active fs driver")?;
    create_file(&inner, &orphan, b"orphan").await?;
    let (fault, state) = FaultDriver::new(inner);
    let driver: Rc<dyn ActiveDriver> = fault;
    let _ = swap_active_driver(Some(Rc::clone(&driver)));
    sleep(Duration::from_millis(100)).await;
    let _spill = HioSpill::new(Some(dir.clone()));
    let gone = wait_gone(&driver, &orphan).await;
    Ok::<_, Box<dyn error::Error>>((gone, state.borrow().list_cnt))
  }))?;
  assert!(
    gone,
    "cancelled sweep must roll back and retry after backoff"
  );
  assert_eq!(list_cnt, 1, "retry runtime must sweep the directory once");
  Ok(())
}

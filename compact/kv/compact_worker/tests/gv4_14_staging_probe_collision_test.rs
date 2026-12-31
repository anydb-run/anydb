//! GV4_14 integration coverage for staging directory probe caching and scratch collisions.

use core::{cell::Cell, error::Error};
use std::{
  env,
  ffi::OsString,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  thread,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_kv_compact_worker::StagingDir;
use hio::{
  IoResult, Runtime,
  fs::{
    ActiveDriver, ActiveFile, ActiveFuture, ActiveOpenOpt, FileStat, swap_active_driver,
    try_active_driver,
  },
};

const CORE_CNT: usize = 8;
const SPILL_CNT: usize = 100;
const REPEAT_SPILL_CNT: usize = 10;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Default)]
struct ProbeCounts {
  create_dir_all: Cell<usize>,
  metadata: Cell<usize>,
  probe: Cell<usize>,
  scratch: Cell<usize>,
}

struct CountingDriver {
  inner: Rc<dyn ActiveDriver>,
  counts: Rc<ProbeCounts>,
}

impl ActiveDriver for CountingDriver {
  fn open(
    &self,
    path: PathBuf,
    opt: ActiveOpenOpt,
  ) -> ActiveFuture<'static, IoResult<Rc<dyn ActiveFile>>> {
    self.inner.open(path, opt)
  }

  fn create_scratch(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<Rc<dyn ActiveFile>>> {
    self.counts.scratch.set(self.counts.scratch.get() + 1);
    let is_probe = path
      .file_name()
      .and_then(|name| name.to_str())
      .is_some_and(|name| name.starts_with("anydb-sst-probe"));
    if is_probe {
      self.counts.probe.set(self.counts.probe.get() + 1);
    }
    self.inner.create_scratch(path)
  }

  fn remove_file(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>> {
    self.inner.remove_file(path)
  }

  fn create_dir_all(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>> {
    self
      .counts
      .create_dir_all
      .set(self.counts.create_dir_all.get() + 1);
    self.inner.create_dir_all(path)
  }

  fn list_file_li(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<Vec<OsString>>> {
    self.inner.list_file_li(path)
  }

  fn metadata(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<FileStat>> {
    self.counts.metadata.set(self.counts.metadata.get() + 1);
    self.inner.metadata(path)
  }
}

fn temp_dir(tag: &str) -> TestResult<PathBuf> {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |dur| dur.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-gv4-14-{tag}-{}-{nanos}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

#[test]
fn repeated_spills_probe_staging_dir_once() -> TestResult {
  let dir = temp_dir("probe-once")?;
  let staging_path = dir.join("spill");
  let counts = Rc::new(ProbeCounts::default());
  let counts_run = Rc::clone(&counts);
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async move {
    let base = try_active_driver().ok_or_else(|| String::from("no active hio runtime driver"))?;
    let driver: Rc<dyn ActiveDriver> = Rc::new(CountingDriver {
      inner: base,
      counts: Rc::clone(&counts_run),
    });
    let prev = swap_active_driver(Some(driver));
    let staging = StagingDir::new(staging_path);
    let mut outcome = Ok::<(), String>(());
    for _ in 0..REPEAT_SPILL_CNT {
      let spill = match staging.scratch().await {
        Ok(file) => file,
        Err(err) => {
          outcome = Err(err.to_string());
          break;
        }
      };
      if let Err(err) = spill.close().await {
        outcome = Err(err.to_string());
        break;
      }
    }
    let _ = swap_active_driver(prev);
    outcome
  }))?;
  assert_eq!(
    counts.create_dir_all.get(),
    1,
    "{REPEAT_SPILL_CNT} spills of one job must create the staging directory once"
  );
  assert_eq!(
    counts.metadata.get(),
    1,
    "{REPEAT_SPILL_CNT} spills of one job must stat the staging directory once"
  );
  assert_eq!(
    counts.probe.get(),
    1,
    "{REPEAT_SPILL_CNT} spills of one job must probe the staging directory once"
  );
  assert_eq!(
    counts.scratch.get(),
    REPEAT_SPILL_CNT + 1,
    "only the cached probe and the requested spills may create scratch files"
  );
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

/// Spills from every core share one staging directory without `EEXIST` retries.
#[test]
fn concurrent_core_spills_never_collide() -> TestResult {
  let dir = temp_dir("cores")?;
  let staging_path = dir.join("spill");
  let mut handle_li = Vec::with_capacity(CORE_CNT);
  for _ in 0..CORE_CNT {
    let staging_path = staging_path.clone();
    handle_li.push(thread::spawn(move || -> Result<(), String> {
      let rt = Runtime::new().map_err(|err| err.to_string())?;
      rt.block_on(Box::pin(async move {
        let staging = StagingDir::new(staging_path);
        for _ in 0..SPILL_CNT {
          let file = staging.scratch().await.map_err(|err| err.to_string())?;
          file.close().await.map_err(|err| err.to_string())?;
        }
        Ok::<(), String>(())
      }))
    }));
  }
  for handle in handle_li {
    handle
      .join()
      .map_err(|_| String::from("staging core thread panicked"))??;
  }
  assert!(
    fs::read_dir(&staging_path)?.next().is_none(),
    "staging files must be unlinked before use"
  );
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

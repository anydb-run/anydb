//! LA5_46 regressions: orphan spill cleanup decides owner liveness through a
//! three-state cross-platform probe and keeps files it cannot verify.

use std::{
  env, error,
  ffi::OsStr,
  fs,
  path::{Path, PathBuf},
  process,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

#[cfg(target_os = "linux")]
use anydb_pg_engine::tier2::probe_pid_liveness_at;
use anydb_pg_engine::tier2::{HioSpill, PidLiveness, probe_pid_liveness};
use anydb_trigger::TransitionSpill;
use hio::{
  Runtime, current_driver,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt},
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_exec::sleep;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Spill roots created by one test, cleaned up on drop.
struct TempSpillRoots(Vec<PathBuf>);

impl TempSpillRoots {
  fn new(label: &str, cnt: usize) -> Result<Self, Box<dyn error::Error>> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |dur| dur.as_nanos());
    let base = env::temp_dir().join(format!("anydb-la5-46-{label}-{}-{nanos}", process::id()));
    let mut roots = Vec::with_capacity(cnt);
    for idx in 0..cnt {
      let path = base.join(format!("dir-{idx}"));
      fs::create_dir_all(&path)?;
      roots.push(path);
    }
    Ok(Self(roots))
  }

  fn path_li(&self) -> &[PathBuf] {
    &self.0
  }

  fn at(&self, idx: usize) -> &Path {
    &self.0[idx]
  }
}

impl Drop for TempSpillRoots {
  fn drop(&mut self) {
    for path in &self.0 {
      let _ = fs::remove_dir_all(path);
    }
  }
}

/// Spawns a child shell that writes one spill file named after its own pid and
/// then sleeps until the test kills it.
async fn spawn_spill_owner(dir: &Path) -> Result<u32, Box<dyn error::Error>> {
  let script = r#"printf live-segment > "$1/transition-$$-ThreadId(1)-1-0.spill"; exec sleep 30"#;
  let raw_args = [
    OsStr::new("-c"),
    OsStr::new(script),
    OsStr::new("spill-child"),
    dir.as_os_str(),
  ];
  let arg_li = raw_args
    .iter()
    .map(|arg| Path::new(arg).into())
    .collect::<Vec<_>>();
  let opt = SpawnOpt::new().with_arg_li(&arg_li);
  let spawned = current_driver().proc_spawn(Path::new("sh").into(), &opt, &[])?;
  Ok(spawned.pid)
}

/// Waits until the child-created spill file appears.
async fn wait_for_file(path: &Path) -> Result<(), Box<dyn error::Error>> {
  for _ in 0..200 {
    if path.is_file() {
      return Ok(());
    }
    sleep(Duration::from_millis(5)).await;
  }
  Err(format!("spill file {path:?} was never created").into())
}

/// Kills the spill-owning child and reaps it from the process table.
async fn reap_spill_owner(pid: u32) -> TestResult {
  current_driver().proc_kill(pid, ProcSignal::Kill)?;
  let status = wait_proc_exit(pid).await?;
  match status {
    ProcExitStatus::Signaled(_) => Ok(()),
    other => Err(format!("unexpected child status: {other:?}").into()),
  }
}

/// Spawns a child that exits immediately and returns its reaped pid.
fn reaped_exit_pid(rt: &Runtime) -> Result<u32, Box<dyn error::Error>> {
  rt.block_on(Box::pin(async {
    let raw_args = [OsStr::new("-c"), OsStr::new("exit 0")];
    let arg_li = raw_args
      .iter()
      .map(|arg| Path::new(arg).into())
      .collect::<Vec<_>>();
    let opt = SpawnOpt::new().with_arg_li(&arg_li);
    let spawned = current_driver().proc_spawn(Path::new("sh").into(), &opt, &[])?;
    let status = wait_proc_exit(spawned.pid).await?;
    if status != ProcExitStatus::Exited(0) {
      return Err(format!("unexpected exit status: {status:?}").into());
    }
    Ok::<u32, Box<dyn error::Error>>(spawned.pid)
  }))
}

/// Sweeps `dir` with `proc_root` as the Linux process table.
#[cfg(target_os = "linux")]
async fn sweep_with_proc_root(
  dir: &Path,
  proc_root: &Path,
) -> Result<usize, Box<dyn error::Error>> {
  let root = proc_root.to_path_buf();
  HioSpill::sweep_orphans_with(dir, move |pid| {
    let root = root.clone();
    async move { probe_pid_liveness_at(pid, &root).await }
  })
  .await
  .map_err(Into::into)
}

/// Counts of spill roots used by the bounded registry regression, chosen well
/// above the per-core swept directory capacity so eviction is exercised.
const ROOT_CNT: usize = 70;

#[test]
fn la5_46_bounded_swept_dir_registry_keeps_reclaiming_orphans() -> TestResult {
  let rt = Runtime::new()?;
  let dead_pid = reaped_exit_pid(&rt)?;
  let dead_orphan_name = format!("transition-{dead_pid}-ThreadId(1)-1-0.spill");

  let roots = TempSpillRoots::new("bounded", ROOT_CNT)?;
  for path in roots.path_li() {
    fs::write(path.join(&dead_orphan_name), b"dead-pid-orphan")?;
  }

  let (live_payload, remaining_orphan_cnt) = rt.block_on(Box::pin(async {
    // The first root keeps one live segment across the whole sweep churn so an
    // evicted and later re-swept directory must preserve live spill files.
    let mut live_spill = HioSpill::new(Some(roots.at(0).to_path_buf()));
    let live_handle = live_spill.write(b"live-segment".to_vec()).await?;

    // Constructing a spill device schedules one startup sweep per root; more
    // roots than the tracked capacity force registry eviction.
    let mut spill_li = Vec::with_capacity(ROOT_CNT);
    for path in roots.path_li() {
      spill_li.push(HioSpill::new(Some(path.clone())));
    }

    let mut remaining_orphan_cnt = 0usize;
    for _ in 0..100 {
      remaining_orphan_cnt = roots
        .path_li()
        .iter()
        .filter(|path| path.join(&dead_orphan_name).exists())
        .count();
      if remaining_orphan_cnt == 0 {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }

    drop(spill_li);
    let live_payload = live_spill.read(live_handle).await?;
    live_spill.discard(live_handle).await?;
    Ok::<_, Box<dyn error::Error>>((live_payload, remaining_orphan_cnt))
  }))?;

  assert_eq!(remaining_orphan_cnt, 0);
  assert_eq!(live_payload, b"live-segment");
  Ok(())
}

#[test]
fn la5_46_live_child_spill_is_reclaimed_only_after_exit() -> TestResult {
  let roots = TempSpillRoots::new("live-child", 1)?;
  let dir = roots.at(0).to_path_buf();
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let child_pid = spawn_spill_owner(&dir).await?;
    let spill_path = dir.join(format!("transition-{child_pid}-ThreadId(1)-1-0.spill"));
    wait_for_file(&spill_path).await?;
    assert_eq!(probe_pid_liveness(child_pid).await, PidLiveness::Alive);

    // A running owner keeps its spill file across a sweep.
    assert_eq!(HioSpill::sweep_orphans(&dir).await?, 0);
    assert_eq!(fs::read(&spill_path)?, b"live-segment");

    // Once the child is gone and reaped, the next sweep removes the file.
    reap_spill_owner(child_pid).await?;
    assert_eq!(probe_pid_liveness(child_pid).await, PidLiveness::Exited);
    assert_eq!(HioSpill::sweep_orphans(&dir).await?, 1);
    assert!(!spill_path.exists());

    // A second sweep finds nothing left to reclaim.
    assert_eq!(HioSpill::sweep_orphans(&dir).await?, 0);
    Ok::<_, Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn la5_46_unknown_owner_liveness_keeps_spill_file_readable() -> TestResult {
  let roots = TempSpillRoots::new("unknown-owner", 1)?;
  let dir = roots.at(0);
  let spill_path = dir.join("transition-4294967294-ThreadId(1)-1-0.spill");
  fs::write(&spill_path, b"live-segment")?;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let removed = HioSpill::sweep_orphans_with(dir, |_pid| async { PidLiveness::Unknown }).await?;
    assert_eq!(removed, 0);
    assert_eq!(fs::read(&spill_path)?, b"live-segment");

    let removed = HioSpill::sweep_orphans_with(dir, |_pid| async { PidLiveness::Exited }).await?;
    assert_eq!(removed, 1);
    assert!(!spill_path.exists());
    Ok::<_, Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn la5_46_unreadable_process_table_keeps_live_spill_file() -> TestResult {
  let roots = TempSpillRoots::new("proc-table", 1)?;
  let dir = roots.at(0).to_path_buf();
  let proc_roots = TempSpillRoots::new("proc-root", 1)?;
  let proc_root = proc_roots.at(0).to_path_buf();

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let child_pid = spawn_spill_owner(&dir).await?;
    let spill_path = dir.join(format!("transition-{child_pid}-ThreadId(1)-1-0.spill"));
    wait_for_file(&spill_path).await?;

    // A readable process table entry proves the owner is alive.
    fs::create_dir_all(proc_root.join(child_pid.to_string()))?;
    assert_eq!(sweep_with_proc_root(&dir, &proc_root).await?, 0);
    assert_eq!(fs::read(&spill_path)?, b"live-segment");

    // A temporarily unreadable process table proves nothing, so the file stays.
    fs::remove_dir_all(&proc_root)?;
    fs::write(&proc_root, b"not-a-directory")?;
    assert_eq!(sweep_with_proc_root(&dir, &proc_root).await?, 0);
    assert_eq!(fs::read(&spill_path)?, b"live-segment");

    // A readable table without the owner entry proves the owner exited.
    fs::remove_file(&proc_root)?;
    fs::create_dir_all(&proc_root)?;
    assert_eq!(sweep_with_proc_root(&dir, &proc_root).await?, 1);
    assert!(!spill_path.exists());

    reap_spill_owner(child_pid).await?;
    Ok::<_, Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

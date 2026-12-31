//! In-memory child process spawn and signal state machine ([`ProcSpawnDriver`]).

use std::{ffi::OsString, io, path::PathBuf};

use hio_trait::{
  IoResult, PathView, ProcExitStatus, ProcSignal, ProcSpawnDriver, SpawnOpt, SpawnedProc, StdioMode,
};
use ihash::{HashMap, HashMapExt};

use crate::{
  driver::{MockDriver, wake_all},
  error::err,
};

/// Base pid assigned to the first spawned simulated child process.
const BASE_CHILD_PID: u32 = 1000;
/// Base pseudo-handle assigned to scripted standard pipes.
const BASE_PIPE_HANDLE: u64 = 10_000;

/// Recorded spawn parameters and signal history of one simulated child process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockSpawnRecord {
  /// Program path passed to `proc_spawn`.
  pub program: PathBuf,
  /// Argument list excluding `program`.
  pub arg_li: Vec<OsString>,
  /// Environment overrides passed to `proc_spawn`.
  pub env_li: Vec<(OsString, OsString)>,
  /// Working directory passed to `proc_spawn`.
  pub cwd: Option<PathBuf>,
  /// Inherited handle allow-list passed to `proc_spawn`.
  pub inherit_li: Vec<u64>,
  /// Assigned simulated pid.
  pub pid: u32,
  /// Signals delivered to this process via `proc_kill`.
  pub signal_li: Vec<ProcSignal>,
  /// Whether the process is currently suspended (`Suspend` without subsequent `Resume`).
  pub suspended: bool,
}

pub(crate) struct ProcState {
  next_pid: u32,
  next_pipe: u64,
  proc_map: HashMap<u32, MockSpawnRecord>,
}

impl ProcState {
  pub(crate) fn new() -> Self {
    Self {
      next_pid: BASE_CHILD_PID,
      next_pipe: BASE_PIPE_HANDLE,
      proc_map: HashMap::new(),
    }
  }

  /// Allocates a pseudo-handle for one scripted standard pipe.
  ///
  /// The handles are record-only markers: the mock never wires them to a
  /// readable pipe, and no adopt or transfer path exists, so tests assert on
  /// their presence to check the requested `StdioMode` and nothing else.
  fn alloc_pipe(&mut self) -> u64 {
    let id = self.next_pipe;
    self.next_pipe = self.next_pipe.wrapping_add(1).max(BASE_PIPE_HANDLE);
    id
  }

  fn spawn(
    &mut self,
    program: PathView<'_>,
    opt: &SpawnOpt<'_>,
    inherit_li: &[u64],
  ) -> IoResult<SpawnedProc<u64>> {
    if program.is_empty() {
      return Err(err(
        io::ErrorKind::InvalidInput,
        "spawn program path cannot be empty",
      ));
    }
    let pid = loop {
      let cand = self.next_pid;
      self.next_pid = self.next_pid.wrapping_add(1).max(BASE_CHILD_PID);
      if !self.proc_map.contains_key(&cand) {
        break cand;
      }
    };
    // Record-only pipe pseudo-handles, see `alloc_pipe`.
    let stdin = matches!(opt.stdin, StdioMode::Pipe).then(|| self.alloc_pipe());
    let stdout = matches!(opt.stdout, StdioMode::Pipe).then(|| self.alloc_pipe());
    let stderr = matches!(opt.stderr, StdioMode::Pipe).then(|| self.alloc_pipe());

    let rec = MockSpawnRecord {
      program: program.to_path_buf(),
      arg_li: opt
        .arg_li
        .iter()
        .map(|s| s.to_path_buf().into_os_string())
        .collect(),
      env_li: opt
        .env_li
        .iter()
        .map(|(k, v)| {
          (
            k.to_path_buf().into_os_string(),
            v.to_path_buf().into_os_string(),
          )
        })
        .collect(),
      cwd: opt.cwd.map(|p| p.to_path_buf()),
      inherit_li: inherit_li.to_vec(),
      pid,
      signal_li: Vec::new(),
      suspended: false,
    };
    self.proc_map.insert(pid, rec);
    Ok(SpawnedProc {
      pid,
      stdin,
      stdout,
      stderr,
    })
  }

  fn deliver_signal(&mut self, pid: u32, sig: ProcSignal) -> IoResult<Option<ProcExitStatus>> {
    let rec = self
      .proc_map
      .get_mut(&pid)
      .ok_or_else(|| err(io::ErrorKind::NotFound, "simulated child pid not found"))?;
    rec.signal_li.push(sig);
    let term_status = match sig {
      ProcSignal::Suspend => {
        rec.suspended = true;
        None
      }
      ProcSignal::Resume => {
        rec.suspended = false;
        None
      }
      ProcSignal::Interrupt => Some(ProcExitStatus::Signaled(2)),
      ProcSignal::Terminate => Some(ProcExitStatus::Signaled(15)),
      ProcSignal::Kill => Some(ProcExitStatus::Signaled(9)),
    };
    Ok(term_status)
  }
}

impl ProcSpawnDriver for MockDriver {
  type RawHandle = u64;

  fn proc_spawn(
    &self,
    program: PathView<'_>,
    opt: &SpawnOpt<'_>,
    inherit_li: &[Self::RawHandle],
  ) -> IoResult<SpawnedProc<Self::RawHandle>> {
    self
      .inner()
      .borrow_mut()
      .proc
      .spawn(program, opt, inherit_li)
  }

  fn proc_kill(&self, pid: u32, sig: ProcSignal) -> IoResult<()> {
    let waker_li = {
      let mut inner = self.inner().borrow_mut();
      let exit = inner.proc.deliver_signal(pid, sig)?;
      match exit {
        Some(status) => inner.watch.set_proc_exit(pid, status),
        None => Vec::new(),
      }
    };
    wake_all(waker_li);
    Ok(())
  }
}

impl MockDriver {
  /// Returns the recorded spawn state and signal log of simulated child `pid`.
  pub fn proc_record(&self, pid: u32) -> Option<MockSpawnRecord> {
    self.inner().borrow().proc.proc_map.get(&pid).cloned()
  }
}

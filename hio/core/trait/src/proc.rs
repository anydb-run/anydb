//! Child process spawning and signal control contract.
//!
//! Provides portable non-shell process spawn options including explicit
//! inherited descriptors and standard-stream inheritance/pipe wiring.

use crate::{IoDriver, IoResult, PathView};

/// How a standard stream (`stdin`, `stdout`, `stderr`) is connected to a child.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub enum StdioMode {
  /// Share the parent process descriptor as is.
  #[default]
  Inherit,
  /// Redirect to the null device (`/dev/null` or `NUL`).
  Null,
  /// Open a fresh pipe whose parent end is returned on [`SpawnedProc`].
  Pipe,
}

/// Signal sent to a child process via [`ProcSpawnDriver::proc_kill`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProcSignal {
  /// Graceful interrupt (`SIGINT` / `CTRL_BREAK_EVENT`).
  Interrupt,
  /// Termination request (`SIGTERM`).
  Terminate,
  /// Unconditional kill (`SIGKILL` / `TerminateProcess`).
  Kill,
  /// Suspends process execution (`SIGSTOP` / `NtSuspendProcess`).
  Suspend,
  /// Resumes a suspended process (`SIGCONT` / `NtResumeProcess`).
  Resume,
}

/// Process launch configuration borrowed cleanly by the caller.
#[derive(Debug, Clone, Copy, Default)]
pub struct SpawnOpt<'a> {
  /// Arguments excluding `argv[0]`.
  pub arg_li: &'a [PathView<'a>],
  /// Environment key-value pairs applied over or alongside the host environment.
  pub env_li: &'a [(PathView<'a>, PathView<'a>)],
  /// Optional working directory for the child process.
  pub cwd: Option<PathView<'a>>,
  /// Standard input disposition.
  pub stdin: StdioMode,
  /// Standard output disposition.
  pub stdout: StdioMode,
  /// Standard error disposition.
  pub stderr: StdioMode,
}

impl<'a> SpawnOpt<'a> {
  /// Default options inheriting standard streams, environment and cwd.
  #[inline]
  pub const fn new() -> Self {
    Self {
      arg_li: &[],
      env_li: &[],
      cwd: None,
      stdin: StdioMode::Inherit,
      stdout: StdioMode::Inherit,
      stderr: StdioMode::Inherit,
    }
  }

  /// Sets argument list (excluding `program`).
  #[inline]
  pub const fn with_arg_li(mut self, arg_li: &'a [PathView<'a>]) -> Self {
    self.arg_li = arg_li;
    self
  }

  /// Sets environment variable overrides.
  #[inline]
  pub const fn with_env_li(mut self, env_li: &'a [(PathView<'a>, PathView<'a>)]) -> Self {
    self.env_li = env_li;
    self
  }

  /// Sets working directory.
  #[inline]
  pub const fn with_cwd(mut self, cwd: Option<PathView<'a>>) -> Self {
    self.cwd = cwd;
    self
  }

  /// Sets `stdin` disposition.
  #[inline]
  pub const fn with_stdin(mut self, stdin: StdioMode) -> Self {
    self.stdin = stdin;
    self
  }

  /// Sets `stdout` disposition.
  #[inline]
  pub const fn with_stdout(mut self, stdout: StdioMode) -> Self {
    self.stdout = stdout;
    self
  }

  /// Sets `stderr` disposition.
  #[inline]
  pub const fn with_stderr(mut self, stderr: StdioMode) -> Self {
    self.stderr = stderr;
    self
  }
}

/// Spawned child metadata and optional pipe handles owned by the parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpawnedProc<H: Copy> {
  /// Child OS process identifier.
  pub pid: u32,
  /// Parent write end when `stdin == StdioMode::Pipe`.
  pub stdin: Option<H>,
  /// Parent read end when `stdout == StdioMode::Pipe`.
  pub stdout: Option<H>,
  /// Parent read end when `stderr == StdioMode::Pipe`.
  pub stderr: Option<H>,
}

/// Cross-platform child process spawn and termination contract.
pub trait ProcSpawnDriver: IoDriver + Sized {
  /// Native handle type accepted in `inherit_li` and returned for pipes.
  type RawHandle: Copy;

  /// Spawns `program` with explicit `opt` and inherited handle allow-list `inherit_li`.
  ///
  /// Handles outside standard streams and `inherit_li` must remain closed on
  /// exec (`CLOEXEC` / `PROC_THREAD_ATTRIBUTE_HANDLE_LIST`).
  fn proc_spawn(
    &self,
    program: PathView<'_>,
    opt: &SpawnOpt<'_>,
    inherit_li: &[Self::RawHandle],
  ) -> IoResult<SpawnedProc<Self::RawHandle>>;

  /// Delivers `sig` to process `pid`.
  fn proc_kill(&self, pid: u32, sig: ProcSignal) -> IoResult<()>;
}

#![cfg(all(target_os = "linux", feature = "proc"))]

//! Race-free Linux child spawning and signal delivery.
//!
//! Every decision that can allocate or resolve on its own — searching `PATH`,
//! merging the child environment, encoding `argv` and `envp`, validating the
//! inherited-descriptor allow-list and wiring the standard streams — happens
//! before `fork`, so the child only runs async-signal-safe system calls.
//!
//! The child reports an `execve` failure through a close-on-exec error pipe:
//! the parent reads EOF when the new image started and a four-byte errno when
//! it did not, then reaps the failed child, so a rejected launch never leaves a
//! zombie behind. Every descriptor the child keeps is lifted above the
//! inherited range, which makes the `dup2` wiring onto `0`/`1`/`2` unable to
//! clobber an allow-listed handle or another child pipe end.

use std::{
  env,
  ffi::{CStr, CString, OsStr},
  io,
  mem::MaybeUninit,
  os::{
    fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd},
    unix::ffi::OsStrExt,
  },
  ptr,
};

use hio_posix::{
  err::{retry_eintr, retry_eintr_size},
  guard::check_raw_fd,
  proc::build_envp,
};
use hio_trait::{ErrorKind, IoError, IoResult, PathView, SpawnOpt, SpawnedProc, StdioMode};
use libc::{
  _exit, EACCES, EINTR, ENOENT, F_DUPFD_CLOEXEC, F_GETFD, F_SETFD, O_CLOEXEC, O_DIRECTORY,
  O_RDONLY, O_WRONLY, S_IFMT, S_IFREG, SYS_close_range, SYS_getdents64, X_OK, access, c_char,
  c_int, c_void, chdir, close, dup2, execve, fcntl, fork, open, pid_t, pipe2, read, stat, syscall,
  waitpid, write,
};

use crate::dirent;

/// Descriptor of the last standard stream (`stderr`).
const STDERR_FD: RawFd = 2;

/// First descriptor above the standard streams.
const FIRST_DYNAMIC_FD: u32 = 3;

/// Count of standard streams wired per child.
const STDIO_CNT: usize = 3;

/// Byte length of the child's `execve` errno report.
const EXEC_ERR_BYTE: usize = 4;

/// Exit status used when the child cannot reach `execve`.
const CHILD_EXIT: c_int = 127;

/// Stack buffer one fallback `getdents64` batch fills.
const FD_DIR_BUF_BYTE: usize = 4096;

/// Search path used when no merged or host environment entry sets `PATH`.
const DEFAULT_PATH: &[u8] = b"/bin:/usr/bin";

/// Path of the null device.
const DEV_NULL: &CStr = c"/dev/null";

/// Directory exposing this process's open descriptors.
const PROC_SELF_FD: &CStr = c"/proc/self/fd";

/// Standard-stream wiring prepared for one child descriptor.
enum StdioChild {
  /// The child keeps the parent's descriptor.
  Inherit,
  /// The child end opened on `/dev/null`.
  Null(OwnedFd),
  /// The child end of a pipe shared with its parent.
  Pipe(OwnedFd),
}

/// Pre-built data the child reads after `fork`.
///
/// Every field owns or borrows storage that is already allocated before the
/// fork, so the child never reaches an allocator.
struct ChildCtx<'a> {
  /// Resolved executable path.
  cprog: &'a CString,
  /// `NULL`-terminated argument vector starting with the caller's program name.
  argv_li: &'a [*mut c_char],
  /// `NULL`-terminated environment vector.
  envp_li: &'a [*mut c_char],
  /// Optional working directory.
  ccwd: Option<&'a CString>,
  /// Standard stream wiring for `0`, `1` and `2`.
  stdio: &'a [StdioChild; STDIO_CNT],
  /// Sorted descriptors the child must keep across `execve`.
  keep_li: &'a [RawFd],
  /// Child write end of the error pipe.
  err_wr: RawFd,
}

/// Result of probing one `PATH` candidate.
enum CandState {
  /// Regular file the caller may execute.
  Exec,
  /// Regular file this user may not execute.
  Denied,
  /// Absent or not a regular file.
  Missing,
}

/// Encodes `byte_li` as one C string, rejecting an interior NUL byte.
#[inline]
fn cstring(byte_li: &[u8]) -> IoResult<CString> {
  CString::new(byte_li).map_err(|_| IoError::new(ErrorKind::InvalidInput))
}

/// Reads the current `errno` without formatting it.
///
/// The child calls this after a failed system call; an OS error is stored
/// inline, so no allocation happens here.
#[inline]
fn errno() -> c_int {
  // SAFETY: `__errno_location` returns this thread's errno slot, always valid.
  unsafe { *libc::__errno_location() }
}

/// Classifies one candidate by regular-file type and execute permission.
fn probe_candidate(ccand: &CString) -> CandState {
  let mut st = MaybeUninit::<stat>::uninit();
  // SAFETY: `ccand` owns a NUL-terminated path and `st` is writable storage for
  // exactly one `stat`.
  if retry_eintr(|| unsafe { stat(ccand.as_ptr(), st.as_mut_ptr()) }).is_err() {
    return CandState::Missing;
  }
  // SAFETY: the successful call initialized `st`.
  let st = unsafe { st.assume_init() };
  if st.st_mode & S_IFMT != S_IFREG {
    return CandState::Missing;
  }
  // SAFETY: `ccand` owns a NUL-terminated path alive for the call.
  if retry_eintr(|| unsafe { access(ccand.as_ptr(), X_OK) }).is_ok() {
    CandState::Exec
  } else {
    CandState::Denied
  }
}

/// Resolves `program` to one executable path before `fork`.
///
/// A name containing `/` is used verbatim; a bare name is searched through the
/// merged `PATH`, and the first non-executable regular file decides `EACCES`
/// when no candidate runs.
fn resolve_program(program: &[u8], envp_li: &[CString]) -> IoResult<CString> {
  if program.contains(&b'/') {
    return cstring(program);
  }
  let host_path = env::var_os("PATH");
  let path = envp_li
    .iter()
    .find_map(|entry| entry.as_bytes().strip_prefix(b"PATH="))
    .or_else(|| host_path.as_deref().map(OsStr::as_bytes))
    .unwrap_or(DEFAULT_PATH);
  let mut denied = false;
  for dir in path.split(|&byte| byte == b':') {
    let mut cand = Vec::with_capacity(dir.len() + program.len() + 1);
    if !dir.is_empty() {
      cand.extend_from_slice(dir);
      cand.push(b'/');
    }
    cand.extend_from_slice(program);
    let Ok(ccand) = CString::new(cand) else {
      continue;
    };
    match probe_candidate(&ccand) {
      CandState::Exec => return Ok(ccand),
      CandState::Denied => denied = true,
      CandState::Missing => {}
    }
  }
  let code = if denied { EACCES } else { ENOENT };
  Err(IoError::from(io::Error::from_raw_os_error(code)))
}

/// Creates one close-on-exec pipe.
fn create_pipe() -> IoResult<(OwnedFd, OwnedFd)> {
  let mut raw = [0 as c_int; 2];
  retry_eintr(|| {
    // SAFETY: `raw` points to two writable slots for the new descriptors.
    unsafe { pipe2(raw.as_mut_ptr(), O_CLOEXEC) }
  })?;
  // SAFETY: both descriptors are fresh and their ownership moves here once.
  Ok(unsafe { (OwnedFd::from_raw_fd(raw[0]), OwnedFd::from_raw_fd(raw[1])) })
}

/// Opens the null device for one child stream.
fn open_null(is_input: bool) -> IoResult<OwnedFd> {
  let flag = if is_input { O_RDONLY } else { O_WRONLY } | O_CLOEXEC;
  let raw = retry_eintr(|| {
    // SAFETY: `DEV_NULL` is a NUL-terminated path and every flag bit is valid.
    unsafe { open(DEV_NULL.as_ptr(), flag) }
  })?;
  // SAFETY: the successful call returned one fresh descriptor owned here.
  Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

/// Moves `fd` at or above `min_fd` so no later `dup2` can clobber it.
fn lift_fd(fd: OwnedFd, min_fd: RawFd) -> IoResult<OwnedFd> {
  if fd.as_raw_fd() >= min_fd {
    return Ok(fd);
  }
  let raw = retry_eintr(|| {
    // SAFETY: `fd` is live and `min_fd` is a valid lower bound.
    unsafe { fcntl(fd.as_raw_fd(), F_DUPFD_CLOEXEC, min_fd) }
  })?;
  // SAFETY: the successful call returned one fresh descriptor owned here; the
  // original `fd` closes when it drops at the end of this call.
  Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

/// Builds the parent and child ends of one requested stream disposition.
fn wire_stdio(
  mode: StdioMode,
  is_input: bool,
  min_fd: RawFd,
) -> IoResult<(Option<OwnedFd>, StdioChild)> {
  match mode {
    StdioMode::Inherit => Ok((None, StdioChild::Inherit)),
    StdioMode::Null => {
      let fd = lift_fd(open_null(is_input)?, min_fd)?;
      Ok((None, StdioChild::Null(fd)))
    }
    StdioMode::Pipe => {
      let (rd, wr) = create_pipe()?;
      let (parent, child) = if is_input { (wr, rd) } else { (rd, wr) };
      let parent = lift_fd(parent, min_fd)?;
      let child = lift_fd(child, min_fd)?;
      Ok((Some(parent), StdioChild::Pipe(child)))
    }
  }
}

/// Builds the sorted, deduplicated descriptors the child must inherit.
fn build_keep_li(inherit_li: &[RawFd]) -> Vec<RawFd> {
  let mut keep_li: Vec<RawFd> = inherit_li
    .iter()
    .copied()
    .filter(|&fd| fd > STDERR_FD)
    .collect();
  keep_li.sort_unstable();
  keep_li.dedup();
  keep_li
}

/// Wires one standard stream to its prepared child end.
fn wire_target(target: RawFd, item: &StdioChild, err_wr: RawFd) {
  match item {
    StdioChild::Inherit => {
      // SAFETY: probing and clearing the flags of a standard descriptor only
      // touches this process's descriptor table.
      unsafe {
        if fcntl(target, F_GETFD) >= 0 {
          let _ = fcntl(target, F_SETFD, 0);
        }
      }
    }
    StdioChild::Null(fd) | StdioChild::Pipe(fd) => {
      // `lift_fd` placed every child end at or above `FIRST_DYNAMIC_FD`, so it
      // never aliases the `0..=2` target and `dup2` always moves it.
      // SAFETY: both descriptors belong to this child, and `dup2` atomically
      // clears `FD_CLOEXEC` on `target`.
      unsafe {
        if dup2(fd.as_raw_fd(), target) < 0 {
          fail_child(err_wr, errno());
        }
      }
    }
  }
}

/// Reports `code` to the parent and terminates the child immediately.
fn fail_child(err_wr: RawFd, code: c_int) -> ! {
  let buf = code.to_ne_bytes();
  loop {
    // SAFETY: `err_wr` is this child's error pipe and `buf` is a live 4-byte
    // buffer; a short write of an atomic report is not retried.
    let written = unsafe { write(err_wr, buf.as_ptr().cast::<c_void>(), buf.len()) };
    if written >= 0 || errno() != EINTR {
      break;
    }
  }
  // SAFETY: `_exit` terminates this process without running destructors, which
  // is what a post-`fork` child requires.
  unsafe { _exit(CHILD_EXIT) }
}

/// Closes every descriptor in `first..=last`, reporting success.
///
/// Every failure reports `false` so the caller falls back to the
/// [`close_via_proc`] walk. This includes a seccomp policy that answers
/// `close_range` with `EPERM`, as Docker and gVisor do: treating that as a
/// capability answer would leave the child every descriptor above the
/// standard streams open.
fn close_range_gap(first: u32, last: u32) -> bool {
  // SAFETY: `close_range` takes three integer arguments and touches no memory.
  let rc = unsafe { syscall(SYS_close_range, first, last, 0u32) };
  rc == 0
}

/// Parses one decimal descriptor number from a `linux_dirent64` name.
fn parse_fd(name: &[u8]) -> Option<RawFd> {
  let mut val: RawFd = 0;
  let mut any = false;
  for &byte in name {
    if byte == 0 {
      break;
    }
    if !byte.is_ascii_digit() {
      return None;
    }
    val = val.checked_mul(10)?.checked_add(RawFd::from(byte - b'0'))?;
    any = true;
  }
  any.then_some(val)
}

/// Closes unprotected descriptors through a stack buffer instead of
/// `close_range`.
///
/// This is the fallback for a kernel whose `close_range` fails for any
/// reason, which `close_unwanted` reaches from the forked child of
/// [`proc_spawn`]. It is exposed so the fork integration test can drive the
/// walker directly.
///
/// `keep_li` must be sorted ascending, the order `build_keep_li` produces;
/// the membership test is then a binary search over the child's allow-list.
pub fn close_via_proc(keep_li: &[RawFd], err_wr: u32) {
  // SAFETY: `PROC_SELF_FD` is a NUL-terminated path and every flag bit is valid.
  let dir_fd = unsafe { open(PROC_SELF_FD.as_ptr(), O_RDONLY | O_DIRECTORY | O_CLOEXEC) };
  if dir_fd < 0 {
    return;
  }
  let mut buf = [0u8; FD_DIR_BUF_BYTE];
  // A signal interruption retries the batch instead of abandoning the walk,
  // which would leak every remaining descriptor to the child.
  while let Ok(n) = retry_eintr_size(|| {
    // SAFETY: `dir_fd` is an open directory and `buf` offers its whole length
    // as writable stack memory.
    unsafe { syscall(SYS_getdents64, dir_fd, buf.as_mut_ptr(), buf.len()) as isize }
  }) {
    if n == 0 {
      break;
    }
    let mut off = 0usize;
    while off < n {
      let Some((ent, next)) = dirent::decode(&buf[..n], off) else {
        break;
      };
      off = next;
      if let Some(fd) = parse_fd(ent.name) {
        // The directory descriptor itself is the cursor of this walk: closing
        // it would abort the enumeration and leave the rest open.
        let unprotected = fd > STDERR_FD
          && fd != dir_fd
          && u32::try_from(fd).is_ok_and(|fd_u| fd_u != err_wr)
          && keep_li.binary_search(&fd).is_err();
        if unprotected {
          // SAFETY: closing a descriptor only touches this process's fd table.
          unsafe {
            let _ = close(fd);
          }
        }
      }
    }
  }
  // SAFETY: `dir_fd` was opened here and is not needed any more.
  unsafe {
    let _ = close(dir_fd);
  }
}

/// Closes every descriptor above the standard streams except the allow-list.
fn close_unwanted(keep_li: &[RawFd], err_wr: RawFd) {
  // `proc_spawn` lifts `err_wr` above every keep entry, and `build_keep_li`
  // excludes the standard streams, so both values are non-negative ordered
  // descriptors: `err_u` is strictly greater than every `fd`.
  let err_u = err_wr as u32;
  let mut lo = FIRST_DYNAMIC_FD;
  for &raw in keep_li {
    let fd = raw as u32;
    if lo < fd && !close_range_gap(lo, fd - 1) {
      close_via_proc(keep_li, err_u);
      return;
    }
    lo = fd.saturating_add(1);
  }
  if lo < err_u && !close_range_gap(lo, err_u - 1) {
    close_via_proc(keep_li, err_u);
    return;
  }
  if !close_range_gap(err_u + 1, u32::MAX) {
    close_via_proc(keep_li, err_u);
  }
}

/// Runs in the forked child; every call here is async-signal-safe.
fn child_exec(ctx: &ChildCtx<'_>) -> ! {
  for (target, item) in ctx.stdio.iter().enumerate() {
    wire_target(target as RawFd, item, ctx.err_wr);
  }
  for &fd in ctx.keep_li {
    // SAFETY: pre-fork validation proved `fd` open; clearing `FD_CLOEXEC` is
    // best effort and touches only the descriptor table.
    unsafe {
      let _ = fcntl(fd, F_SETFD, 0);
    }
  }
  close_unwanted(ctx.keep_li, ctx.err_wr);
  if let Some(ccwd) = ctx.ccwd {
    // SAFETY: `ccwd` owns a NUL-terminated path alive in this child.
    if unsafe { chdir(ccwd.as_ptr()) } < 0 {
      fail_child(ctx.err_wr, errno());
    }
  }
  // SAFETY: `cprog` owns a NUL-terminated path and both pointer arrays are
  // `NULL`-terminated and alive in this child.
  unsafe {
    execve(
      ctx.cprog.as_ptr(),
      ctx.argv_li.as_ptr().cast::<*const c_char>(),
      ctx.envp_li.as_ptr().cast::<*const c_char>(),
    );
  }
  fail_child(ctx.err_wr, errno());
}

/// Reads the four-byte `execve` errno report, or `None` on a clean EOF.
fn read_exec_err(rd: RawFd) -> IoResult<Option<c_int>> {
  let mut buf = [0u8; EXEC_ERR_BYTE];
  let mut got = 0usize;
  while got < buf.len() {
    let slot = &mut buf[got..];
    // SAFETY: `rd` is an open pipe read end and `slot` is writable memory.
    let n =
      retry_eintr_size(|| unsafe { read(rd, slot.as_mut_ptr().cast::<c_void>(), slot.len()) })?;
    if n == 0 {
      break;
    }
    got += n;
  }
  match got {
    EXEC_ERR_BYTE => Ok(Some(c_int::from_ne_bytes(buf))),
    0 => Ok(None),
    _ => Err(IoError::new(ErrorKind::UnexpectedEof)),
  }
}

/// Reaps one failed child without leaving a zombie.
fn reap_child(pid: pid_t) {
  let mut status: c_int = 0;
  // SAFETY: `pid` is a direct child of this process that has not been reaped.
  let _ = retry_eintr(|| unsafe { waitpid(pid, &raw mut status, 0) });
}

/// Spawns `program` with `opt`, passing only `inherit_li` beyond standard
/// streams.
///
/// Handles are validated and every child-side descriptor is lifted above the
/// inherited range before `fork`, so the child only runs async-signal-safe
/// system calls. A failed `execve` is reported as the underlying errno and its
/// child is reaped before this call returns.
pub fn proc_spawn(
  program: PathView<'_>,
  opt: &SpawnOpt<'_>,
  inherit_li: &[RawFd],
) -> IoResult<SpawnedProc<RawFd>> {
  for &fd in inherit_li {
    check_raw_fd(fd)?;
  }
  let prog_byte = program.as_bytes();
  if prog_byte.is_empty() {
    return Err(IoError::from(io::Error::from_raw_os_error(ENOENT)));
  }
  if prog_byte.contains(&0) {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  let arg_cstr_li = opt
    .arg_li
    .iter()
    .map(|arg| cstring(arg.as_bytes()))
    .collect::<IoResult<Vec<_>>>()?;
  let ccwd = opt.cwd.map(|cwd| cstring(cwd.as_bytes())).transpose()?;
  let env_cstr_li = build_envp(opt.env_li)?;
  let cprog = resolve_program(prog_byte, &env_cstr_li)?;

  // argv[0] keeps the caller's program name: busybox-style multi-call
  // binaries dispatch on it. `cprog` only names the file `execve` runs and
  // never leaks into the argument vector.
  let argv0 = cstring(prog_byte)?;
  let mut argv_ptr_li: Vec<*mut c_char> = Vec::with_capacity(arg_cstr_li.len() + 2);
  argv_ptr_li.push(argv0.as_ptr().cast_mut());
  argv_ptr_li.extend(arg_cstr_li.iter().map(|arg| arg.as_ptr().cast_mut()));
  argv_ptr_li.push(ptr::null_mut());
  let mut envp_ptr_li: Vec<*mut c_char> = Vec::with_capacity(env_cstr_li.len() + 1);
  envp_ptr_li.extend(env_cstr_li.iter().map(|entry| entry.as_ptr().cast_mut()));
  envp_ptr_li.push(ptr::null_mut());

  let max_fd = inherit_li
    .iter()
    .copied()
    .fold(STDERR_FD, |max, fd| max.max(fd));
  let min_fd = max_fd.saturating_add(1);

  let (err_rd, err_wr) = create_pipe()?;
  let err_wr = lift_fd(err_wr, min_fd)?;
  let (stdin_parent, stdin_child) = wire_stdio(opt.stdin, true, min_fd)?;
  let (stdout_parent, stdout_child) = wire_stdio(opt.stdout, false, min_fd)?;
  let (stderr_parent, stderr_child) = wire_stdio(opt.stderr, false, min_fd)?;
  let stdio = [stdin_child, stdout_child, stderr_child];
  let keep_li = build_keep_li(inherit_li);

  let ctx = ChildCtx {
    cprog: &cprog,
    argv_li: &argv_ptr_li,
    envp_li: &envp_ptr_li,
    ccwd: ccwd.as_ref(),
    stdio: &stdio,
    keep_li: &keep_li,
    err_wr: err_wr.as_raw_fd(),
  };
  let pid = retry_eintr(|| {
    // SAFETY: `fork` duplicates this process; both branches return through the
    // same call and the child immediately enters `child_exec`.
    unsafe { fork() }
  })?;
  if pid == 0 {
    child_exec(&ctx);
  }

  // The child owns its ends now; dropping them here makes a successful
  // `execve` close the error pipe so the read below observes EOF.
  drop(stdio);
  drop(err_wr);

  let code = read_exec_err(err_rd.as_raw_fd());
  drop(err_rd);
  match code {
    Ok(None) => {}
    Ok(Some(code)) => {
      reap_child(pid);
      return Err(IoError::from(io::Error::from_raw_os_error(code)));
    }
    // A malformed report still leaves a child to reap: no launch path may
    // leave a zombie behind.
    Err(err) => {
      reap_child(pid);
      return Err(err);
    }
  }
  Ok(SpawnedProc {
    pid: pid as u32,
    stdin: stdin_parent.map(IntoRawFd::into_raw_fd),
    stdout: stdout_parent.map(IntoRawFd::into_raw_fd),
    stderr: stderr_parent.map(IntoRawFd::into_raw_fd),
  })
}

/// Implements [`hio_trait::ProcSpawnDriver`] for one Linux backend driver.
///
/// The race-free `fork`/`execve` spawner is shared by both Linux loops, so one
/// declarative expansion attaches it to a driver without repeating the
/// forwarding calls.
///
/// The expansion calls `::hio_posix::proc::proc_kill`, so a crate that invokes
/// this macro must depend on `hio_posix` directly (on Linux targets) with its
/// `proc` feature enabled.
#[macro_export]
macro_rules! proc_spawn_driver_impl {
  ($driver:ty) => {
    impl ::hio_trait::ProcSpawnDriver for $driver {
      type RawHandle = ::std::os::fd::RawFd;

      #[inline]
      fn proc_spawn(
        &self,
        program: ::hio_trait::PathView<'_>,
        opt: &::hio_trait::SpawnOpt<'_>,
        inherit_li: &[Self::RawHandle],
      ) -> ::hio_trait::IoResult<::hio_trait::SpawnedProc<Self::RawHandle>> {
        $crate::proc::proc_spawn(program, opt, inherit_li)
      }

      #[inline]
      fn proc_kill(&self, pid: u32, sig: ::hio_trait::ProcSignal) -> ::hio_trait::IoResult<()> {
        ::hio_posix::proc::proc_kill(pid, sig)
      }
    }
  };
}

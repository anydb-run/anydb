#![cfg(all(target_os = "macos", feature = "proc"))]

//! macOS child process spawning and signal delivery via `posix_spawnp`.
//!
//! Enables `POSIX_SPAWN_CLOEXEC_DEFAULT` on every child so only standard streams
//! requested by `SpawnOpt` and handles listed in `inherit_li` survive into the
//! new process image.

use std::{
  ffi::{CString, OsStr},
  io,
  mem::MaybeUninit,
  os::{
    fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd},
    unix::ffi::OsStrExt,
  },
  ptr,
};

use hio_posix::{
  err::last_os_err,
  guard::set_cloexec,
  proc::{build_envp, lift_fd, proc_kill},
};
use hio_trait::{
  IoError, IoResult, PathView, ProcSignal, ProcSpawnDriver, SpawnOpt, SpawnedProc, StdioMode,
};
use libc::{
  EBADF, F_GETFD, O_RDONLY, O_WRONLY, POSIX_SPAWN_CLOEXEC_DEFAULT, c_char, c_int, c_short, fcntl,
  pid_t, pipe, posix_spawn_file_actions_addchdir_np, posix_spawn_file_actions_adddup2,
  posix_spawn_file_actions_addopen, posix_spawn_file_actions_destroy,
  posix_spawn_file_actions_init, posix_spawn_file_actions_t, posix_spawnattr_destroy,
  posix_spawnattr_init, posix_spawnattr_setflags, posix_spawnattr_t, posix_spawnp,
};

use crate::kqueue::MacDriver;

unsafe extern "C" {
  fn posix_spawn_file_actions_addinherit_np(
    file_actions: *mut posix_spawn_file_actions_t,
    filedes: c_int,
  ) -> c_int;
}

struct FileActionGuard {
  inner: MaybeUninit<posix_spawn_file_actions_t>,
}

impl FileActionGuard {
  fn new() -> IoResult<Self> {
    let mut inner = MaybeUninit::<posix_spawn_file_actions_t>::uninit();
    // SAFETY: `inner` is valid uninitialized storage passed to `posix_spawn_file_actions_init`.
    let rc = unsafe { posix_spawn_file_actions_init(inner.as_mut_ptr()) };
    if rc != 0 {
      return Err(IoError::from(io::Error::from_raw_os_error(rc)));
    }
    Ok(Self { inner })
  }

  fn as_mut_ptr(&mut self) -> *mut posix_spawn_file_actions_t {
    self.inner.as_mut_ptr()
  }

  fn as_ptr(&self) -> *const posix_spawn_file_actions_t {
    self.inner.as_ptr()
  }
}

impl Drop for FileActionGuard {
  fn drop(&mut self) {
    // SAFETY: the only constructor runs only after the matching init call
    // succeeded, so `self.inner` is initialized.
    unsafe {
      let _ = posix_spawn_file_actions_destroy(self.inner.as_mut_ptr());
    }
  }
}

struct SpawnAttrGuard {
  inner: MaybeUninit<posix_spawnattr_t>,
}

impl SpawnAttrGuard {
  fn new() -> IoResult<Self> {
    let mut inner = MaybeUninit::<posix_spawnattr_t>::uninit();
    // SAFETY: `inner` is valid uninitialized storage passed to `posix_spawnattr_init`.
    let rc = unsafe { posix_spawnattr_init(inner.as_mut_ptr()) };
    if rc != 0 {
      return Err(IoError::from(io::Error::from_raw_os_error(rc)));
    }
    Ok(Self { inner })
  }

  fn as_mut_ptr(&mut self) -> *mut posix_spawnattr_t {
    self.inner.as_mut_ptr()
  }

  fn as_ptr(&self) -> *const posix_spawnattr_t {
    self.inner.as_ptr()
  }
}

impl Drop for SpawnAttrGuard {
  fn drop(&mut self) {
    // SAFETY: the only constructor runs only after the matching init call
    // succeeded, so `self.inner` is initialized.
    unsafe {
      let _ = posix_spawnattr_destroy(self.inner.as_mut_ptr());
    }
  }
}

fn check_spawn_rc(rc: c_int) -> IoResult<()> {
  if rc == 0 {
    Ok(())
  } else {
    Err(IoError::from(io::Error::from_raw_os_error(rc)))
  }
}

fn make_cloexec_pipe() -> IoResult<(OwnedFd, OwnedFd)> {
  let mut pipe_fd = [0 as c_int; 2];
  // SAFETY: `pipe_fd` points to 2 writable `c_int` slots.
  if unsafe { pipe(pipe_fd.as_mut_ptr()) } < 0 {
    return Err(last_os_err());
  }
  // SAFETY: both descriptors returned by `pipe` are freshly opened and exclusively owned.
  let rd = unsafe { OwnedFd::from_raw_fd(pipe_fd[0]) };
  // SAFETY: see above.
  let wr = unsafe { OwnedFd::from_raw_fd(pipe_fd[1]) };
  set_cloexec(rd.as_raw_fd())?;
  set_cloexec(wr.as_raw_fd())?;
  Ok((rd, wr))
}

fn os_to_cstring(s: &OsStr) -> IoResult<CString> {
  CString::new(s.as_bytes())
    .map_err(|_| IoError::invalid_input("spawn argument or path contains NUL byte"))
}

fn wire_stdio(
  file_action: &mut FileActionGuard,
  target_fd: c_int,
  mode: StdioMode,
  is_input: bool,
  min_fd: RawFd,
  child_keep_li: &mut Vec<OwnedFd>,
) -> IoResult<Option<OwnedFd>> {
  match mode {
    StdioMode::Inherit => {
      // SAFETY: probe if `target_fd` is currently open before requesting inheritance.
      if unsafe { fcntl(target_fd, F_GETFD) } >= 0 {
        // SAFETY: `file_action` is initialized and `target_fd` is open.
        let rc =
          unsafe { posix_spawn_file_actions_addinherit_np(file_action.as_mut_ptr(), target_fd) };
        check_spawn_rc(rc)?;
      }
      Ok(None)
    }
    StdioMode::Null => {
      let flag = if is_input { O_RDONLY } else { O_WRONLY };
      let cnull = c"/dev/null";
      // SAFETY: `file_action` is initialized and `cnull` outlives the call (copied by libc).
      let rc = unsafe {
        posix_spawn_file_actions_addopen(
          file_action.as_mut_ptr(),
          target_fd,
          cnull.as_ptr(),
          flag,
          0,
        )
      };
      check_spawn_rc(rc)?;
      Ok(None)
    }
    StdioMode::Pipe => {
      let (rd, wr) = make_cloexec_pipe()?;
      let (parent_end, child_end) = if is_input { (wr, rd) } else { (rd, wr) };
      let parent_end = lift_fd(parent_end, min_fd)?;
      let child_end = lift_fd(child_end, min_fd)?;
      let child_raw = child_end.as_raw_fd();
      // SAFETY: `file_action` is initialized and `child_raw` (>= `min_fd` > 2) remains
      // open through `posix_spawnp` without colliding with stdio or inherited descriptors.
      let rc =
        unsafe { posix_spawn_file_actions_adddup2(file_action.as_mut_ptr(), child_raw, target_fd) };
      check_spawn_rc(rc)?;
      child_keep_li.push(child_end);
      Ok(Some(parent_end))
    }
  }
}

impl ProcSpawnDriver for MacDriver {
  type RawHandle = RawFd;

  fn proc_spawn(
    &self,
    program: PathView<'_>,
    opt: &SpawnOpt<'_>,
    inherit_li: &[Self::RawHandle],
  ) -> IoResult<SpawnedProc<Self::RawHandle>> {
    let cprog = os_to_cstring(program.as_path().as_os_str())?;
    let mut arg_cstr_li = Vec::with_capacity(opt.arg_li.len());
    for arg in opt.arg_li {
      arg_cstr_li.push(os_to_cstring(arg.as_path().as_os_str())?);
    }
    let env_cstr_li = build_envp(opt.env_li)?;

    let mut file_action = FileActionGuard::new()?;
    let mut attr = SpawnAttrGuard::new()?;
    // SAFETY: `attr` is initialized and `POSIX_SPAWN_CLOEXEC_DEFAULT` fits `c_short`.
    let flag_rc = unsafe {
      posix_spawnattr_setflags(attr.as_mut_ptr(), POSIX_SPAWN_CLOEXEC_DEFAULT as c_short)
    };
    check_spawn_rc(flag_rc)?;

    let min_fd = inherit_li
      .iter()
      .copied()
      .fold(2, RawFd::max)
      .saturating_add(1);
    let mut child_keep_li = Vec::new();
    let stdin_pipe = wire_stdio(
      &mut file_action,
      0,
      opt.stdin,
      true,
      min_fd,
      &mut child_keep_li,
    )?;
    let stdout_pipe = wire_stdio(
      &mut file_action,
      1,
      opt.stdout,
      false,
      min_fd,
      &mut child_keep_li,
    )?;
    let stderr_pipe = wire_stdio(
      &mut file_action,
      2,
      opt.stderr,
      false,
      min_fd,
      &mut child_keep_li,
    )?;

    for &fd in inherit_li {
      if fd < 0 {
        return Err(IoError::from(io::Error::from_raw_os_error(EBADF)));
      }
      // SAFETY: probe that `fd` is a valid open descriptor in this process.
      if unsafe { fcntl(fd, F_GETFD) } < 0 {
        return Err(last_os_err());
      }
      // SAFETY: `file_action` is initialized and `fd` is valid and open.
      let rc = unsafe { posix_spawn_file_actions_addinherit_np(file_action.as_mut_ptr(), fd) };
      check_spawn_rc(rc)?;
    }

    if let Some(cwd) = opt.cwd {
      let ccwd = os_to_cstring(cwd.as_path().as_os_str())?;
      // SAFETY: `file_action` is initialized and `ccwd` is NUL-terminated for the copy.
      let rc =
        unsafe { posix_spawn_file_actions_addchdir_np(file_action.as_mut_ptr(), ccwd.as_ptr()) };
      check_spawn_rc(rc)?;
    }

    let mut argv_ptr_li = Vec::with_capacity(2 + arg_cstr_li.len());
    argv_ptr_li.push(cprog.as_ptr().cast_mut());
    argv_ptr_li.extend(arg_cstr_li.iter().map(|s| s.as_ptr().cast_mut()));
    argv_ptr_li.push(ptr::null_mut());

    let mut envp_ptr_li: Vec<*mut c_char> =
      env_cstr_li.iter().map(|s| s.as_ptr().cast_mut()).collect();
    envp_ptr_li.push(ptr::null_mut());

    let mut child_pid: pid_t = 0;
    // SAFETY: `cprog`, `file_action`, `attr`, `argv_ptr_li`, and `envp_ptr_li` are all valid
    // NUL-terminated arrays and initialized spawn structs alive across the call.
    let spawn_rc = unsafe {
      posix_spawnp(
        &raw mut child_pid,
        cprog.as_ptr(),
        file_action.as_ptr(),
        attr.as_ptr(),
        argv_ptr_li.as_ptr(),
        envp_ptr_li.as_ptr(),
      )
    };
    check_spawn_rc(spawn_rc)?;
    drop(child_keep_li);

    // `check_spawn_rc` accepted the call, so the kernel reported a live child
    // and the pid is positive; the reinterpretation is exact for `pid_t`.
    Ok(SpawnedProc {
      pid: child_pid as u32,
      stdin: stdin_pipe.map(IntoRawFd::into_raw_fd),
      stdout: stdout_pipe.map(IntoRawFd::into_raw_fd),
      stderr: stderr_pipe.map(IntoRawFd::into_raw_fd),
    })
  }

  fn proc_kill(&self, pid: u32, sig: ProcSignal) -> IoResult<()> {
    proc_kill(pid, sig)
  }
}

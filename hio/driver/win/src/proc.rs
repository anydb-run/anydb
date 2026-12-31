#![cfg(all(target_os = "windows", feature = "proc"))]

//! Windows child process spawning and signal delivery implementing
//! [`ProcSpawnDriver`].
//!
//! `CreateProcessW` inherits every handle of the parent by default, which would
//! leak unrelated sockets, mappings and files into the child. Every spawn here
//! therefore installs a `PROC_THREAD_ATTRIBUTE_HANDLE_LIST` allow-list holding
//! exactly the three standard handles and the caller's `inherit_li`, so the new
//! process image sees nothing else. Caller handles are made inheritable only for
//! the duration of the call and restored afterwards.
//!
//! Every child starts in its own console process group, so a control event can
//! be addressed to that group alone. Signals map onto the closest Win32 call:
//! `CTRL_BREAK_EVENT` for an interrupt, `TerminateProcess` for terminate/kill,
//! and the `ntdll` suspend/resume pair for stop/continue because Win32 exposes
//! no equivalent.

use core::{cmp::Ordering, ptr};
use std::{
  env, io,
  mem::{size_of, size_of_val},
  os::windows::{
    ffi::OsStrExt,
    io::{AsRawHandle, FromRawHandle, IntoRawHandle, OwnedHandle, RawHandle},
  },
  sync::OnceLock,
};

use hio_trait::{
  IoError, IoResult, PathView, ProcSignal, ProcSpawnDriver, SpawnOpt, SpawnedProc, StdioMode,
  TXT_ENV_KEY,
};
use windows_sys::{
  Win32::{
    Foundation::{
      GENERIC_READ, GENERIC_WRITE, GetHandleInformation, HANDLE, HANDLE_FLAG_INHERIT,
      INVALID_HANDLE_VALUE, NTSTATUS, SetHandleInformation,
    },
    Security::SECURITY_ATTRIBUTES,
    Storage::FileSystem::{
      CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
    },
    System::{
      Console::{
        CTRL_BREAK_EVENT, GenerateConsoleCtrlEvent, GetStdHandle, STD_ERROR_HANDLE, STD_HANDLE,
        STD_INPUT_HANDLE, STD_OUTPUT_HANDLE,
      },
      LibraryLoader::GetModuleHandleW,
      Pipes::CreatePipe,
      Threading::{
        CREATE_NEW_PROCESS_GROUP, CREATE_UNICODE_ENVIRONMENT, CreateProcessW,
        DeleteProcThreadAttributeList, EXTENDED_STARTUPINFO_PRESENT,
        InitializeProcThreadAttributeList, LPPROC_THREAD_ATTRIBUTE_LIST, OpenProcess,
        PROC_THREAD_ATTRIBUTE_HANDLE_LIST, PROCESS_ACCESS_RIGHTS, PROCESS_INFORMATION,
        PROCESS_SUSPEND_RESUME, PROCESS_TERMINATE, STARTF_USESTDHANDLES, STARTUPINFOEXW,
        TerminateProcess, UpdateProcThreadAttribute,
      },
    },
  },
  s, w,
};

use crate::{
  error::{input_error, ntstatus_error, sym},
  iocp::WinDriver,
  path::path_view_to_wide,
};

/// Message returned when a handle cannot be inherited.
const TXT_INVALID_HANDLE: &str = "invalid Windows handle";
/// Message returned for a zero process id.
const TXT_INVALID_PID: &str = "process id must be nonzero";
/// Message returned when the empty program path is passed.
const TXT_EMPTY_PROGRAM: &str = "program path is empty";
/// Message returned when `ntdll.dll` lacks the suspend/resume entry points.
const TXT_NO_NT_PROCESS: &str = "ntdll.dll exposes no process suspend/resume call";

/// Wide UTF-16 space.
const WIDE_SPACE: u16 = b' ' as u16;
/// Wide UTF-16 tab.
const WIDE_TAB: u16 = b'\t' as u16;
/// Wide UTF-16 double quote.
const WIDE_QUOTE: u16 = b'"' as u16;
/// Wide UTF-16 backslash.
const WIDE_BACKSLASH: u16 = b'\\' as u16;
/// Wide UTF-16 `=`, separating an environment key from its value.
const WIDE_EQUAL: u16 = b'=' as u16;
/// Wide UTF-16 forward slash.
const WIDE_SLASH: u16 = b'/' as u16;
/// First uppercase ASCII unit.
const WIDE_UPPER_A: u16 = b'A' as u16;
/// Last uppercase ASCII unit.
const WIDE_UPPER_Z: u16 = b'Z' as u16;
/// Bit that turns an uppercase ASCII letter into its lowercase form.
const WIDE_CASE_BIT: u16 = 0x20;

/// Whether `wide` names a program through a path separator.
fn has_separator(wide: &[u16]) -> bool {
  wide
    .iter()
    .any(|&unit| unit == WIDE_SLASH || unit == WIDE_BACKSLASH)
}

/// Appends `cnt` copies of `unit` to `out`.
fn push_repeat(out: &mut Vec<u16>, unit: u16, cnt: usize) {
  out.resize(out.len() + cnt, unit);
}

/// Appends one argument quoted with the MSVC `CommandLineToArgvW` rules.
///
/// Only arguments with a space, tab, quote or no content are quoted. Backslashes
/// are doubled before a quote, and a trailing backslash run is doubled before the
/// closing quote, so the original bytes round-trip through the child's parser.
fn push_quoted_arg(out: &mut Vec<u16>, arg: &[u16]) {
  let needs_quote = arg.is_empty()
    || arg
      .iter()
      .any(|&unit| unit == WIDE_SPACE || unit == WIDE_TAB || unit == WIDE_QUOTE);
  if !needs_quote {
    out.extend_from_slice(arg);
    return;
  }
  out.push(WIDE_QUOTE);
  let mut backslash_cnt = 0usize;
  for &unit in arg {
    if unit == WIDE_BACKSLASH {
      backslash_cnt += 1;
      continue;
    }
    if unit == WIDE_QUOTE {
      push_repeat(out, WIDE_BACKSLASH, backslash_cnt * 2 + 1);
    } else {
      push_repeat(out, WIDE_BACKSLASH, backslash_cnt);
    }
    out.push(unit);
    backslash_cnt = 0;
  }
  push_repeat(out, WIDE_BACKSLASH, backslash_cnt * 2);
  out.push(WIDE_QUOTE);
}

/// Case-folds one ASCII unit for environment name comparison.
#[inline]
fn fold_ascii(unit: u16) -> u16 {
  if (WIDE_UPPER_A..=WIDE_UPPER_Z).contains(&unit) {
    unit | WIDE_CASE_BIT
  } else {
    unit
  }
}

/// Compares two environment keys case-insensitively.
#[inline]
fn key_eq(left: &[u16], right: &[u16]) -> bool {
  left.len() == right.len()
    && left
      .iter()
      .zip(right)
      .all(|(&a, &b)| fold_ascii(a) == fold_ascii(b))
}

/// Orders two environment keys case-insensitively.
#[inline]
fn key_cmp(left: &[u16], right: &[u16]) -> Ordering {
  left
    .iter()
    .map(|&unit| fold_ascii(unit))
    .cmp(right.iter().map(|&unit| fold_ascii(unit)))
}

/// A resolved environment entry.
type EnvEntry = (Vec<u16>, Vec<u16>);

/// Inserts or replaces one environment entry by case-insensitive key.
fn set_env_entry(entry_li: &mut Vec<EnvEntry>, key: &[u16], val: &[u16]) {
  if let Some((_, existing)) = entry_li.iter_mut().find(|(name, _)| key_eq(name, key)) {
    *existing = val.to_vec();
  } else {
    entry_li.push((key.to_vec(), val.to_vec()));
  }
}

/// Builds a NUL-separated UTF-16 environment block from the host plus overrides.
///
/// Entries are sorted case-insensitively by key as `CreateProcessW` expects, and
/// the block ends with the extra NUL that terminates the final entry's value.
fn build_env_block(override_li: &[(PathView<'_>, PathView<'_>)]) -> IoResult<Vec<u16>> {
  let mut entry_li: Vec<EnvEntry> = env::vars_os()
    .map(|(key, val)| {
      (
        key.as_os_str().encode_wide().collect(),
        val.as_os_str().encode_wide().collect(),
      )
    })
    .collect();
  for &(key_view, val_view) in override_li {
    let key = path_view_to_wide(key_view)?;
    let val = path_view_to_wide(val_view)?;
    // A host entry may start with `=`, but an override must name a real key.
    if key.body().is_empty() || key.body().contains(&WIDE_EQUAL) {
      return Err(input_error(TXT_ENV_KEY));
    }
    set_env_entry(&mut entry_li, key.body(), val.body());
  }
  entry_li.sort_unstable_by(|left, right| key_cmp(&left.0, &right.0));
  let mut block = Vec::with_capacity(entry_li.iter().map(|(k, v)| k.len() + v.len() + 2).sum());
  for (key, val) in entry_li {
    block.extend_from_slice(&key);
    block.push(WIDE_EQUAL);
    block.extend_from_slice(&val);
    block.push(0);
  }
  block.push(0);
  Ok(block)
}

/// Opens the `NUL` device as an inheritable handle for one standard stream.
fn open_null(is_input: bool) -> IoResult<OwnedHandle> {
  let sa = SECURITY_ATTRIBUTES {
    nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
    lpSecurityDescriptor: ptr::null_mut(),
    bInheritHandle: 1,
  };
  let access = if is_input {
    GENERIC_READ
  } else {
    GENERIC_WRITE
  };
  // SAFETY: `sa` is a fully initialized security descriptor requesting an
  // inheritable handle, the name is a NUL-terminated wide literal, and a fresh
  // handle returns on success or `INVALID_HANDLE_VALUE` on failure.
  let raw = unsafe {
    CreateFileW(
      w!("NUL"),
      access,
      FILE_SHARE_READ | FILE_SHARE_WRITE,
      &raw const sa,
      OPEN_EXISTING,
      FILE_ATTRIBUTE_NORMAL,
      ptr::null_mut(),
    )
  };
  if raw == INVALID_HANDLE_VALUE {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  // SAFETY: the handle is fresh from `CreateFileW` and is adopted exactly once.
  Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

/// Creates an inheritable anonymous pipe and returns its read and write ends.
fn make_pipe() -> IoResult<(OwnedHandle, OwnedHandle)> {
  let sa = SECURITY_ATTRIBUTES {
    nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
    lpSecurityDescriptor: ptr::null_mut(),
    bInheritHandle: 1,
  };
  let mut rd_raw: HANDLE = ptr::null_mut();
  let mut wr_raw: HANDLE = ptr::null_mut();
  // SAFETY: both out-parameters point to writable handle slots and `sa` requests
  // inheritable ends with the system default buffer size.
  if unsafe { CreatePipe(&raw mut rd_raw, &raw mut wr_raw, &raw const sa, 0) } == 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  // SAFETY: both handles are fresh from `CreatePipe` and each is adopted once.
  let rd = unsafe { OwnedHandle::from_raw_handle(rd_raw) };
  // SAFETY: the second fresh `CreatePipe` handle is adopted exactly once.
  let wr = unsafe { OwnedHandle::from_raw_handle(wr_raw) };
  Ok((rd, wr))
}

/// Child side and optional parent side of one standard stream.
struct StdioWiring {
  /// Handle the child receives for this stream.
  child: HANDLE,
  /// Parent end retained for a pipe, absent otherwise.
  parent: Option<OwnedHandle>,
}

/// Wires one standard stream and records every child-side handle to keep open.
fn wire_stdio(
  mode: StdioMode,
  std_handle: STD_HANDLE,
  is_input: bool,
  child_keep_li: &mut Vec<OwnedHandle>,
) -> IoResult<StdioWiring> {
  match mode {
    StdioMode::Inherit => {
      // SAFETY: queries the calling process's standard handle; no ownership is
      // taken and the result is only read.
      let raw = unsafe { GetStdHandle(std_handle) };
      if !raw.is_null() && raw != INVALID_HANDLE_VALUE {
        return Ok(StdioWiring {
          child: raw,
          parent: None,
        });
      }
      // A process without a console has no such standard handle. A `NUL` device
      // keeps all three slots valid so `STARTF_USESTDHANDLES` stays consistent.
      let null = open_null(is_input)?;
      let child = null.as_raw_handle();
      child_keep_li.push(null);
      Ok(StdioWiring {
        child,
        parent: None,
      })
    }
    StdioMode::Null => {
      let null = open_null(is_input)?;
      let child = null.as_raw_handle();
      child_keep_li.push(null);
      Ok(StdioWiring {
        child,
        parent: None,
      })
    }
    StdioMode::Pipe => {
      let (rd, wr) = make_pipe()?;
      let (parent, child) = if is_input { (wr, rd) } else { (rd, wr) };
      // SAFETY: `parent` is a fresh pipe end owned here; clearing the inherit bit
      // keeps only the child end transferable so the parent never leaks the pipe.
      if unsafe { SetHandleInformation(parent.as_raw_handle(), HANDLE_FLAG_INHERIT, 0) } == 0 {
        return Err(IoError::from(io::Error::last_os_error()));
      }
      let child_raw = child.as_raw_handle();
      child_keep_li.push(child);
      Ok(StdioWiring {
        child: child_raw,
        parent: Some(parent),
      })
    }
  }
}

/// Appends `raw` to `handle_li` unless it is already present.
fn push_unique(handle_li: &mut Vec<HANDLE>, raw: HANDLE) {
  if !handle_li.contains(&raw) {
    handle_li.push(raw);
  }
}

/// Temporarily marks inherited handles inheritable and restores them on drop.
struct InheritGuard {
  /// Original flags of every handle this guard modified.
  saved_li: Vec<(HANDLE, u32)>,
}

impl InheritGuard {
  /// Validates every handle and marks the ones that are not inheritable yet.
  ///
  /// The guard exists from the first update on, so every failure path restores
  /// the handles modified before the error.
  fn new(handle_li: &[HANDLE]) -> IoResult<Self> {
    let mut guard = Self {
      saved_li: Vec::with_capacity(handle_li.len()),
    };
    for &raw in handle_li {
      if raw.is_null() || raw == INVALID_HANDLE_VALUE {
        return Err(input_error(TXT_INVALID_HANDLE));
      }
      let mut flag = 0u32;
      // SAFETY: `flag` is writable storage for one flag word and probing a
      // candidate handle never takes ownership or closes it.
      if unsafe { GetHandleInformation(raw, &raw mut flag) } == 0 {
        return Err(IoError::from(io::Error::last_os_error()));
      }
      if flag & HANDLE_FLAG_INHERIT == 0 {
        // SAFETY: the probe above proved `raw` is a live handle of this process
        // that accepts a flag update; only the inherit bit changes.
        if unsafe { SetHandleInformation(raw, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT) } == 0 {
          return Err(IoError::from(io::Error::last_os_error()));
        }
        guard.saved_li.push((raw, flag));
      }
    }
    Ok(guard)
  }
}

impl Drop for InheritGuard {
  fn drop(&mut self) {
    for &(raw, flag) in &self.saved_li {
      // SAFETY: `raw` was live when this guard modified it and restoring the
      // captured inherit bit only writes a flag, never closing the handle.
      unsafe {
        let _ = SetHandleInformation(raw, HANDLE_FLAG_INHERIT, flag & HANDLE_FLAG_INHERIT);
      }
    }
  }
}

/// Owns an initialized `PROC_THREAD_ATTRIBUTE_LIST` and deletes it on drop.
struct AttrListGuard {
  /// Backing storage; `u64` gives the alignment the kernel requires.
  buf: Vec<u64>,
}

impl AttrListGuard {
  /// Allocates an attribute list holding the handle allow-list.
  fn new(handle_li: &[HANDLE]) -> IoResult<Self> {
    let mut size = 0usize;
    // SAFETY: a null list with a writable size word is the documented size
    // query; the call is expected to fail and report the required byte length.
    unsafe {
      InitializeProcThreadAttributeList(ptr::null_mut(), 1, 0, &raw mut size);
    }
    if size == 0 {
      return Err(IoError::from(io::Error::last_os_error()));
    }
    let mut buf = vec![0u64; size.div_ceil(size_of::<u64>())];
    // SAFETY: `buf` covers at least `size` bytes, is naturally 8-byte aligned,
    // and receives the initialized list exactly once.
    if unsafe { InitializeProcThreadAttributeList(buf.as_mut_ptr().cast(), 1, 0, &raw mut size) }
      == 0
    {
      return Err(IoError::from(io::Error::last_os_error()));
    }
    let mut guard = Self { buf };
    // SAFETY: the list is initialized for one attribute, `handle_li` outlives the
    // attribute list, and the value size is the exact byte length of the array.
    let updated = unsafe {
      UpdateProcThreadAttribute(
        guard.buf.as_mut_ptr().cast(),
        0,
        PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
        handle_li.as_ptr().cast(),
        size_of_val(handle_li),
        ptr::null_mut(),
        ptr::null(),
      )
    };
    if updated == 0 {
      // `guard` drops here and deletes the initialized list.
      return Err(IoError::from(io::Error::last_os_error()));
    }
    Ok(guard)
  }

  /// Raw attribute-list pointer for `STARTUPINFOEXW`.
  #[inline]
  fn raw(&mut self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
    self.buf.as_mut_ptr().cast()
  }
}

impl Drop for AttrListGuard {
  fn drop(&mut self) {
    // SAFETY: `buf` holds a list initialized by `InitializeProcThreadAttributeList`
    // on this same allocation and is deleted exactly once here.
    unsafe { DeleteProcThreadAttributeList(self.buf.as_mut_ptr().cast()) };
  }
}

/// Entry point type of the `ntdll` process suspend/resume pair.
type NtProcessFn = unsafe extern "system" fn(HANDLE) -> NTSTATUS;

/// Which process execution call to use.
#[derive(Clone, Copy)]
enum NtProcess {
  /// Stops every thread of the target process.
  Suspend,
  /// Resumes every thread of the target process.
  Resume,
}

/// Process-wide `ntdll.dll` process-control entry points.
struct NtProcApi {
  /// Suspends a process.
  suspend: NtProcessFn,
  /// Resumes a process.
  resume: NtProcessFn,
}

/// Process-wide suspend/resume entry points, resolved once.
static NT_PROC_API: OnceLock<Option<NtProcApi>> = OnceLock::new();

impl NtProcApi {
  /// Resolves the two exports of `ntdll.dll`.
  fn load() -> Option<Self> {
    // SAFETY: `ntdll.dll` is mapped into every Win32 process and the literal is
    // a NUL-terminated wide name.
    let module = unsafe { GetModuleHandleW(w!("ntdll.dll")) };
    if module.is_null() {
      return None;
    }
    // SAFETY: `ntdll.dll` exports both calls with exactly the signature above and
    // stays loaded for the whole process.
    unsafe {
      Some(Self {
        suspend: sym(module, s!("NtSuspendProcess"))?,
        resume: sym(module, s!("NtResumeProcess"))?,
      })
    }
  }

  /// Runs one process-control call against an owned process handle.
  fn call(&self, which: NtProcess, process: HANDLE) -> IoResult<()> {
    let call = match which {
      NtProcess::Suspend => self.suspend,
      NtProcess::Resume => self.resume,
    };
    // SAFETY: `process` is a live handle opened with `PROCESS_SUSPEND_RESUME`.
    let status = unsafe { call(process) };
    if status < 0 {
      Err(ntstatus_error(status))
    } else {
      Ok(())
    }
  }
}

/// Process-wide suspend/resume entry points.
#[inline]
fn nt_process_api() -> Option<&'static NtProcApi> {
  NT_PROC_API.get_or_init(NtProcApi::load).as_ref()
}

/// Opens one process with the requested access.
fn open_process(access: PROCESS_ACCESS_RIGHTS, pid: u32) -> IoResult<OwnedHandle> {
  // SAFETY: opens the target process without handle inheritance; a null return
  // reports failure and leaves nothing to close.
  let raw = unsafe { OpenProcess(access, 0, pid) };
  if raw.is_null() {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  // SAFETY: `raw` is a fresh process handle adopted exactly once.
  Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

/// Suspend or resume `pid` through the lazily loaded `ntdll` entry points.
fn nt_process_call(pid: u32, which: NtProcess) -> IoResult<()> {
  let Some(api) = nt_process_api() else {
    return Err(IoError::from(io::Error::new(
      io::ErrorKind::Unsupported,
      TXT_NO_NT_PROCESS,
    )));
  };
  let process = open_process(PROCESS_SUSPEND_RESUME, pid)?;
  api.call(which, process.as_raw_handle())
}

impl ProcSpawnDriver for WinDriver {
  type RawHandle = RawHandle;

  fn proc_spawn(
    &self,
    program: PathView<'_>,
    opt: &SpawnOpt<'_>,
    inherit_li: &[Self::RawHandle],
  ) -> IoResult<SpawnedProc<Self::RawHandle>> {
    let program_wide = path_view_to_wide(program)?;
    if program_wide.body().is_empty() {
      return Err(input_error(TXT_EMPTY_PROGRAM));
    }

    let mut cmd = Vec::new();
    push_quoted_arg(&mut cmd, program_wide.body());
    for &arg in opt.arg_li {
      cmd.push(WIDE_SPACE);
      let arg_wide = path_view_to_wide(arg)?;
      push_quoted_arg(&mut cmd, arg_wide.body());
    }
    cmd.push(0);

    // Without a separator `CreateProcessW` searches `PATH` for the first token of
    // the command line, so the application name stays null; with one the exact
    // path is passed as the module name.
    let app_name = has_separator(program_wide.body()).then_some(program_wide);

    let cwd_wide = opt.cwd.map(path_view_to_wide).transpose()?;
    let env_block = build_env_block(opt.env_li)?;

    let mut child_keep_li = Vec::new();
    let stdin_wire = wire_stdio(opt.stdin, STD_INPUT_HANDLE, true, &mut child_keep_li)?;
    let stdout_wire = wire_stdio(opt.stdout, STD_OUTPUT_HANDLE, false, &mut child_keep_li)?;
    let stderr_wire = wire_stdio(opt.stderr, STD_ERROR_HANDLE, false, &mut child_keep_li)?;

    let mut handle_li = Vec::with_capacity(3 + inherit_li.len());
    for wire in [&stdin_wire, &stdout_wire, &stderr_wire] {
      push_unique(&mut handle_li, wire.child);
    }
    for &raw in inherit_li {
      push_unique(&mut handle_li, raw);
    }

    // Mark the allow-listed handles inheritable for this call only, then build
    // the attribute list that restricts the child to exactly those handles.
    let _inherit_guard = InheritGuard::new(&handle_li)?;
    let mut attr = if handle_li.is_empty() {
      None
    } else {
      Some(AttrListGuard::new(&handle_li)?)
    };
    let attr_ptr = attr.as_mut().map_or(ptr::null_mut(), AttrListGuard::raw);

    let mut startup = STARTUPINFOEXW::default();
    startup.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
    startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    startup.StartupInfo.hStdInput = stdin_wire.child;
    startup.StartupInfo.hStdOutput = stdout_wire.child;
    startup.StartupInfo.hStdError = stderr_wire.child;
    startup.lpAttributeList = attr_ptr;

    let mut pi = PROCESS_INFORMATION::default();
    // SAFETY: every pointer names a live, NUL-terminated buffer or an initialized
    // structure that outlives the call, the command line is uniquely mutable, and
    // the attribute list was built from the same handle array.
    let created = unsafe {
      CreateProcessW(
        app_name.as_ref().map_or(ptr::null(), |name| name.as_ptr()),
        cmd.as_mut_ptr(),
        ptr::null(),
        ptr::null(),
        i32::from(!handle_li.is_empty()),
        EXTENDED_STARTUPINFO_PRESENT | CREATE_UNICODE_ENVIRONMENT | CREATE_NEW_PROCESS_GROUP,
        env_block.as_ptr().cast(),
        cwd_wide.as_ref().map_or(ptr::null(), |dir| dir.as_ptr()),
        &raw const startup.StartupInfo,
        &raw mut pi,
      )
    };
    if created == 0 {
      return Err(IoError::from(io::Error::last_os_error()));
    }

    // SAFETY: a successful `CreateProcessW` returns two fresh owned handles; only
    // the process id is exposed, so both close immediately after the child exists.
    let process = unsafe { OwnedHandle::from_raw_handle(pi.hProcess) };
    // SAFETY: see above.
    let thread = unsafe { OwnedHandle::from_raw_handle(pi.hThread) };
    drop(process);
    drop(thread);
    // The child holds its own copies; closing ours lets the parent ends reach EOF.
    drop(child_keep_li);

    Ok(SpawnedProc {
      pid: pi.dwProcessId,
      stdin: stdin_wire.parent.map(IntoRawHandle::into_raw_handle),
      stdout: stdout_wire.parent.map(IntoRawHandle::into_raw_handle),
      stderr: stderr_wire.parent.map(IntoRawHandle::into_raw_handle),
    })
  }

  fn proc_kill(&self, pid: u32, sig: ProcSignal) -> IoResult<()> {
    if pid == 0 {
      return Err(input_error(TXT_INVALID_PID));
    }
    match sig {
      ProcSignal::Interrupt => {
        // `pid` is the group leader because every spawn creates a new process
        // group, and `CTRL_BREAK_EVENT` is the one control event Windows can
        // address to a single group.
        // SAFETY: `pid` is nonzero and names that group; the call posts a
        // signal and takes no ownership.
        if unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid) } == 0 {
          Err(IoError::from(io::Error::last_os_error()))
        } else {
          Ok(())
        }
      }
      ProcSignal::Terminate | ProcSignal::Kill => {
        let process = open_process(PROCESS_TERMINATE, pid)?;
        // SAFETY: `process` carries `PROCESS_TERMINATE` and is owned here.
        if unsafe { TerminateProcess(process.as_raw_handle(), 1) } == 0 {
          Err(IoError::from(io::Error::last_os_error()))
        } else {
          Ok(())
        }
      }
      ProcSignal::Suspend => nt_process_call(pid, NtProcess::Suspend),
      ProcSignal::Resume => nt_process_call(pid, NtProcess::Resume),
    }
  }
}

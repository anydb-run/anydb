#![cfg(all(target_os = "windows", any(feature = "fs", feature = "watch")))]

//! Shared `ntdll` wait-completion-packet entry points.
//!
//! The `IoRing` bridge and the directory, child-process and raw-descriptor
//! watchers all turn one kernel-object signal into a single completion-port
//! record. They share the same three undocumented `ntdll` calls, so the lazy
//! loader, the module lookup and the symbol resolver live here instead of being
//! duplicated per module. Every pointer stays in a process-wide static, so the
//! resolved module is never unloaded.

use core::ffi::c_void;
use std::sync::OnceLock;

use windows_sys::{
  Win32::{
    Foundation::{HANDLE, HMODULE, NTSTATUS},
    System::LibraryLoader::GetModuleHandleW,
  },
  s, w,
};

use crate::error::sym;

/// Creates a wait completion packet.
pub(crate) type NtCreateWaitCompletionPacketFn =
  unsafe extern "system" fn(*mut HANDLE, u32, *mut c_void) -> NTSTATUS;

/// Associates a wait completion packet with a waitable object and a port.
pub(crate) type NtAssociateWaitCompletionPacketFn = unsafe extern "system" fn(
  HANDLE,
  HANDLE,
  HANDLE,
  *mut c_void,
  *mut c_void,
  NTSTATUS,
  usize,
  *mut u8,
) -> NTSTATUS;

/// Removes the association of a wait completion packet.
pub(crate) type NtCancelWaitCompletionPacketFn = unsafe extern "system" fn(HANDLE, u8) -> NTSTATUS;

/// Entry points of `ntdll.dll` that bridge one signal into a completion port.
pub(crate) struct NtWaitApi {
  /// Creates a wait completion packet.
  pub(crate) create: NtCreateWaitCompletionPacketFn,
  /// Associates the packet with a waitable object and a port.
  pub(crate) associate: NtAssociateWaitCompletionPacketFn,
  /// Cancels an association.
  pub(crate) cancel: NtCancelWaitCompletionPacketFn,
}

/// Process-wide wait completion packet entry points.
static NT_WAIT_API: OnceLock<Option<NtWaitApi>> = OnceLock::new();

impl NtWaitApi {
  /// Resolves the three wait completion packet calls once per process.
  fn load() -> Option<Self> {
    let module = ntdll()?;
    // SAFETY: `ntdll.dll` always exports these calls with the signatures above,
    // and the module stays loaded for the whole process.
    unsafe {
      Some(Self {
        create: sym(module, s!("NtCreateWaitCompletionPacket"))?,
        associate: sym(module, s!("NtAssociateWaitCompletionPacket"))?,
        cancel: sym(module, s!("NtCancelWaitCompletionPacket"))?,
      })
    }
  }
}

/// Process-wide wait completion packet entry points.
#[inline]
pub(crate) fn nt_wait_api() -> Option<&'static NtWaitApi> {
  NT_WAIT_API.get_or_init(NtWaitApi::load).as_ref()
}

/// Loaded `ntdll.dll`, which always exists.
pub(crate) fn ntdll() -> Option<HMODULE> {
  let name = w!("ntdll.dll");
  // SAFETY: `name` is a NUL-terminated wide literal that names a loaded module.
  let module = unsafe { GetModuleHandleW(name) };
  if module.is_null() { None } else { Some(module) }
}

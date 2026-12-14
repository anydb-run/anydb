//! Process-wide ABI serialization and per-call memory context guards.

use core::ffi::c_void;

use super::{
  MEM_RUNTIME, MemErr, current_memory_context, memory_context_delete, memory_context_switch_to,
};

unsafe extern "C" {
  fn anydb_abi_exclusive_enter();
  fn anydb_abi_exclusive_leave();
}

/// Serializes access to process-global C ABI state across worker cores.
///
/// PostgreSQL extensions link to plain process globals such as
/// `CurrentMemoryContext` and `PG_exception_stack`. Holding this guard around
/// a whole invocation keeps context creation, datum conversion and the C call
/// in one critical section; the C side nests the lock per thread so recursive
/// host callbacks never deadlock.
pub(crate) struct AbiExclusiveGuard;

impl AbiExclusiveGuard {
  pub(crate) fn enter() -> Self {
    // SAFETY: The C entry point only touches a process mutex and a TLS depth counter.
    unsafe { anydb_abi_exclusive_enter() };
    Self
  }
}

impl Drop for AbiExclusiveGuard {
  fn drop(&mut self) {
    // SAFETY: Balances `anydb_abi_exclusive_enter` on the same thread.
    unsafe { anydb_abi_exclusive_leave() };
  }
}

/// RAII temporary call memory context protecting per-function C allocations (freed even after `siglongjmp`).
pub struct CallArenaGuard {
  call_ctx: *mut c_void,
  prev_ctx: *mut c_void,
}

impl CallArenaGuard {
  /// Pushes a temporary child memory context for one C function invocation.
  pub fn try_push() -> Result<Self, MemErr> {
    let prev_ctx = current_memory_context();
    let created = MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      let cur_id = rt.current_or_top_id();
      rt.current_id = cur_id;
      let ctx = rt.create_context(cur_id)?;
      rt.current_id = rt.ctx_id_of_handle(ctx).unwrap_or(cur_id);
      rt.sync_c_globals();
      Ok::<*mut c_void, MemErr>(ctx)
    });
    created.map(|call_ctx| Self { call_ctx, prev_ctx })
  }
}

impl Drop for CallArenaGuard {
  fn drop(&mut self) {
    // SAFETY: Restores previous MemoryContext and deletes temporary call context.
    unsafe {
      memory_context_switch_to(self.prev_ctx);
      memory_context_delete(self.call_ctx);
    }
  }
}

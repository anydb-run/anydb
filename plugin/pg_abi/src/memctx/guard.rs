//! Process-wide ABI serialization and per-call memory context guards.

use core::{ffi::c_void, marker::PhantomData, ptr::null_mut};

use super::{MEM_RUNTIME, MemErr, active_scope};
use crate::error_shim::reset_pending_error;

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
/// The lock depth belongs to this thread, so the guard cannot move between threads.
pub(crate) struct AbiExclusiveGuard(PhantomData<*mut ()>);

impl AbiExclusiveGuard {
  pub(crate) fn enter() -> Self {
    // SAFETY: The C entry point only touches a process mutex and a TLS depth counter.
    unsafe { anydb_abi_exclusive_enter() };
    Self(PhantomData)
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
  call_ctx_id: u64,
  prev_ctx: *mut c_void,
  call_seq: u64,
  prev_call_seq: Option<u64>,
  committed: bool,
}

impl CallArenaGuard {
  /// Pushes a temporary child memory context for one C function invocation.
  pub fn try_push() -> Result<Self, MemErr> {
    MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      let cur_id = rt.current_or_top_id();
      let prev_ctx = rt.ctx_map.get(&cur_id).map_or(null_mut(), |arena| {
        (&raw const *arena.handle).cast_mut().cast::<c_void>()
      });
      rt.current_id = cur_id;
      rt.call_seq_tick = rt.call_seq_tick.saturating_add(1).max(1);
      let call_seq = rt.call_seq_tick;
      let prev_call_seq = rt.active_call_seq.replace(call_seq);
      let ctx = match rt.create_context(cur_id) {
        Ok(ctx) => ctx,
        Err(err) => {
          rt.active_call_seq = prev_call_seq;
          return Err(err);
        }
      };
      let call_ctx_id = rt
        .handle_map
        .get(&(ctx as usize))
        .copied()
        .unwrap_or(cur_id);
      rt.current_id = call_ctx_id;
      rt.sync_c_globals();
      Ok(Self {
        call_ctx_id,
        prev_ctx,
        call_seq,
        prev_call_seq,
        committed: false,
      })
    })
  }

  /// Marks this invocation as completed normally so post-call cleanup only drops `call_ctx`.
  #[inline]
  pub(crate) fn commit(&mut self) {
    self.committed = true;
  }
}

impl Drop for CallArenaGuard {
  fn drop(&mut self) {
    MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      rt.active_call_seq = self.prev_call_seq;
      let active = active_scope();
      let restore_id = rt.ctx_id_of_handle(self.prev_ctx).unwrap_or(rt.top_id);
      rt.current_id = if rt.ctx_accessible(restore_id, active) {
        restore_id
      } else {
        rt.top_id
      };
      rt.delete_context_unchecked(self.call_ctx_id);
      if !self.committed {
        rt.reclaim_call_seq(self.call_seq);
      }
      rt.sync_c_globals();
    });
    reset_pending_error();
  }
}

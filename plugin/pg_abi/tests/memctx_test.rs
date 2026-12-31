//! Memory-context arena ownership, tracked sizes and foreign-pointer safety.
//!
//! The suite calls the exported PostgreSQL ABI entry points directly, exactly
//! like a native `contrib` module does.

use core::{
  ffi::{c_char, c_void},
  ptr::null_mut,
};

use anydb_pg_abi::ensure_abi_symbol_link;

/// Anchors the host crate in the test binary and initializes the thread arena.
fn init_abi() {
  ensure_abi_symbol_link();
}

unsafe extern "C" {
  fn palloc(size: usize) -> *mut c_void;
  fn pfree(pointer: *mut c_void);
  fn GetMemoryChunkSpace(pointer: *mut c_void) -> usize;
  fn AllocSetContextCreateInternal(
    parent: *mut c_void,
    name: *const c_char,
    min_context_size: usize,
    init_block_size: usize,
    max_block_size: usize,
  ) -> *mut c_void;
  fn MemoryContextSwitchTo(context: *mut c_void) -> *mut c_void;
  fn MemoryContextReset(context: *mut c_void);
  fn MemoryContextDelete(context: *mut c_void);
  fn anydb_abi_get_current_mcxt() -> *mut c_void;
}

#[test]
fn foreign_pointer_is_never_dereferenced() {
  init_abi();
  let mut local = 0_u8;
  let foreign = (&raw mut local).cast::<c_void>();
  // SAFETY: The registry must reject the unregistered pointer before dereferencing it.
  assert_eq!(unsafe { GetMemoryChunkSpace(foreign) }, 0);
  // SAFETY: Freeing an unregistered pointer is a no-op, not a header read.
  unsafe { pfree(foreign) };
  assert_eq!(local, 0);
}

#[test]
fn allocated_pointer_reports_its_tracked_size() {
  init_abi();
  // SAFETY: The call runs on the test thread with an initialized arena.
  let ptr = unsafe { palloc(64) };
  assert!(!ptr.is_null());
  // SAFETY: `ptr` came from `palloc` and is still live.
  assert!(unsafe { GetMemoryChunkSpace(ptr) } >= 64);
  // SAFETY: Returns the same live allocation exactly once.
  unsafe { pfree(ptr) };
}

#[test]
fn double_delete_and_foreign_reset_keep_active_context() {
  init_abi();
  // SAFETY: Every call runs on the test thread with an initialized arena.
  unsafe {
    let first = AllocSetContextCreateInternal(null_mut(), c"first".as_ptr(), 0, 0, 0);
    let second = AllocSetContextCreateInternal(null_mut(), c"second".as_ptr(), 0, 0, 0);
    assert!(!first.is_null() && !second.is_null());

    let prev = MemoryContextSwitchTo(first);
    // Deleting the active context twice must not fall back to resetting another arena.
    MemoryContextDelete(first);
    MemoryContextDelete(first);
    assert!(!anydb_abi_get_current_mcxt().is_null());

    // Allocate in the arena that became active after the delete, then prove a foreign
    // reset leaves it untouched.
    let sentinel = palloc(32);
    assert!(!sentinel.is_null());
    assert!(GetMemoryChunkSpace(sentinel) >= 32);
    let mut local = 0_u8;
    MemoryContextReset((&raw mut local).cast::<c_void>());
    assert!(
      GetMemoryChunkSpace(sentinel) >= 32,
      "foreign reset freed the active context allocations"
    );
    pfree(sentinel);

    // Allocations keep working after the delete/reset sequence.
    let after = palloc(16);
    assert!(!after.is_null());
    pfree(after);

    MemoryContextSwitchTo(prev);
    MemoryContextDelete(second);
  }
}

//! Memory-context arena ownership, tracked sizes and foreign-pointer safety.

use core::{ffi::c_void, ptr::null_mut};

use anydb_pg_abi::test_support as ts;

#[test]
fn foreign_pointer_is_never_dereferenced() {
  let mut local = 0_u8;
  let foreign = (&raw mut local).cast::<c_void>();
  // SAFETY: The registry must reject the unregistered pointer before dereferencing it.
  assert_eq!(unsafe { ts::get_memory_chunk_space(foreign) }, 0);
  // SAFETY: Freeing an unregistered pointer is a no-op, not a header read.
  unsafe { ts::pfree(foreign) };
  assert_eq!(local, 0);
}

#[test]
fn allocated_pointer_reports_its_tracked_size() {
  // SAFETY: The call runs on the test thread with an initialized arena.
  let ptr = unsafe { ts::palloc(64) };
  assert!(!ptr.is_null());
  // SAFETY: `ptr` came from `palloc` and is still live.
  assert!(unsafe { ts::get_memory_chunk_space(ptr) } >= 64);
  // SAFETY: Returns the same live allocation exactly once.
  unsafe { ts::pfree(ptr) };
}

#[test]
fn double_delete_and_foreign_reset_keep_active_context() {
  // SAFETY: Every call runs on the test thread with an initialized arena.
  unsafe {
    let first = ts::alloc_set_context_create_internal(null_mut(), c"first".as_ptr(), 0, 0, 0);
    let second = ts::alloc_set_context_create_internal(null_mut(), c"second".as_ptr(), 0, 0, 0);
    assert!(!first.is_null() && !second.is_null());

    let prev = ts::memory_context_switch_to(first);
    // Deleting the active context twice must not fall back to resetting another arena.
    ts::memory_context_delete(first);
    ts::memory_context_delete(first);
    assert!(!ts::current_memory_context().is_null());

    // Allocate in the arena that became active after the delete, then prove a foreign
    // reset leaves it untouched.
    let sentinel = ts::palloc(32);
    assert!(!sentinel.is_null());
    assert!(ts::get_memory_chunk_space(sentinel) >= 32);
    let mut local = 0_u8;
    ts::memory_context_reset((&raw mut local).cast::<c_void>());
    assert!(
      ts::get_memory_chunk_space(sentinel) >= 32,
      "foreign reset freed the active context allocations"
    );
    ts::pfree(sentinel);

    // Allocations keep working after the delete/reset sequence.
    let after = ts::palloc(16);
    assert!(!after.is_null());
    ts::pfree(after);

    ts::memory_context_switch_to(prev);
    ts::memory_context_delete(second);
  }
}

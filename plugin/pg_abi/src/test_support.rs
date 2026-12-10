//! Crate-internal helpers exercised by the integration test suites.
//!
//! The project forbids inline test modules inside `src/`, so the few runtime
//! helpers that integration tests need are exposed here behind
//! `#[doc(hidden)]`. They are not part of the stable API.

use core::ffi::{c_char, c_void};

use crate::{
  guc::{
    test_clear_guc_store, test_guc_store_unborrowed, test_guc_write_fails, test_seed_string_guc,
  },
  memctx::{
    alloc_set_context_create_internal as mem_context_create,
    current_memory_context as mem_current_context, get_memory_chunk_space as mem_chunk_space,
    memory_context_delete as mem_context_delete, memory_context_reset as mem_context_reset,
    memory_context_switch_to as mem_context_switch_to, palloc as mem_palloc, pfree as mem_pfree,
  },
  spi_shim::sql_has_returning as scan_returning,
};

/// Seeds a string GUC entry owned by the current test thread.
pub fn guc_seed_string(name: &str, default_val: &str) {
  test_seed_string_guc(name, default_val);
}

/// Attempts one GUC write with an injected allocation failure.
#[must_use]
pub fn guc_write_fails(name: &str, value: &str) -> bool {
  test_guc_write_fails(name, value)
}

/// Whether the thread-local GUC store is currently unborrowed.
#[must_use]
pub fn guc_store_unborrowed() -> bool {
  test_guc_store_unborrowed()
}

/// Clears every GUC entry registered on this thread.
pub fn guc_store_clear() {
  test_clear_guc_store();
}

/// Runs the `RETURNING` scanner used by `SPI_execute` result classification.
#[must_use]
pub fn sql_has_returning(sql: &str) -> bool {
  scan_returning(sql)
}

/// Raw `palloc` entry point used by the memory-context suite.
///
/// # Safety
/// Must be called from an initialized host thread.
pub unsafe fn palloc(size: usize) -> *mut c_void {
  // SAFETY: Forwarded caller contract.
  unsafe { mem_palloc(size) }
}

/// Raw `pfree` entry point used by the memory-context suite.
///
/// # Safety
/// `pointer` must be null or returned by `palloc`.
pub unsafe fn pfree(pointer: *mut c_void) {
  // SAFETY: Forwarded caller contract.
  unsafe { mem_pfree(pointer) }
}

/// Raw `GetMemoryChunkSpace` entry point used by the memory-context suite.
///
/// # Safety
/// `pointer` must be null or returned by `palloc`.
pub unsafe fn get_memory_chunk_space(pointer: *mut c_void) -> usize {
  // SAFETY: Forwarded caller contract.
  unsafe { mem_chunk_space(pointer) }
}

/// Raw `AllocSetContextCreateInternal` entry point used by the memory-context suite.
///
/// # Safety
/// `parent` must be null or a live `MemoryContext` handle.
pub unsafe fn alloc_set_context_create_internal(
  parent: *mut c_void,
  name: *const c_char,
  min_context_size: usize,
  init_block_size: usize,
  max_block_size: usize,
) -> *mut c_void {
  // SAFETY: Forwarded caller contract.
  unsafe {
    mem_context_create(
      parent,
      name,
      min_context_size,
      init_block_size,
      max_block_size,
    )
  }
}

/// Raw `MemoryContextSwitchTo` entry point used by the memory-context suite.
///
/// # Safety
/// `context` must be null or a live `MemoryContext` handle.
pub unsafe fn memory_context_switch_to(context: *mut c_void) -> *mut c_void {
  // SAFETY: Forwarded caller contract.
  unsafe { mem_context_switch_to(context) }
}

/// Raw `MemoryContextReset` entry point used by the memory-context suite.
///
/// # Safety
/// `context` must be null or a live `MemoryContext` handle.
pub unsafe fn memory_context_reset(context: *mut c_void) {
  // SAFETY: Forwarded caller contract.
  unsafe { mem_context_reset(context) }
}

/// Raw `MemoryContextDelete` entry point used by the memory-context suite.
///
/// # Safety
/// `context` must be null or a live `MemoryContext` handle.
pub unsafe fn memory_context_delete(context: *mut c_void) {
  // SAFETY: Forwarded caller contract.
  unsafe { mem_context_delete(context) }
}

/// Raw `CurrentMemoryContext` accessor used by the memory-context suite.
#[must_use]
pub fn current_memory_context() -> *mut c_void {
  mem_current_context()
}

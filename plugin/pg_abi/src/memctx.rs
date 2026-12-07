//! Thread-local PostgreSQL `MemoryContext` (`palloc` / `pfree` / `repalloc`) arena.
//!
//! `CurrentMemoryContext` lives in a process-global C symbol, so an extension that switches
//! contexts with the inline `MemoryContextSwitchTo` is treated as the source of truth whenever
//! it still points at one of our live arenas.

use core::{
  cell::RefCell,
  cmp::min,
  ffi::{c_char, c_int, c_void},
  mem::take,
  ptr::{copy_nonoverlapping, null_mut, write_bytes},
  slice,
};
use std::alloc::{Layout, alloc, alloc_zeroed, dealloc};

use anydb_pg_err::{SQLSTATE_OUT_OF_MEMORY, SQLSTATE_PROGRAM_LIMIT_EXCEEDED};
use ihash::{HashMap, HashMapExt};

use crate::{array::MAX_ALLOC_SIZE, error_shim::raise_now, ffi::ffi_guard};

const ALLOC_ALIGN: usize = 16;
const MCXT_ALLOC_HUGE: c_int = 0x01;
const MCXT_ALLOC_NO_OOM: c_int = 0x02;
const MCXT_ALLOC_ZERO: c_int = 0x04;

/// Allocation failure deferred until the thread-local runtime borrow is released.
///
/// `raise_now` reaches `siglongjmp`, which skips Rust unwinding and `RefMut::drop`.
/// Returning this plain `Copy` value lets every entry point drop the `MEM_RUNTIME`
/// borrow before it jumps, so a later `CallArenaGuard::drop` never observes a
/// permanently borrowed runtime.
#[derive(Clone, Copy)]
pub(crate) enum MemErr {
  /// Request exceeds PostgreSQL's `MaxAllocSize` or produces an invalid layout.
  ProgramLimit(&'static str),
  /// The backing allocator returned null for a required allocation.
  OutOfMemory,
}

impl MemErr {
  /// Raises the deferred PostgreSQL `ERROR` after the runtime borrow is gone.
  ///
  /// Callers must drop every heap local first: the jump skips Rust `Drop` frames.
  pub(crate) fn raise(self) -> ! {
    match self {
      Self::ProgramLimit(message) => raise_now(SQLSTATE_PROGRAM_LIMIT_EXCEEDED, message),
      Self::OutOfMemory => raise_now(SQLSTATE_OUT_OF_MEMORY, "out of memory"),
    }
  }
}

unsafe extern "C" {
  fn anydb_abi_get_current_mcxt() -> *mut c_void;
  fn anydb_abi_set_current_mcxt(cxt: *mut c_void);
  fn anydb_abi_set_top_mcxt(cxt: *mut c_void);
}

#[repr(C)]
struct MemoryContextHandle {
  ctx_id: u64,
}

struct ChunkEntry {
  base_ptr: *mut u8,
  layout: Layout,
  user_size: usize,
}

struct ContextArena {
  handle: Box<MemoryContextHandle>,
  parent_id: u64,
  child_li: Vec<u64>,
  chunk_map: HashMap<usize, ChunkEntry>,
}

struct MemRuntime {
  next_ctx_id: u64,
  top_id: u64,
  current_id: u64,
  ctx_map: HashMap<u64, ContextArena>,
}

impl MemRuntime {
  fn new() -> Self {
    let top_handle = Box::new(MemoryContextHandle { ctx_id: 1 });
    let top_ptr = (&raw const *top_handle).cast_mut().cast::<c_void>();
    // SAFETY: Exported C globals TopMemoryContext/CurrentMemoryContext accept opaque pointers.
    unsafe {
      anydb_abi_set_top_mcxt(top_ptr);
      anydb_abi_set_current_mcxt(top_ptr);
    }
    let mut ctx_map = HashMap::new();
    ctx_map.insert(
      1,
      ContextArena {
        handle: top_handle,
        parent_id: 0,
        child_li: Vec::new(),
        chunk_map: HashMap::new(),
      },
    );
    Self {
      next_ctx_id: 2,
      top_id: 1,
      current_id: 1,
      ctx_map,
    }
  }

  fn sync_c_globals(&self) {
    if let Some(top) = self.ctx_map.get(&self.top_id) {
      let ptr = (&raw const *top.handle).cast_mut().cast::<c_void>();
      // SAFETY: Writes valid opaque MemoryContext handle pointer to C global TopMemoryContext.
      unsafe { anydb_abi_set_top_mcxt(ptr) };
    }
    if let Some(cur) = self.ctx_map.get(&self.current_id) {
      let ptr = (&raw const *cur.handle).cast_mut().cast::<c_void>();
      // SAFETY: Writes valid opaque MemoryContext handle pointer to C global CurrentMemoryContext.
      unsafe { anydb_abi_set_current_mcxt(ptr) };
    }
  }

  /// Resolves the live id currently selected by C's `CurrentMemoryContext`, if it is ours.
  fn c_active_id(&self) -> Option<u64> {
    // SAFETY: Reads exported C pointer global.
    let c_cur = unsafe { anydb_abi_get_current_mcxt() };
    self.ctx_id_of_handle(c_cur)
  }

  /// Maps a `MemoryContext` handle back to its arena id without dereferencing it.
  ///
  /// The registry is the sole authority: a pointer that does not match a live
  /// `MemoryContextHandle` address is never treated as a context.
  fn ctx_id_of_handle(&self, ptr: *mut c_void) -> Option<u64> {
    if ptr.is_null() {
      return None;
    }
    self.ctx_map.iter().find_map(|(&ctx_id, arena)| {
      let handle_ptr = (&raw const *arena.handle).cast_mut().cast::<c_void>();
      (handle_ptr == ptr).then_some(ctx_id)
    })
  }

  /// Finds a tracked allocation by user pointer without reading its header first.
  fn chunk_lookup(&self, user_ptr: *mut c_void) -> Option<(u64, usize)> {
    if user_ptr.is_null() {
      return None;
    }
    let key = user_ptr as usize;
    self.ctx_map.iter().find_map(|(&ctx_id, arena)| {
      arena
        .chunk_map
        .get(&key)
        .map(|entry| (ctx_id, entry.user_size))
    })
  }

  /// Context selected by C, falling back to the last Rust selection and then the top context.
  fn current_or_top_id(&self) -> u64 {
    self
      .c_active_id()
      .or_else(|| {
        self
          .ctx_map
          .contains_key(&self.current_id)
          .then_some(self.current_id)
      })
      .unwrap_or(self.top_id)
  }

  /// Target arena for an allocation API argument.
  ///
  /// A null context means "current"; an unregistered non-null handle falls back to the top
  /// context instead of silently aliasing another live arena.
  fn alloc_target_id(&self, cxt: *mut c_void) -> u64 {
    if cxt.is_null() {
      self.current_or_top_id()
    } else {
      self.ctx_id_of_handle(cxt).unwrap_or(self.top_id)
    }
  }

  fn create_context(&mut self, parent_id: u64) -> Result<*mut c_void, MemErr> {
    let ctx_id = self.next_ctx_id;
    let Some(next_ctx_id) = ctx_id.checked_add(1) else {
      return Err(MemErr::ProgramLimit("memory context id space exhausted"));
    };
    self.next_ctx_id = next_ctx_id;
    let handle = Box::new(MemoryContextHandle { ctx_id });
    let ptr = (&raw const *handle).cast_mut().cast::<c_void>();
    if let Some(parent) = self.ctx_map.get_mut(&parent_id) {
      parent.child_li.push(ctx_id);
    }
    self.ctx_map.insert(
      ctx_id,
      ContextArena {
        handle,
        parent_id,
        child_li: Vec::new(),
        chunk_map: HashMap::new(),
      },
    );
    Ok(ptr)
  }

  fn alloc_in(
    &mut self,
    ctx_id: u64,
    size: usize,
    zeroed: bool,
    no_oom: bool,
  ) -> Result<*mut c_void, MemErr> {
    // Resolve the owning arena before recording the chunk, so `pfree` always hits.
    let arena_id = if self.ctx_map.contains_key(&ctx_id) {
      ctx_id
    } else {
      self.top_id
    };
    let total = size.max(1);
    if size > MAX_ALLOC_SIZE {
      if no_oom {
        return Ok(null_mut());
      }
      return Err(MemErr::ProgramLimit("invalid memory alloc request size"));
    }
    let Ok(layout) = Layout::from_size_align(total, ALLOC_ALIGN) else {
      if no_oom {
        return Ok(null_mut());
      }
      return Err(MemErr::ProgramLimit("invalid allocation layout"));
    };
    // SAFETY: `total > 0` and `ALLOC_ALIGN` is a power of two.
    let base_ptr = unsafe {
      if zeroed {
        alloc_zeroed(layout)
      } else {
        alloc(layout)
      }
    };
    if base_ptr.is_null() {
      if no_oom {
        return Ok(null_mut());
      }
      return Err(MemErr::OutOfMemory);
    }
    if let Some(arena) = self.ctx_map.get_mut(&arena_id) {
      arena.chunk_map.insert(
        base_ptr as usize,
        ChunkEntry {
          base_ptr,
          layout,
          user_size: size,
        },
      );
    }
    Ok(base_ptr.cast::<c_void>())
  }

  fn free_ptr(&mut self, user_ptr: *mut c_void) {
    let key = user_ptr as usize;
    let Some((ctx_id, _)) = self.chunk_lookup(user_ptr) else {
      return;
    };
    if let Some(arena) = self.ctx_map.get_mut(&ctx_id)
      && let Some(entry) = arena.chunk_map.remove(&key)
    {
      // SAFETY: Matches the exact `Layout` returned from `alloc` / `alloc_zeroed`.
      unsafe { dealloc(entry.base_ptr, entry.layout) };
    }
  }

  fn realloc_ptr(&mut self, user_ptr: *mut c_void, new_size: usize) -> Result<*mut c_void, MemErr> {
    if user_ptr.is_null() {
      let ctx_id = self.current_or_top_id();
      return self.alloc_in(ctx_id, new_size, false, false);
    }
    let Some((ctx_id, user_size)) = self.chunk_lookup(user_ptr) else {
      return Ok(null_mut());
    };
    let dst = self.alloc_in(ctx_id, new_size, false, false)?;
    let copy_len = min(user_size, new_size);
    if copy_len > 0 {
      // SAFETY: Source and freshly allocated destination do not overlap and fit `copy_len`.
      unsafe {
        copy_nonoverlapping(user_ptr.cast::<u8>(), dst.cast::<u8>(), copy_len);
      }
    }
    self.free_ptr(user_ptr);
    Ok(dst)
  }

  fn reset_context(&mut self, ctx_id: u64) {
    let child_li = self
      .ctx_map
      .get_mut(&ctx_id)
      .map(|a| take(&mut a.child_li))
      .unwrap_or_default();
    for child in child_li {
      self.delete_context(child);
    }
    if let Some(arena) = self.ctx_map.get_mut(&ctx_id) {
      for (_, entry) in arena.chunk_map.drain() {
        // SAFETY: Deallocates each chunk tracked by this arena with its original layout.
        unsafe { dealloc(entry.base_ptr, entry.layout) };
      }
    }
  }

  fn delete_context(&mut self, ctx_id: u64) {
    if ctx_id == self.top_id {
      self.reset_context(ctx_id);
      return;
    }
    self.reset_context(ctx_id);
    if let Some(removed) = self.ctx_map.remove(&ctx_id) {
      let was_active = self.current_id == ctx_id || self.c_active_id() == Some(ctx_id);
      if self.current_id == ctx_id {
        self.current_id = removed.parent_id.max(self.top_id);
      }
      if let Some(parent) = self.ctx_map.get_mut(&removed.parent_id) {
        parent.child_li.retain(|&id| id != ctx_id);
      }
      // Never clobber a C-selected context unless the deleted one was itself active.
      if was_active {
        self.sync_c_globals();
      }
    }
  }
}

thread_local! {
  static MEM_RUNTIME: RefCell<MemRuntime> = RefCell::new(MemRuntime::new());
}

/// Ensures thread-local `TopMemoryContext` and `CurrentMemoryContext` C globals are initialized.
pub fn ensure_mem_context_init() {
  MEM_RUNTIME.with(|rt| rt.borrow().sync_c_globals());
}

/// Returns current thread's active `MemoryContext` handle pointer.
#[must_use]
pub fn current_memory_context() -> *mut c_void {
  MEM_RUNTIME.with(|rt| {
    let rt = rt.borrow();
    let active = rt.c_active_id().unwrap_or(rt.current_id);
    rt.ctx_map.get(&active).map_or(null_mut(), |a| {
      (&raw const *a.handle).cast_mut().cast::<c_void>()
    })
  })
}

/// Fallible `palloc` for callers that drop heap locals before [`MemErr::raise`].
pub(crate) fn try_palloc(size: usize) -> Result<*mut c_void, MemErr> {
  MEM_RUNTIME.with(|rt| {
    let mut rt = rt.borrow_mut();
    let cid = rt.current_or_top_id();
    rt.alloc_in(cid, size, false, false)
  })
}

/// Fallible `MemoryContextAlloc` that returns the error instead of raising.
pub(crate) fn try_memory_context_alloc(
  context: *mut c_void,
  size: usize,
) -> Result<*mut c_void, MemErr> {
  MEM_RUNTIME.with(|rt| {
    let mut rt = rt.borrow_mut();
    let cid = rt.alloc_target_id(context);
    rt.alloc_in(cid, size, false, false)
  })
}

/// RAII temporary call memory context protecting per-function C allocations (freed even after `siglongjmp`).
pub struct CallArenaGuard {
  call_ctx: *mut c_void,
  prev_ctx: *mut c_void,
}

impl CallArenaGuard {
  /// Pushes a temporary child memory context for one C function invocation.
  #[must_use]
  pub fn push() -> Self {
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
    match created {
      Ok(call_ctx) => Self { call_ctx, prev_ctx },
      Err(err) => err.raise(),
    }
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

/// Exported PostgreSQL `palloc`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "palloc")]
pub unsafe extern "C" fn palloc(size: usize) -> *mut c_void {
  ffi_guard(null_mut(), || {
    match MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      let cid = rt.current_or_top_id();
      rt.alloc_in(cid, size, false, false)
    }) {
      Ok(ptr) => ptr,
      Err(err) => err.raise(),
    }
  })
}

/// Exported PostgreSQL `palloc0`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "palloc0")]
pub unsafe extern "C" fn palloc0(size: usize) -> *mut c_void {
  ffi_guard(null_mut(), || {
    match MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      let cid = rt.current_or_top_id();
      rt.alloc_in(cid, size, true, false)
    }) {
      Ok(ptr) => ptr,
      Err(err) => err.raise(),
    }
  })
}

/// Exported PostgreSQL `palloc_extended`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "palloc_extended")]
pub unsafe extern "C" fn palloc_extended(size: usize, flags: c_int) -> *mut c_void {
  ffi_guard(null_mut(), || {
    let _huge = flags & MCXT_ALLOC_HUGE;
    match MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      let cid = rt.current_or_top_id();
      rt.alloc_in(
        cid,
        size,
        (flags & MCXT_ALLOC_ZERO) != 0,
        (flags & MCXT_ALLOC_NO_OOM) != 0,
      )
    }) {
      Ok(ptr) => ptr,
      Err(err) => err.raise(),
    }
  })
}

/// Exported PostgreSQL `repalloc`.
///
/// # Safety
/// `pointer` must be null or previously returned by `palloc` / `MemoryContextAlloc`.
#[unsafe(export_name = "repalloc")]
pub unsafe extern "C" fn repalloc(pointer: *mut c_void, size: usize) -> *mut c_void {
  ffi_guard(null_mut(), || {
    match MEM_RUNTIME.with(|rt| rt.borrow_mut().realloc_ptr(pointer, size)) {
      Ok(ptr) => ptr,
      Err(err) => err.raise(),
    }
  })
}

/// Exported PostgreSQL `pfree`.
///
/// # Safety
/// `pointer` must be null or previously allocated in a live `MemoryContext`.
#[unsafe(export_name = "pfree")]
pub unsafe extern "C" fn pfree(pointer: *mut c_void) {
  ffi_guard((), || {
    MEM_RUNTIME.with(|rt| rt.borrow_mut().free_ptr(pointer));
  });
}

/// Exported PostgreSQL `pstrdup`.
///
/// # Safety
/// `src` must point to a valid NUL-terminated C string.
#[unsafe(export_name = "pstrdup")]
pub unsafe extern "C" fn pstrdup(src: *const c_char) -> *mut c_char {
  ffi_guard(null_mut(), || {
    if src.is_null() {
      return null_mut();
    }
    // SAFETY: Computes the C string length with `strlen`.
    let len = unsafe { libc::strlen(src) };
    let Some(capacity) = len.checked_add(1) else {
      return null_mut();
    };
    // SAFETY: Allocates `capacity` bytes in current context and copies including trailing NUL.
    unsafe {
      let dst = palloc(capacity).cast::<u8>();
      if dst.is_null() {
        return null_mut();
      }
      copy_nonoverlapping(src.cast::<u8>(), dst, capacity);
      dst.cast::<c_char>()
    }
  })
}

/// Exported PostgreSQL `pnstrdup`.
///
/// # Safety
/// `src` must point to at least `len` readable bytes or contain a NUL within `len`.
#[unsafe(export_name = "pnstrdup")]
pub unsafe extern "C" fn pnstrdup(src: *const c_char, len: usize) -> *mut c_char {
  ffi_guard(null_mut(), || {
    if src.is_null() {
      return null_mut();
    }
    // SAFETY: Bounded scan up to `len` bytes for a NUL terminator.
    let actual = unsafe { libc::strnlen(src, len) };
    // SAFETY: Allocates `actual + 1` bytes and writes NUL terminator.
    unsafe {
      let dst = palloc(actual + 1).cast::<u8>();
      if dst.is_null() {
        return null_mut();
      }
      if actual > 0 {
        copy_nonoverlapping(src.cast::<u8>(), dst, actual);
      }
      *dst.add(actual) = 0;
      dst.cast::<c_char>()
    }
  })
}

/// Exported PostgreSQL `MemoryContextAlloc`.
///
/// # Safety
/// `context` must be null or a valid `MemoryContext` pointer.
#[unsafe(export_name = "MemoryContextAlloc")]
pub unsafe extern "C" fn memory_context_alloc(context: *mut c_void, size: usize) -> *mut c_void {
  ffi_guard(null_mut(), || {
    match MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      let cid = rt.alloc_target_id(context);
      rt.alloc_in(cid, size, false, false)
    }) {
      Ok(ptr) => ptr,
      Err(err) => err.raise(),
    }
  })
}

/// Exported PostgreSQL `MemoryContextAllocZero`.
///
/// # Safety
/// `context` must be null or a valid `MemoryContext` pointer.
#[unsafe(export_name = "MemoryContextAllocZero")]
pub unsafe extern "C" fn memory_context_alloc_zero(
  context: *mut c_void,
  size: usize,
) -> *mut c_void {
  ffi_guard(null_mut(), || {
    match MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      let cid = rt.alloc_target_id(context);
      rt.alloc_in(cid, size, true, false)
    }) {
      Ok(ptr) => ptr,
      Err(err) => err.raise(),
    }
  })
}

/// Exported PostgreSQL `MemoryContextAllocExtended`.
///
/// # Safety
/// `context` must be null or a valid `MemoryContext` pointer.
#[unsafe(export_name = "MemoryContextAllocExtended")]
pub unsafe extern "C" fn memory_context_alloc_extended(
  context: *mut c_void,
  size: usize,
  flags: c_int,
) -> *mut c_void {
  ffi_guard(null_mut(), || {
    let _huge = flags & MCXT_ALLOC_HUGE;
    match MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      let cid = rt.alloc_target_id(context);
      rt.alloc_in(
        cid,
        size,
        (flags & MCXT_ALLOC_ZERO) != 0,
        (flags & MCXT_ALLOC_NO_OOM) != 0,
      )
    }) {
      Ok(ptr) => ptr,
      Err(err) => err.raise(),
    }
  })
}

/// Exported PostgreSQL `MemoryContextSwitchTo`.
///
/// # Safety
/// `context` must be a valid `MemoryContext` pointer or null.
#[unsafe(export_name = "MemoryContextSwitchTo")]
pub unsafe extern "C" fn memory_context_switch_to(context: *mut c_void) -> *mut c_void {
  ffi_guard(null_mut(), || {
    MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      let active = rt.current_or_top_id();
      let prev = rt.ctx_map.get(&active).map_or(null_mut(), |a| {
        (&raw const *a.handle).cast_mut().cast::<c_void>()
      });
      // Null preserves PostgreSQL's "do not switch" behavior; an unregistered handle is
      // ignored instead of silently aliasing `current_id`.
      if let Some(next_id) = rt.ctx_id_of_handle(context) {
        rt.current_id = next_id;
        rt.sync_c_globals();
      }
      prev
    })
  })
}

/// Exported PostgreSQL `MemoryContextReset`.
///
/// # Safety
/// `context` must be null or a valid `MemoryContext` pointer.
#[unsafe(export_name = "MemoryContextReset")]
pub unsafe extern "C" fn memory_context_reset(context: *mut c_void) {
  ffi_guard((), || {
    MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      // Null, deleted, and foreign handles are strict no-ops: never reset `current_id`.
      if let Some(cid) = rt.ctx_id_of_handle(context) {
        rt.reset_context(cid);
      }
    });
  });
}

/// Exported PostgreSQL `MemoryContextDelete`.
///
/// # Safety
/// `context` must be null or a valid `MemoryContext` pointer.
#[unsafe(export_name = "MemoryContextDelete")]
pub unsafe extern "C" fn memory_context_delete(context: *mut c_void) {
  ffi_guard((), || {
    MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      // Null, already deleted, and foreign handles are strict no-ops.
      if let Some(cid) = rt.ctx_id_of_handle(context) {
        rt.delete_context(cid);
      }
    });
  });
}

/// Exported PostgreSQL `AllocSetContextCreateInternal`.
///
/// # Safety
/// `parent` must be null or a valid `MemoryContext` pointer.
#[unsafe(export_name = "AllocSetContextCreateInternal")]
pub unsafe extern "C" fn alloc_set_context_create_internal(
  parent: *mut c_void,
  _name: *const c_char,
  _min_context_size: usize,
  _init_block_size: usize,
  _max_block_size: usize,
) -> *mut c_void {
  ffi_guard(null_mut(), || {
    match MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      let parent_id = rt.alloc_target_id(parent);
      rt.create_context(parent_id)
    }) {
      Ok(ptr) => ptr,
      Err(err) => err.raise(),
    }
  })
}

/// Exported PostgreSQL `GetMemoryChunkSpace`.
///
/// # Safety
/// `pointer` must be null or previously returned by `palloc`.
#[unsafe(export_name = "GetMemoryChunkSpace")]
pub unsafe extern "C" fn get_memory_chunk_space(pointer: *mut c_void) -> usize {
  ffi_guard(0, || {
    MEM_RUNTIME.with(|rt| {
      rt.borrow()
        .chunk_lookup(pointer)
        .map_or(0, |(_, user_size)| user_size)
    })
  })
}

/// Callback used by `csrc/pg_trampoline.c::psprintf` to allocate NUL-terminated formatted strings.
///
/// # Safety
/// `buf` must point to at least `len` readable bytes when `len > 0`.
#[unsafe(export_name = "anydb_abi_palloc_fmt")]
pub unsafe extern "C" fn anydb_abi_palloc_fmt(buf: *const c_char, len: c_int) -> *mut c_void {
  ffi_guard(null_mut(), || {
    let n = usize::try_from(len).unwrap_or(0);
    // SAFETY: Allocates `n + 1` bytes in active context and copies formatted bytes + NUL.
    unsafe {
      let dst = palloc(n + 1).cast::<u8>();
      if dst.is_null() {
        return null_mut();
      }
      if n > 0 && !buf.is_null() {
        let src_slice = slice::from_raw_parts(buf.cast::<u8>(), n);
        copy_nonoverlapping(src_slice.as_ptr(), dst, n);
      }
      write_bytes(dst.add(n), 0, 1);
      dst.cast::<c_void>()
    }
  })
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn foreign_pointer_is_never_dereferenced() {
    let mut local = 0_u8;
    let foreign = (&raw mut local).cast::<c_void>();
    // SAFETY: The registry must reject the unregistered pointer before dereferencing it.
    assert_eq!(unsafe { get_memory_chunk_space(foreign) }, 0);
    // SAFETY: Freeing an unregistered pointer is a no-op, not a header read.
    unsafe { pfree(foreign) };
    assert_eq!(local, 0);
  }

  #[test]
  fn allocated_pointer_reports_its_tracked_size() {
    // SAFETY: The call runs on the test thread with an initialized arena.
    let ptr = unsafe { palloc(64) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` came from `palloc` and is still live.
    assert!(unsafe { get_memory_chunk_space(ptr) } >= 64);
    // SAFETY: Returns the same live allocation exactly once.
    unsafe { pfree(ptr) };
  }

  #[test]
  fn double_delete_and_foreign_reset_keep_active_context() {
    // SAFETY: Every call runs on the test thread with an initialized arena.
    unsafe {
      let first = alloc_set_context_create_internal(null_mut(), c"first".as_ptr(), 0, 0, 0);
      let second = alloc_set_context_create_internal(null_mut(), c"second".as_ptr(), 0, 0, 0);
      assert!(!first.is_null() && !second.is_null());

      let prev = memory_context_switch_to(first);
      // Deleting the active context twice must not fall back to resetting another arena.
      memory_context_delete(first);
      memory_context_delete(first);
      assert!(!current_memory_context().is_null());

      // Allocate in the arena that became active after the delete, then prove a foreign
      // reset leaves it untouched.
      let sentinel = palloc(32);
      assert!(!sentinel.is_null());
      assert!(get_memory_chunk_space(sentinel) >= 32);
      let mut local = 0_u8;
      memory_context_reset((&raw mut local).cast::<c_void>());
      assert!(
        get_memory_chunk_space(sentinel) >= 32,
        "foreign reset freed the active context allocations"
      );
      pfree(sentinel);

      // Allocations keep working after the delete/reset sequence.
      let after = palloc(16);
      assert!(!after.is_null());
      pfree(after);

      memory_context_switch_to(prev);
      memory_context_delete(second);
    }
  }
}

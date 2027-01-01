//! Thread-local PostgreSQL `MemoryContext` (`palloc` / `pfree` / `repalloc`) arena.
//!
//! `CurrentMemoryContext` lives in a process-global C symbol, so an extension that switches
//! contexts with the inline `MemoryContextSwitchTo` is treated as the source of truth whenever
//! it still points at one of our live arenas.

use core::{
  cell::RefCell,
  ffi::{c_char, c_int, c_void},
  fmt::{Display, Formatter, Result as FmtResult},
  ptr::{copy_nonoverlapping, null_mut, write_bytes},
  slice,
};
use std::alloc::{Layout, alloc, alloc_zeroed, dealloc};

use anydb_plugin_core::{SQLSTATE_OUT_OF_MEMORY, SQLSTATE_PROGRAM_LIMIT_EXCEEDED};
use anydb_spi_plugin::PluginScope;
use ihash::{HashMap, HashMapExt};

use crate::{
  array::MAX_ALLOC_SIZE, error::AbiError, error_shim::raise_now, ffi::ffi_guard, scope::AbiScope,
};

mod guard;
mod scope_rt;

pub(crate) use guard::{AbiExclusiveGuard, CallArenaGuard};
pub use scope_rt::{MemStat, clear_db_mem, clear_scope_mem, mem_stat};
pub(crate) use scope_rt::{isolate_scope_context, leave_scope_context};

fn active_scope() -> Option<PluginScope> {
  AbiScope::current().map(|scope| scope.plugin)
}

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
#[derive(Clone, Copy, Debug)]
pub(crate) enum MemErr {
  /// Request exceeds PostgreSQL's `MaxAllocSize` or produces an invalid layout.
  ProgramLimit(&'static str),
  /// The backing allocator returned null for a required allocation.
  OutOfMemory,
}

impl MemErr {
  /// Message carried by the Rust-side [`AbiError::Memory`] conversion.
  pub(crate) fn message(self) -> &'static str {
    match self {
      Self::ProgramLimit(message) => message,
      Self::OutOfMemory => "out of memory",
    }
  }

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

impl Display for MemErr {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(self.message())
  }
}

impl From<MemErr> for AbiError {
  fn from(err: MemErr) -> Self {
    Self::Memory(err.message().to_owned())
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

#[derive(Clone, Copy)]
struct ChunkOwner {
  scope: Option<PluginScope>,
  call_seq: u64,
}

struct ChunkEntry {
  base_ptr: *mut u8,
  layout: Layout,
  user_size: usize,
  scope: Option<PluginScope>,
  call_seq: u64,
}

struct ContextArena {
  handle: Box<MemoryContextHandle>,
  parent_id: u64,
  scope: Option<PluginScope>,
  call_seq: u64,
  child_li: Vec<u64>,
  chunk_map: HashMap<usize, ChunkEntry>,
}

struct MemRuntime {
  next_ctx_id: u64,
  top_id: u64,
  current_id: u64,
  call_seq_tick: u64,
  active_call_seq: Option<u64>,
  resident_byte_cnt: usize,
  ctx_map: HashMap<u64, ContextArena>,
  /// Handle address to arena id, so C-supplied `MemoryContext` pointers resolve in O(1).
  handle_map: HashMap<usize, u64>,
  /// User allocation address to owning arena id, so `pfree`/`repalloc` never scan.
  owner_map: HashMap<usize, u64>,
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
        scope: None,
        call_seq: 0,
        child_li: Vec::new(),
        chunk_map: HashMap::new(),
      },
    );
    let mut handle_map = HashMap::new();
    handle_map.insert(top_ptr as usize, 1);
    Self {
      next_ctx_id: 2,
      top_id: 1,
      current_id: 1,
      call_seq_tick: 0,
      active_call_seq: None,
      resident_byte_cnt: 0,
      ctx_map,
      handle_map,
      owner_map: HashMap::new(),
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

  /// Raw id currently stored in C's `CurrentMemoryContext`, if it matches any live handle.
  fn raw_c_active_id(&self) -> Option<u64> {
    // SAFETY: Reads exported C pointer global.
    let c_cur = unsafe { anydb_abi_get_current_mcxt() };
    if c_cur.is_null() {
      return None;
    }
    self.handle_map.get(&(c_cur as usize)).copied()
  }

  /// Whether `ctx_id` is visible to `active` (`None` scope means host/unscoped).
  fn ctx_accessible(&self, ctx_id: u64, active: Option<PluginScope>) -> bool {
    let Some(arena) = self.ctx_map.get(&ctx_id) else {
      return false;
    };
    match (arena.scope, active) {
      (None, _) => true,
      (Some(owner), Some(cur)) => owner == cur,
      (Some(_), None) => false,
    }
  }

  /// Resolves the live id currently selected by C's `CurrentMemoryContext` if accessible to active scope.
  fn c_active_id(&self) -> Option<u64> {
    let active = active_scope();
    self
      .raw_c_active_id()
      .filter(|&ctx_id| self.ctx_accessible(ctx_id, active))
  }

  /// Maps a `MemoryContext` handle back to its arena id without dereferencing it.
  ///
  /// The registry is the sole authority: a pointer that does not match a live
  /// `MemoryContextHandle` address owned by the active scope is never treated as a context.
  fn ctx_id_of_handle(&self, ptr: *mut c_void) -> Option<u64> {
    if ptr.is_null() {
      return None;
    }
    let active = active_scope();
    self
      .handle_map
      .get(&(ptr as usize))
      .copied()
      .filter(|&ctx_id| self.ctx_accessible(ctx_id, active))
  }

  /// Finds a tracked allocation by user pointer without reading its header first.
  fn chunk_lookup(&self, user_ptr: *mut c_void) -> Option<(u64, usize)> {
    if user_ptr.is_null() {
      return None;
    }
    let active = active_scope();
    let key = user_ptr as usize;
    let ctx_id = *self.owner_map.get(&key)?;
    if !self.ctx_accessible(ctx_id, active) {
      return None;
    }
    let entry = self.ctx_map.get(&ctx_id)?.chunk_map.get(&key)?;
    if ctx_id == self.top_id
      && let Some(owner) = entry.scope
      && active != Some(owner)
    {
      return None;
    }
    Some((ctx_id, entry.user_size))
  }

  /// Context selected by C, falling back to the last Rust selection and then the top context.
  fn current_or_top_id(&self) -> u64 {
    let active = active_scope();
    self
      .c_active_id()
      .or_else(|| {
        self
          .ctx_accessible(self.current_id, active)
          .then_some(self.current_id)
      })
      .unwrap_or(self.top_id)
  }

  /// Target arena for an allocation API argument.
  ///
  /// A null context means "current"; any other handle must belong to this host, so a foreign
  /// or already deleted context is rejected instead of aliasing an unrelated arena.
  fn alloc_target_id(&self, cxt: *mut c_void) -> Result<u64, MemErr> {
    if cxt.is_null() {
      Ok(self.current_or_top_id())
    } else {
      self.ctx_id_of_handle(cxt).ok_or(MemErr::ProgramLimit(
        "allocation target is not a registered MemoryContext",
      ))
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
        scope: active_scope(),
        call_seq: self.active_call_seq.unwrap_or(0),
        child_li: Vec::new(),
        chunk_map: HashMap::new(),
      },
    );
    self.handle_map.insert(ptr as usize, ctx_id);
    Ok(ptr)
  }

  fn alloc_in(
    &mut self,
    ctx_id: u64,
    size: usize,
    zeroed: bool,
    no_oom: bool,
  ) -> Result<*mut c_void, MemErr> {
    let owner = ChunkOwner {
      scope: active_scope(),
      call_seq: self.active_call_seq.unwrap_or(0),
    };
    self.alloc_in_owner(ctx_id, size, zeroed, no_oom, owner)
  }

  fn alloc_in_owner(
    &mut self,
    ctx_id: u64,
    size: usize,
    zeroed: bool,
    no_oom: bool,
    owner: ChunkOwner,
  ) -> Result<*mut c_void, MemErr> {
    if !self.ctx_map.contains_key(&ctx_id) {
      return Err(MemErr::ProgramLimit(
        "allocation target context is not live",
      ));
    }
    let arena_id = ctx_id;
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
    self.resident_byte_cnt = self.resident_byte_cnt.saturating_add(layout.size());
    if let Some(arena) = self.ctx_map.get_mut(&arena_id) {
      arena.chunk_map.insert(
        base_ptr as usize,
        ChunkEntry {
          base_ptr,
          layout,
          user_size: size,
          scope: owner.scope,
          call_seq: owner.call_seq,
        },
      );
    }
    self.owner_map.insert(base_ptr as usize, arena_id);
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
      self.owner_map.remove(&key);
      self.resident_byte_cnt = self.resident_byte_cnt.saturating_sub(entry.layout.size());
      // SAFETY: Matches the exact `Layout` returned from `alloc` / `alloc_zeroed`.
      unsafe { dealloc(entry.base_ptr, entry.layout) };
    }
  }
}

thread_local! {
  static MEM_RUNTIME: RefCell<MemRuntime> = RefCell::new(MemRuntime::new());
}

/// Ensures thread-local `TopMemoryContext` and `CurrentMemoryContext` C globals are initialized.
pub fn ensure_mem_context_init() {
  let _exclusive = AbiExclusiveGuard::enter();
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

/// Host-owned allocation in `TopMemoryContext` that survives per-scope and per-call cleanup.
pub(crate) fn try_top_host_alloc(size: usize) -> Result<*mut c_void, MemErr> {
  MEM_RUNTIME.with(|rt| {
    let mut rt = rt.borrow_mut();
    let top_id = rt.top_id;
    let owner = ChunkOwner {
      scope: None,
      call_seq: 0,
    };
    rt.alloc_in_owner(top_id, size, false, false, owner)
  })
}

/// Fallible zeroed `palloc` for pure-Rust callers.
pub(crate) fn try_palloc0(size: usize) -> Result<*mut c_void, MemErr> {
  MEM_RUNTIME.with(|rt| {
    let mut rt = rt.borrow_mut();
    let cid = rt.current_or_top_id();
    rt.alloc_in(cid, size, true, false)
  })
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
      let cid = rt.alloc_target_id(context)?;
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
      let cid = rt.alloc_target_id(context)?;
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
      let cid = rt.alloc_target_id(context)?;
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
        rt.delete_context_unchecked(cid);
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
      let parent_id = rt.alloc_target_id(parent)?;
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

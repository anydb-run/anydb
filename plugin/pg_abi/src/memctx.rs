//! Thread-local PostgreSQL `MemoryContext` (`palloc` / `pfree` / `repalloc`) arena.

use core::{
  cell::RefCell,
  cmp::min,
  ffi::{c_char, c_int, c_void},
  mem::MaybeUninit,
  ptr::{copy_nonoverlapping, null_mut, write_bytes},
  slice,
};
use std::alloc::{Layout, alloc, alloc_zeroed, dealloc};

use ihash::{HashMap, HashMapExt};

const HEADER_MAGIC: u64 = 0x5047_5449_4B56_4D43;
const ALLOC_ALIGN: usize = 16;

unsafe extern "C" {
  fn anydb_abi_get_current_mcxt() -> *mut c_void;
  fn anydb_abi_set_current_mcxt(cxt: *mut c_void);
  fn anydb_abi_set_top_mcxt(cxt: *mut c_void);
}

#[repr(C, align(16))]
#[derive(Clone, Copy)]
struct AllocHeader {
  magic: u64,
  user_size: usize,
  ctx_id: u32,
  _pad: u32,
}

#[repr(C)]
struct MemoryContextHandle {
  ctx_id: u32,
}

struct ChunkEntry {
  base_ptr: *mut u8,
  layout: Layout,
}

struct ContextArena {
  handle: Box<MemoryContextHandle>,
  parent_id: u32,
  child_li: Vec<u32>,
  chunk_map: HashMap<usize, ChunkEntry>,
}

struct MemRuntime {
  next_ctx_id: u32,
  top_id: u32,
  current_id: u32,
  ctx_map: HashMap<u32, ContextArena>,
}

impl MemRuntime {
  fn new() -> Self {
    let top_handle = Box::new(MemoryContextHandle { ctx_id: 1 });
    let top_ptr = Box::into_raw(top_handle);
    // SAFETY: Exported C globals TopMemoryContext/CurrentMemoryContext accept opaque pointers.
    unsafe {
      anydb_abi_set_top_mcxt(top_ptr.cast::<c_void>());
      anydb_abi_set_current_mcxt(top_ptr.cast::<c_void>());
    }
    // SAFETY: `top_ptr` was just created by `Box::into_raw` with valid alignment and ownership.
    let owned_handle = unsafe { Box::from_raw(top_ptr) };
    let mut ctx_map = HashMap::new();
    ctx_map.insert(
      1,
      ContextArena {
        handle: owned_handle,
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

  fn create_context(&mut self, parent_id: u32) -> *mut c_void {
    let ctx_id = self.next_ctx_id;
    self.next_ctx_id = self.next_ctx_id.saturating_add(1);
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
    ptr
  }

  fn resolve_ctx_id(&self, cxt: *mut c_void) -> u32 {
    if cxt.is_null() {
      // Check if C code swapped CurrentMemoryContext directly.
      // SAFETY: Reads exported C pointer global.
      let c_cur = unsafe { anydb_abi_get_current_mcxt() };
      if c_cur.is_null() {
        return self.current_id;
      }
      // SAFETY: Any non-null pointer written by our arena points to a live MemoryContextHandle.
      let cid = unsafe { (*c_cur.cast::<MemoryContextHandle>()).ctx_id };
      if self.ctx_map.contains_key(&cid) {
        return cid;
      }
      return self.current_id;
    }
    // SAFETY: Opaque `MemoryContext` pointers originate from `MemoryContextHandle`.
    let cid = unsafe { (*cxt.cast::<MemoryContextHandle>()).ctx_id };
    if self.ctx_map.contains_key(&cid) {
      cid
    } else {
      self.current_id
    }
  }

  fn alloc_in(&mut self, ctx_id: u32, size: usize, zeroed: bool) -> *mut c_void {
    let header_size = size_of::<AllocHeader>();
    let actual_size = size.max(1);
    let total = header_size.saturating_add(actual_size);
    let Ok(layout) = Layout::from_size_align(total, ALLOC_ALIGN) else {
      return null_mut();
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
      return null_mut();
    }
    let hdr = AllocHeader {
      magic: HEADER_MAGIC,
      user_size: size,
      ctx_id,
      _pad: 0,
    };
    // SAFETY: `base_ptr` holds at least `header_size` bytes aligned to 16.
    unsafe {
      copy_nonoverlapping((&raw const hdr).cast::<u8>(), base_ptr, header_size);
    }
    // SAFETY: Adding `header_size` stays strictly within the allocated region.
    let user_ptr = unsafe { base_ptr.add(header_size) };
    let arena_id = if self.ctx_map.contains_key(&ctx_id) {
      ctx_id
    } else {
      self.top_id
    };
    if let Some(arena) = self.ctx_map.get_mut(&arena_id) {
      arena
        .chunk_map
        .insert(user_ptr as usize, ChunkEntry { base_ptr, layout });
    }
    user_ptr.cast::<c_void>()
  }

  fn free_ptr(&mut self, user_ptr: *mut c_void) {
    if user_ptr.is_null() {
      return;
    }
    let mut hdr = MaybeUninit::<AllocHeader>::uninit();
    // SAFETY: Copies preceding `AllocHeader` bytes from valid `palloc` pointer without alignment assumptions.
    let hdr = unsafe {
      let hdr_ptr = user_ptr.cast::<u8>().sub(size_of::<AllocHeader>());
      copy_nonoverlapping(
        hdr_ptr,
        hdr.as_mut_ptr().cast::<u8>(),
        size_of::<AllocHeader>(),
      );
      hdr.assume_init()
    };
    if hdr.magic != HEADER_MAGIC {
      return;
    }
    if let Some(arena) = self.ctx_map.get_mut(&hdr.ctx_id)
      && let Some(entry) = arena.chunk_map.remove(&(user_ptr as usize))
    {
      // SAFETY: Matches the exact `Layout` returned from `alloc` / `alloc_zeroed`.
      unsafe { dealloc(entry.base_ptr, entry.layout) };
    }
  }

  fn realloc_ptr(&mut self, user_ptr: *mut c_void, new_size: usize) -> *mut c_void {
    if user_ptr.is_null() {
      return self.alloc_in(self.current_id, new_size, false);
    }
    let mut hdr = MaybeUninit::<AllocHeader>::uninit();
    // SAFETY: Copies preceding `AllocHeader` bytes from valid `palloc` pointer.
    let hdr = unsafe {
      let hdr_ptr = user_ptr.cast::<u8>().sub(size_of::<AllocHeader>());
      copy_nonoverlapping(
        hdr_ptr,
        hdr.as_mut_ptr().cast::<u8>(),
        size_of::<AllocHeader>(),
      );
      hdr.assume_init()
    };
    if hdr.magic != HEADER_MAGIC {
      return null_mut();
    }
    let dst = self.alloc_in(hdr.ctx_id, new_size, false);
    if dst.is_null() {
      return null_mut();
    }
    let copy_len = min(hdr.user_size, new_size);
    if copy_len > 0 {
      // SAFETY: Source and freshly allocated destination do not overlap and fit `copy_len`.
      unsafe {
        copy_nonoverlapping(user_ptr.cast::<u8>(), dst.cast::<u8>(), copy_len);
      }
    }
    self.free_ptr(user_ptr);
    dst
  }

  fn reset_context(&mut self, ctx_id: u32) {
    let child_li = self
      .ctx_map
      .get(&ctx_id)
      .map(|a| a.child_li.clone())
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

  fn delete_context(&mut self, ctx_id: u32) {
    if ctx_id == self.top_id {
      self.reset_context(ctx_id);
      return;
    }
    self.reset_context(ctx_id);
    if let Some(removed) = self.ctx_map.remove(&ctx_id) {
      if self.current_id == ctx_id {
        self.current_id = removed.parent_id.max(self.top_id);
      }
      if let Some(parent) = self.ctx_map.get_mut(&removed.parent_id) {
        parent.child_li.retain(|&id| id != ctx_id);
      }
      self.sync_c_globals();
    }
  }
}

thread_local! {
  static MEM_RUNTIME: RefCell<MemRuntime> = RefCell::new(MemRuntime::new());
}

/// Ensures thread-local `TopMemoryContext` and `CurrentMemoryContext` C globals are initialized.
pub fn ensure_mem_contexts_init() {
  MEM_RUNTIME.with(|rt| rt.borrow().sync_c_globals());
}

/// Returns current thread's active `MemoryContext` handle pointer.
#[must_use]
pub fn current_memory_context() -> *mut c_void {
  MEM_RUNTIME.with(|rt| {
    let rt = rt.borrow();
    rt.ctx_map.get(&rt.current_id).map_or(null_mut(), |a| {
      (&raw const *a.handle).cast_mut().cast::<c_void>()
    })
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
    let call_ctx = MEM_RUNTIME.with(|rt| {
      let mut rt = rt.borrow_mut();
      let cur_id = rt.current_id;
      let ctx = rt.create_context(cur_id);
      rt.current_id = rt.resolve_ctx_id(ctx);
      rt.sync_c_globals();
      ctx
    });
    Self { call_ctx, prev_ctx }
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
  MEM_RUNTIME.with(|rt| {
    let mut rt = rt.borrow_mut();
    let cid = rt.resolve_ctx_id(null_mut());
    rt.alloc_in(cid, size, false)
  })
}

/// Exported PostgreSQL `palloc0`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "palloc0")]
pub unsafe extern "C" fn palloc0(size: usize) -> *mut c_void {
  MEM_RUNTIME.with(|rt| {
    let mut rt = rt.borrow_mut();
    let cid = rt.resolve_ctx_id(null_mut());
    rt.alloc_in(cid, size, true)
  })
}

/// Exported PostgreSQL `palloc_extended`.
///
/// # Safety
/// Must be called from an initialized host thread.
#[unsafe(export_name = "palloc_extended")]
pub unsafe extern "C" fn palloc_extended(size: usize, flags: c_int) -> *mut c_void {
  const MCXT_ALLOC_ZERO: c_int = 0x04;
  // SAFETY: Delegates directly to `palloc` or `palloc0` on the same thread.
  unsafe {
    if (flags & MCXT_ALLOC_ZERO) != 0 {
      palloc0(size)
    } else {
      palloc(size)
    }
  }
}

/// Exported PostgreSQL `repalloc`.
///
/// # Safety
/// `pointer` must be null or previously returned by `palloc` / `MemoryContextAlloc`.
#[unsafe(export_name = "repalloc")]
pub unsafe extern "C" fn repalloc(pointer: *mut c_void, size: usize) -> *mut c_void {
  MEM_RUNTIME.with(|rt| rt.borrow_mut().realloc_ptr(pointer, size))
}

/// Exported PostgreSQL `pfree`.
///
/// # Safety
/// `pointer` must be null or previously allocated in a live `MemoryContext`.
#[unsafe(export_name = "pfree")]
pub unsafe extern "C" fn pfree(pointer: *mut c_void) {
  MEM_RUNTIME.with(|rt| rt.borrow_mut().free_ptr(pointer));
}

/// Exported PostgreSQL `pstrdup`.
///
/// # Safety
/// `src` must point to a valid NUL-terminated C string.
#[unsafe(export_name = "pstrdup")]
pub unsafe extern "C" fn pstrdup(src: *const c_char) -> *mut c_char {
  if src.is_null() {
    return null_mut();
  }
  let mut len = 0usize;
  // SAFETY: Scans until NUL terminator inside valid C string.
  while unsafe { *src.add(len) } != 0 {
    len += 1;
  }
  // SAFETY: Allocates `len + 1` bytes in current context and copies including trailing NUL.
  unsafe {
    let dst = palloc(len + 1).cast::<u8>();
    if !dst.is_null() {
      copy_nonoverlapping(src.cast::<u8>(), dst, len + 1);
    }
    dst.cast::<c_char>()
  }
}

/// Exported PostgreSQL `pnstrdup`.
///
/// # Safety
/// `src` must point to at least `len` readable bytes or contain a NUL within `len`.
#[unsafe(export_name = "pnstrdup")]
pub unsafe extern "C" fn pnstrdup(src: *const c_char, len: usize) -> *mut c_char {
  if src.is_null() {
    return null_mut();
  }
  let mut actual = 0usize;
  // SAFETY: Scans up to `len` bytes for NUL terminator.
  while actual < len && unsafe { *src.add(actual) } != 0 {
    actual += 1;
  }
  // SAFETY: Allocates `actual + 1` bytes and writes NUL terminator.
  unsafe {
    let dst = palloc(actual + 1).cast::<u8>();
    if !dst.is_null() {
      if actual > 0 {
        copy_nonoverlapping(src.cast::<u8>(), dst, actual);
      }
      *dst.add(actual) = 0;
    }
    dst.cast::<c_char>()
  }
}

/// Exported PostgreSQL `MemoryContextAlloc`.
///
/// # Safety
/// `context` must be null or a valid `MemoryContext` pointer.
#[unsafe(export_name = "MemoryContextAlloc")]
pub unsafe extern "C" fn memory_context_alloc(context: *mut c_void, size: usize) -> *mut c_void {
  MEM_RUNTIME.with(|rt| {
    let mut rt = rt.borrow_mut();
    let cid = rt.resolve_ctx_id(context);
    rt.alloc_in(cid, size, false)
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
  MEM_RUNTIME.with(|rt| {
    let mut rt = rt.borrow_mut();
    let cid = rt.resolve_ctx_id(context);
    rt.alloc_in(cid, size, true)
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
  const MCXT_ALLOC_ZERO: c_int = 0x04;
  // SAFETY: Allocates in `context`, honoring zero-initialization flag.
  unsafe {
    if (flags & MCXT_ALLOC_ZERO) != 0 {
      memory_context_alloc_zero(context, size)
    } else {
      memory_context_alloc(context, size)
    }
  }
}

/// Exported PostgreSQL `MemoryContextSwitchTo`.
///
/// # Safety
/// `context` must be a valid `MemoryContext` pointer or null.
#[unsafe(export_name = "MemoryContextSwitchTo")]
pub unsafe extern "C" fn memory_context_switch_to(context: *mut c_void) -> *mut c_void {
  MEM_RUNTIME.with(|rt| {
    let mut rt = rt.borrow_mut();
    let prev = rt.ctx_map.get(&rt.current_id).map_or(null_mut(), |a| {
      (&raw const *a.handle).cast_mut().cast::<c_void>()
    });
    if !context.is_null() {
      let next_id = rt.resolve_ctx_id(context);
      rt.current_id = next_id;
      rt.sync_c_globals();
    }
    prev
  })
}

/// Exported PostgreSQL `MemoryContextReset`.
///
/// # Safety
/// `context` must be null or a valid `MemoryContext` pointer.
#[unsafe(export_name = "MemoryContextReset")]
pub unsafe extern "C" fn memory_context_reset(context: *mut c_void) {
  if context.is_null() {
    return;
  }
  MEM_RUNTIME.with(|rt| {
    let mut rt = rt.borrow_mut();
    let cid = rt.resolve_ctx_id(context);
    rt.reset_context(cid);
  });
}

/// Exported PostgreSQL `MemoryContextDelete`.
///
/// # Safety
/// `context` must be null or a valid `MemoryContext` pointer.
#[unsafe(export_name = "MemoryContextDelete")]
pub unsafe extern "C" fn memory_context_delete(context: *mut c_void) {
  if context.is_null() {
    return;
  }
  MEM_RUNTIME.with(|rt| {
    let mut rt = rt.borrow_mut();
    let cid = rt.resolve_ctx_id(context);
    rt.delete_context(cid);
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
  MEM_RUNTIME.with(|rt| {
    let mut rt = rt.borrow_mut();
    let parent_id = rt.resolve_ctx_id(parent);
    rt.create_context(parent_id)
  })
}

/// Exported PostgreSQL `GetMemoryChunkSpace`.
///
/// # Safety
/// `pointer` must be null or previously returned by `palloc`.
#[unsafe(export_name = "GetMemoryChunkSpace")]
pub unsafe extern "C" fn get_memory_chunk_space(pointer: *mut c_void) -> usize {
  if pointer.is_null() {
    return 0;
  }
  let mut hdr = MaybeUninit::<AllocHeader>::uninit();
  // SAFETY: Copies preceding `AllocHeader` bytes from valid `palloc` pointer.
  let hdr = unsafe {
    let hdr_ptr = pointer.cast::<u8>().sub(size_of::<AllocHeader>());
    copy_nonoverlapping(
      hdr_ptr,
      hdr.as_mut_ptr().cast::<u8>(),
      size_of::<AllocHeader>(),
    );
    hdr.assume_init()
  };
  if hdr.magic == HEADER_MAGIC {
    hdr.user_size + size_of::<AllocHeader>()
  } else {
    0
  }
}

/// Callback used by `csrc/pg_trampoline.c::psprintf` to allocate NUL-terminated formatted strings.
///
/// # Safety
/// `buf` must point to at least `len` readable bytes when `len > 0`.
#[unsafe(export_name = "anydb_abi_palloc_fmt")]
pub unsafe extern "C" fn anydb_abi_palloc_fmt(buf: *const c_char, len: c_int) -> *mut c_void {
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
}

//! POSIX dynamic loader (`dlopen`/`dlsym`), PostgreSQL `PG_MODULE_MAGIC` verifier, and LTO symbol anchor.
//!
//! # Single-owner boundary
//!
//! PostgreSQL extension `.so` files link against process-global C symbols (`PG_exception_stack`,
//! `CurrentMemoryContext`, `SPI_tuptable`) and mutate their own private statics from `_PG_init`.
//! AnyDB runs one `PgAbiHost` per worker core, so this module treats native C-ABI state as owned by
//! a single core at a time: libraries are pinned for the process lifetime (no `dlclose`/`_PG_fini`
//! racing a concurrent caller) and all GUC/OID registrations are keyed by their owning library.
//! A future out-of-process worker can lift the remaining cross-core `_PG_init` serialization
//! requirement; until then callers must not share one extension `.so` across cores.

use core::{
  cell::RefCell,
  ffi::{CStr, c_char, c_int, c_void},
  hint::black_box,
  mem::{MaybeUninit, offset_of, transmute},
  ptr::{copy_nonoverlapping, null_mut, read},
};
use std::{
  ffi::CString,
  path::{Path, PathBuf},
};

use ihash::{HashMap, HashMapExt};
use libc::{RTLD_GLOBAL, RTLD_NOW, dlclose, dlopen, dlsym};

use crate::{
  abi_type::{
    INDEX_MAX_KEYS, NAMEDATALEN, PG_VERSION_NUM, PgAbiValues, PgFinfoFn, PgInitFn, PgMagicFn,
    PgMagicStruct, PgV1Fn,
  },
  array, btree_cmp, cryptohash,
  error::{AbiError, Result},
  error_shim, fmgr, guc, hash, memctx, misc,
  so_path::verify_path_in_roots,
  spi_shim, srf, stringinfo, text_abi, varlena,
};

/// Offset of the `abi_fields` member inside `Pg_magic_struct`.
const MAGIC_ABI_OFFSET: usize = offset_of!(PgMagicStruct, abi_fields);
/// Minimum `len` accepted by the magic check: the full host `Pg_magic_struct`.
///
/// PostgreSQL 19 always reports `sizeof(Pg_magic_struct)` here, so a shorter
/// block cannot expose the complete ABI layout the host validates.
const MAGIC_MIN_LEN: usize = size_of::<PgMagicStruct>();

#[cfg(pg_popcount_fnptr)]
fn popcount_anchor() -> usize {
  (&raw const misc::PG_POPCOUNT_OPTIMIZED).cast::<u8>() as usize
}

#[cfg(not(pg_popcount_fnptr))]
fn popcount_anchor() -> usize {
  misc::pg_popcount_optimized as *const () as usize
}

#[cfg(pg_popcount_fnptr)]
fn popcount_masked_anchor() -> usize {
  (&raw const misc::PG_POPCOUNT_MASKED_OPTIMIZED).cast::<u8>() as usize
}

#[cfg(not(pg_popcount_fnptr))]
fn popcount_masked_anchor() -> usize {
  misc::pg_popcount_masked_optimized as *const () as usize
}

// C shims are exported for runtime `dlsym` only; referencing their addresses from Rust keeps
// them alive under `-Wl,--gc-sections` because no Rust code calls them directly.
unsafe extern "C" {
  fn construct_array();
  fn construct_md_array();
  fn deconstruct_array();
  fn DirectFunctionCall5Coll();
  fn DirectFunctionCall6Coll();
  fn FunctionCall5Coll();
  fn FunctionCall6Coll();
  fn errmsg();
  fn errmsg_internal();
  fn errdetail();
  fn errhint();
  fn elog_finish();
  fn appendStringInfo();
  fn psprintf();
  fn pg_sprintf();
  fn pg_snprintf();
  fn DefineCustomIntVariable();
  fn DefineCustomRealVariable();
  fn DefineCustomBoolVariable();
  fn DefineCustomStringVariable();
  fn DefineCustomEnumVariable();
}

/// Keeps all exported PostgreSQL C-ABI shims anchored across `lto = "fat"` so `dlsym` inside `.so`
/// extensions resolves every host symbol at runtime.
pub fn ensure_abi_symbol_link() {
  memctx::ensure_mem_context_init();
  btree_cmp::ensure_symbol_link();
  let addr_li = [
    memctx::palloc as *const () as usize,
    memctx::palloc0 as *const () as usize,
    memctx::palloc_extended as *const () as usize,
    memctx::repalloc as *const () as usize,
    memctx::pfree as *const () as usize,
    memctx::pstrdup as *const () as usize,
    memctx::pnstrdup as *const () as usize,
    memctx::memory_context_alloc as *const () as usize,
    memctx::memory_context_alloc_zero as *const () as usize,
    memctx::memory_context_alloc_extended as *const () as usize,
    memctx::memory_context_switch_to as *const () as usize,
    memctx::memory_context_reset as *const () as usize,
    memctx::memory_context_delete as *const () as usize,
    memctx::alloc_set_context_create_internal as *const () as usize,
    memctx::get_memory_chunk_space as *const () as usize,
    memctx::anydb_abi_palloc_fmt as *const () as usize,
    error_shim::errstart as *const () as usize,
    error_shim::errstart_cold as *const () as usize,
    error_shim::errcode as *const () as usize,
    error_shim::errfinish as *const () as usize,
    error_shim::elog_start as *const () as usize,
    error_shim::anydb_abi_set_errmsg as *const () as usize,
    error_shim::anydb_abi_set_errdetail as *const () as usize,
    error_shim::anydb_abi_set_errhint as *const () as usize,
    error_shim::anydb_abi_elog_finish as *const () as usize,
    error_shim::errsave_start as *const () as usize,
    error_shim::errsave_finish as *const () as usize,
    varlena::pg_detoast_datum as *const () as usize,
    varlena::pg_detoast_datum_copy as *const () as usize,
    varlena::pg_detoast_datum_packed as *const () as usize,
    varlena::pg_detoast_datum_slice as *const () as usize,
    varlena::text_to_cstring as *const () as usize,
    varlena::cstring_to_text as *const () as usize,
    varlena::cstring_to_text_with_len as *const () as usize,
    varlena::uuid_in as *const () as usize,
    varlena::uuid_out as *const () as usize,
    stringinfo::init_string_info as *const () as usize,
    stringinfo::make_string_info as *const () as usize,
    stringinfo::enlarge_string_info as *const () as usize,
    stringinfo::append_binary_string_info as *const () as usize,
    stringinfo::append_string_info_string as *const () as usize,
    stringinfo::append_string_info_char as *const () as usize,
    stringinfo::reset_string_info as *const () as usize,
    stringinfo::anydb_abi_strinfo_append as *const () as usize,
    array::build::construct_empty_array as *const () as usize,
    array::build::anydb_abi_construct_array as *const () as usize,
    array::build::anydb_abi_construct_md_array as *const () as usize,
    array::build::construct_array_builtin as *const () as usize,
    array::scan::anydb_abi_deconstruct_array as *const () as usize,
    array::scan::deconstruct_array_builtin as *const () as usize,
    array::scan::array_create_iterator as *const () as usize,
    array::scan::array_iterate as *const () as usize,
    array::scan::array_free_iterator as *const () as usize,
    fmgr::function_call_invoke as *const () as usize,
    fmgr::fmgr_info as *const () as usize,
    fmgr::fmgr_info_cxt as *const () as usize,
    fmgr::direct_function_call_1_coll as *const () as usize,
    fmgr::direct_function_call_2_coll as *const () as usize,
    fmgr::direct_function_call_3_coll as *const () as usize,
    fmgr::direct_function_call_4_coll as *const () as usize,
    fmgr::anydb_abi_direct_call_n as *const () as usize,
    fmgr::anydb_abi_flinfo_call_n as *const () as usize,
    fmgr::function_call_1_coll as *const () as usize,
    fmgr::function_call_2_coll as *const () as usize,
    fmgr::function_call_3_coll as *const () as usize,
    fmgr::function_call_4_coll as *const () as usize,
    fmgr::oid_function_call_1_coll as *const () as usize,
    fmgr::oid_function_call_2_coll as *const () as usize,
    fmgr::get_fn_expr_argtype as *const () as usize,
    fmgr::get_fn_expr_rettype as *const () as usize,
    guc::anydb_abi_define_custom_guc as *const () as usize,
    guc::get_config_option_by_name as *const () as usize,
    guc::set_config_option as *const () as usize,
    guc::emit_warnings_on_placeholders as *const () as usize,
    guc::mark_guc_prefix_reserved as *const () as usize,
    srf::context::init_multi_func_call as *const () as usize,
    srf::context::per_multi_func_call as *const () as usize,
    srf::context::end_multi_func_call as *const () as usize,
    srf::context::init_materialized_srf as *const () as usize,
    srf::desc::create_template_tuple_desc as *const () as usize,
    srf::desc::tuple_desc_init_entry as *const () as usize,
    srf::desc::bless_tuple_desc as *const () as usize,
    srf::tuple::heap_form_tuple as *const () as usize,
    srf::tuple::heap_deform_tuple as *const () as usize,
    srf::tuple::heap_getattr as *const () as usize,
    srf::tuple::heap_tuple_get_datum as *const () as usize,
    srf::tuple::tuplestore_begin_heap as *const () as usize,
    srf::tuple::tuplestore_putvalues as *const () as usize,
    srf::tuple::tuplestore_puttuple as *const () as usize,
    srf::tuple::tuplestore_end as *const () as usize,
    srf::desc::get_call_result_type as *const () as usize,
    spi_shim::spi_connect as *const () as usize,
    spi_shim::spi_execute as *const () as usize,
    spi_shim::spi_finish as *const () as usize,
    spi_shim::spi_getvalue as *const () as usize,
    spi_shim::spi_getbinval as *const () as usize,
    spi_shim::spi_fnumber as *const () as usize,
    spi_shim::spi_gettypeid as *const () as usize,
    spi_shim::spi_freetuptable as *const () as usize,
    spi_shim::spi_palloc as *const () as usize,
    spi_shim::spi_pfree as *const () as usize,
    spi_shim::spi_result_code_string as *const () as usize,
    misc::palloc_mul as *const () as usize,
    misc::palloc0_mul as *const () as usize,
    misc::repalloc_mul as *const () as usize,
    misc::array_get_n_items as *const () as usize,
    misc::array_contains_nulls as *const () as usize,
    popcount_anchor(),
    popcount_masked_anchor(),
    misc::pg_qsort as *const () as usize,
    misc::check_stack_depth as *const () as usize,
    misc::process_interrupts as *const () as usize,
    misc::generic_restriction_selectivity as *const () as usize,
    misc::has_fn_opclass_options as *const () as usize,
    misc::get_fn_opclass_options as *const () as usize,
    misc::init_local_reloptions as *const () as usize,
    misc::add_local_int_reloption as *const () as usize,
    misc::register_reloptions_validator as *const () as usize,
    misc::pq_begintypsend as *const () as usize,
    misc::pq_endtypsend as *const () as usize,
    misc::pq_sendtext as *const () as usize,
    misc::pq_getmsgint as *const () as usize,
    misc::pq_getmsgtext as *const () as usize,
    text_abi::pg_database_locale as *const () as usize,
    text_abi::pg_mblen_cstr as *const () as usize,
    text_abi::pg_mblen_range as *const () as usize,
    text_abi::t_isalnum_cstr as *const () as usize,
    text_abi::pg_strfold as *const () as usize,
    text_abi::str_tolower as *const () as usize,
    text_abi::varstr_cmp as *const () as usize,
    hash::hash_bytes as *const () as usize,
    hash::hash_bytes_extended as *const () as usize,
    hash::hash_bytes_uint32 as *const () as usize,
    hash::hash_bytes_uint32_extended as *const () as usize,
    cryptohash::pg_cryptohash_create as *const () as usize,
    cryptohash::pg_cryptohash_init as *const () as usize,
    cryptohash::pg_cryptohash_update as *const () as usize,
    cryptohash::pg_cryptohash_final as *const () as usize,
    cryptohash::pg_cryptohash_free as *const () as usize,
    cryptohash::pg_cryptohash_error as *const () as usize,
    btree_cmp::caller_finfo_function_call_2 as *const () as usize,
    btree_cmp::pg_mbcliplen as *const () as usize,
    anydb_abi_call_init as *const () as usize,
    (&raw const misc::PG_CRC32_TABLE).cast::<u8>() as usize,
    (&raw const misc::PG_NUMBER_OF_ONES).cast::<u8>() as usize,
    construct_array as *const () as usize,
    construct_md_array as *const () as usize,
    deconstruct_array as *const () as usize,
    DirectFunctionCall5Coll as *const () as usize,
    DirectFunctionCall6Coll as *const () as usize,
    FunctionCall5Coll as *const () as usize,
    FunctionCall6Coll as *const () as usize,
    errmsg as *const () as usize,
    errmsg_internal as *const () as usize,
    errdetail as *const () as usize,
    errhint as *const () as usize,
    elog_finish as *const () as usize,
    appendStringInfo as *const () as usize,
    psprintf as *const () as usize,
    pg_sprintf as *const () as usize,
    pg_snprintf as *const () as usize,
    DefineCustomIntVariable as *const () as usize,
    DefineCustomRealVariable as *const () as usize,
    DefineCustomBoolVariable as *const () as usize,
    DefineCustomStringVariable as *const () as usize,
    DefineCustomEnumVariable as *const () as usize,
  ];
  let _ = black_box(addr_li);
}

thread_local! {
  /// Number of live `PgSharedLib` handles referencing each `.so` path on this core thread.
  static LIB_REF_MAP: RefCell<HashMap<PathBuf, usize>> = RefCell::new(HashMap::new());
}

/// Loaded PostgreSQL C/`.so` dynamic library validated via `Pg_magic_func`.
pub struct PgSharedLib {
  path: PathBuf,
  handle: *mut c_void,
  pg_major: i32,
}

impl PgSharedLib {
  /// Opens a shared library inside `lib_dir_li`, binding canonical sandbox validation to `dlopen`.
  pub(crate) fn open_verified(path: &Path, lib_dir_li: &[PathBuf]) -> Result<Self> {
    let canon_path = verify_path_in_roots(path, lib_dir_li)?;
    Self::open_canon(canon_path)
  }

  fn open_canon(canon_path: PathBuf) -> Result<Self> {
    ensure_abi_symbol_link();
    let c_path = CString::new(canon_path.to_string_lossy().as_bytes()).map_err(|_| {
      AbiError::DynamicLoad(format!(
        "invalid shared library path {}",
        canon_path.display()
      ))
    })?;
    // SAFETY: Loads `.so` with RTLD_NOW | RTLD_GLOBAL after ABI globals & symbols are anchored.
    let handle = unsafe { dlopen(c_path.as_ptr(), RTLD_NOW | RTLD_GLOBAL) };
    if handle.is_null() {
      let err_msg = last_dlerror().unwrap_or_else(|| String::from("unknown dlopen error"));
      return Err(AbiError::DynamicLoad(format!(
        "could not load library \"{}\": {err_msg}",
        canon_path.display()
      )));
    }

    let mut lib = Self {
      path: canon_path,
      handle,
      pg_major: PG_VERSION_NUM / 100,
    };

    lib.pg_major = match lib.verify_magic() {
      Ok(major) => major,
      Err(err) => {
        // SAFETY: `verify_magic` runs before `_PG_init`, so no extension callbacks or
        // globals are registered; close the handle immediately instead of leaking it.
        unsafe { dlclose(lib.handle) };
        lib.handle = null_mut();
        return Err(err);
      }
    };
    let already_open =
      LIB_REF_MAP.with(|map| map.borrow().get(&lib.path).copied().unwrap_or(0) > 0);
    if !already_open && let Some(init_fn) = lib.lookup_opt_init("_PG_init") {
      guc::set_current_library(&lib.path);
      // SAFETY: `_PG_init` runs inside a C sigsetjmp trampoline so an `ereport(ERROR)` unwinds
      // cleanly before any Rust frame is skipped.
      let jumped = unsafe { anydb_abi_call_init(init_fn) };
      guc::clear_current_library();
      if jumped != 0 {
        let err = error_shim::take_pending_error();
        error_shim::reset_pending_error();
        // Roll back any custom GUCs or fmgr callbacks registered before `_PG_init` raised;
        // keep the `.so` pinned in address space so lingering static pointers stay safe.
        guc::deregister_library(&lib.path);
        fmgr::deregister_library_fn_li(&lib.path);
        lib.handle = null_mut();
        return Err(err);
      }
      error_shim::reset_pending_error();
    }

    LIB_REF_MAP.with(|map| {
      let mut map = map.borrow_mut();
      let cnt = map.entry(lib.path.clone()).or_insert(0);
      *cnt = cnt.saturating_add(1);
    });
    Ok(lib)
  }

  /// Path on disk from which this shared library was loaded.
  #[must_use]
  pub fn path(&self) -> &Path {
    &self.path
  }

  /// Major PostgreSQL ABI version reported by `Pg_magic_func`.
  #[must_use]
  pub const fn pg_major(&self) -> i32 {
    self.pg_major
  }

  fn verify_magic(&self) -> Result<i32> {
    let Some(magic_sym) = self.raw_dlsym("Pg_magic_func")? else {
      return Err(AbiError::MagicMismatch(format!(
        "incompatible library \"{}\": missing magic block (Pg_magic_func)",
        self.path.display()
      )));
    };
    // SAFETY: `Pg_magic_func` returns pointer to `static const Pg_magic_struct`.
    let magic_fn: PgMagicFn = unsafe { transmute::<*mut c_void, PgMagicFn>(magic_sym) };
    // SAFETY: Calling static magic query function takes no inputs and reads constant metadata.
    let magic_ptr = unsafe { magic_fn() };
    if magic_ptr.is_null() {
      return Err(AbiError::MagicMismatch(String::from(
        "Pg_magic_func returned null",
      )));
    }
    // Read `len` first: it declares how much of the magic block is readable, and the
    // full host layout is required before any ABI field is compared.
    // SAFETY: The first four bytes of every `Pg_magic_struct` are `len`.
    let magic_len = unsafe { read(magic_ptr.cast::<i32>()) };
    let Ok(magic_len_usize) = usize::try_from(magic_len) else {
      return Err(AbiError::MagicMismatch(format!(
        "extension magic block reports an invalid length ({magic_len} bytes)"
      )));
    };
    if magic_len_usize < MAGIC_MIN_LEN {
      return Err(AbiError::MagicMismatch(format!(
        "extension magic block is too short ({magic_len} bytes, need >= {MAGIC_MIN_LEN})"
      )));
    }
    // SAFETY: `magic_len` proves the ABI bytes are readable; copy them into an aligned local
    // instead of forging a more-aligned pointer into the module's magic block.
    let abi = unsafe {
      let mut abi = MaybeUninit::<PgAbiValues>::uninit();
      copy_nonoverlapping(
        magic_ptr.cast::<u8>().add(MAGIC_ABI_OFFSET),
        abi.as_mut_ptr().cast::<u8>(),
        size_of::<PgAbiValues>(),
      );
      abi.assume_init()
    };
    let host_major = PG_VERSION_NUM / 100;
    if abi.version != host_major {
      return Err(AbiError::MagicMismatch(format!(
        "extension built for PostgreSQL {} but this host implements PostgreSQL {}",
        abi.version / 100,
        host_major / 100
      )));
    }
    if abi.funcmaxargs != 100 {
      return Err(AbiError::MagicMismatch(format!(
        "FUNC_MAX_ARGS mismatch: got {}, expected 100",
        abi.funcmaxargs
      )));
    }
    if abi.indexmaxkeys != INDEX_MAX_KEYS {
      return Err(AbiError::MagicMismatch(format!(
        "INDEX_MAX_KEYS mismatch: got {}, expected {INDEX_MAX_KEYS}",
        abi.indexmaxkeys
      )));
    }
    if abi.namedatalen != NAMEDATALEN {
      return Err(AbiError::MagicMismatch(format!(
        "NAMEDATALEN mismatch: got {}, expected {NAMEDATALEN}",
        abi.namedatalen
      )));
    }
    if abi.float8byval != 1 {
      return Err(AbiError::MagicMismatch(format!(
        "FLOAT8PASSBYVAL mismatch: got {}, expected 1",
        abi.float8byval
      )));
    }
    Ok(abi.version)
  }

  fn lookup_opt_init(&self, name: &str) -> Option<PgInitFn> {
    let raw = self.raw_dlsym(name).ok()??;
    // SAFETY: `_PG_init` / `_PG_fini` take no arguments and return void per PG spec.
    Some(unsafe { transmute::<*mut c_void, PgInitFn>(raw) })
  }

  /// Resolves a PostgreSQL V1 C function symbol and verifies `pg_finfo_<sym>` reports `api_version == 1`.
  pub fn resolve_v1_fn(&self, symbol: &str) -> Result<PgV1Fn> {
    let finfo_name = format!("pg_finfo_{symbol}");
    let Some(finfo_raw) = self.raw_dlsym(&finfo_name)? else {
      return Err(AbiError::DynamicLoad(format!(
        "missing pg_finfo_{symbol}: symbol \"{symbol}\" is not a PostgreSQL V1 function"
      )));
    };
    // SAFETY: `pg_finfo_<sym>` conforms to `PgFinfoFn`.
    let finfo_fn: PgFinfoFn = unsafe { transmute::<*mut c_void, PgFinfoFn>(finfo_raw) };
    // SAFETY: Calling metadata descriptor getter.
    let rec_ptr = unsafe { finfo_fn() };
    if rec_ptr.is_null() {
      return Err(AbiError::DynamicLoad(format!(
        "pg_finfo_{symbol} returned null"
      )));
    }
    // SAFETY: Validated non-null `PgFinfoRecord`.
    let rec = unsafe { *rec_ptr };
    if rec.api_version != 1 {
      return Err(AbiError::DynamicLoad(format!(
        "unsupported PG calling convention version {} for symbol \"{symbol}\" (expected V1)",
        rec.api_version
      )));
    }
    let fn_raw = self.raw_dlsym(symbol)?.ok_or_else(|| {
      AbiError::DynamicLoad(format!(
        "could not find function \"{symbol}\" in file \"{}\"",
        self.path.display()
      ))
    })?;
    // SAFETY: Caller uses PG V1 signature `PGFunction` checked above.
    Ok(unsafe { transmute::<*mut c_void, PgV1Fn>(fn_raw) })
  }

  fn raw_dlsym(&self, symbol: &str) -> Result<Option<*mut c_void>> {
    let c_sym = CString::new(symbol)
      .map_err(|_| AbiError::DynamicLoad(format!("invalid symbol name \"{symbol}\"")))?;
    // SAFETY: Clears prior `dlerror` before resolving `c_sym`.
    unsafe {
      let _ = libc::dlerror();
    }
    // SAFETY: Looks up `c_sym` inside opened `self.handle`.
    let ptr = unsafe { dlsym(self.handle, c_sym.as_ptr()) };
    if ptr.is_null() {
      return Ok(None);
    }
    Ok(Some(ptr))
  }
}

impl Drop for PgSharedLib {
  fn drop(&mut self) {
    if self.handle.is_null() {
      return;
    }
    let last_ref = LIB_REF_MAP.with(|map| {
      let mut map = map.borrow_mut();
      match map.get_mut(&self.path) {
        Some(cnt) if *cnt > 1 => {
          *cnt -= 1;
          false
        }
        Some(_) => {
          map.remove(&self.path);
          true
        }
        None => true,
      }
    });
    // Libraries are pinned for the process lifetime: PostgreSQL itself never unloads extension
    // modules, and `dlclose` here would invalidate GUC target pointers and V1 code addresses that
    // other cores or retained `FmgrInfo` handles may still use.  GUC/OID registrations are
    // deregistered once the last `PgSharedLib` handle on this thread drops so a future reload
    // cannot observe stale entries.
    if last_ref {
      guc::deregister_library(&self.path);
      fmgr::deregister_library_fn_li(&self.path);
    }
    self.handle = null_mut();
  }
}

unsafe extern "C" {
  fn anydb_abi_call_init(fn_ptr: PgInitFn) -> c_int;
}

fn last_dlerror() -> Option<String> {
  // SAFETY: Returns thread-local C error string from POSIX `dlerror`.
  let ptr: *const c_char = unsafe { libc::dlerror() };
  if ptr.is_null() {
    None
  } else {
    // SAFETY: Non-null `dlerror` pointer is valid NUL-terminated string until next dl* call.
    Some(
      unsafe { CStr::from_ptr(ptr) }
        .to_string_lossy()
        .into_owned(),
    )
  }
}

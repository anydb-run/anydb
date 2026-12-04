//! POSIX dynamic loader (`dlopen`/`dlsym`), PostgreSQL `PG_MODULE_MAGIC` verifier, and LTO symbol anchor.

use core::{
  ffi::{CStr, c_char, c_void},
  hint::black_box,
  mem::transmute,
  ptr::null_mut,
};
use std::{
  ffi::CString,
  path::{Path, PathBuf},
};

use libc::{RTLD_GLOBAL, RTLD_NOW, dlclose, dlerror, dlopen, dlsym};

use crate::{
  abi_types::{PG_VERSION_NUM, PgFinfoFn, PgInitFn, PgMagicFn, PgV1Fn},
  array, btree_cmp, cryptohash,
  error::{AbiError, Result},
  error_shim, fmgr, guc, hash, memctx, misc, spi_shim, srf, stringinfo, text_abi, varlena,
};

/// Minimum PostgreSQL major version (`15.0`) accepted by dynamic `.so` compatibility mode.
const MIN_COMPAT_MAJOR: i32 = 1500;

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

/// Keeps all exported PostgreSQL C-ABI shims anchored across `lto = "fat"` so `dlsym` inside `.so`
/// extensions resolves every host symbol at runtime.
pub fn ensure_abi_symbols_linked() {
  memctx::ensure_mem_contexts_init();
  btree_cmp::ensure_symbols_linked();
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
    array::construct_empty_array as *const () as usize,
    array::anydb_abi_construct_array as *const () as usize,
    array::construct_array_builtin as *const () as usize,
    array::anydb_abi_deconstruct_array as *const () as usize,
    array::deconstruct_array_builtin as *const () as usize,
    fmgr::direct_function_call_1_coll as *const () as usize,
    fmgr::direct_function_call_2_coll as *const () as usize,
    fmgr::anydb_abi_direct_call_n as *const () as usize,
    fmgr::anydb_abi_flinfo_call_n as *const () as usize,
    guc::anydb_abi_define_custom_guc as *const () as usize,
    guc::get_config_option_by_name as *const () as usize,
    guc::set_config_option as *const () as usize,
    srf::init_multi_func_call as *const () as usize,
    srf::per_multi_func_call as *const () as usize,
    srf::end_multi_func_call as *const () as usize,
    srf::init_materialized_srf as *const () as usize,
    spi_shim::spi_connect as *const () as usize,
    spi_shim::spi_execute as *const () as usize,
    spi_shim::spi_finish as *const () as usize,
    spi_shim::spi_getvalue as *const () as usize,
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
    guc::set_config_option as *const () as usize,
    guc::mark_guc_prefix_reserved as *const () as usize,
    error_shim::errsave_start as *const () as usize,
    error_shim::errsave_finish as *const () as usize,
    (&raw const misc::PG_CRC32_TABLE).cast::<u8>() as usize,
    (&raw const misc::PG_NUMBER_OF_ONES).cast::<u8>() as usize,
  ];
  let _ = black_box(addr_li);
}

/// Loaded PostgreSQL C/`.so` dynamic library validated via `Pg_magic_func`.
pub struct PgSharedLib {
  path: PathBuf,
  handle: *mut c_void,
  fini_fn: Option<PgInitFn>,
  pg_major: i32,
}

impl PgSharedLib {
  /// Opens a shared library, checks `Pg_magic_func`, and invokes `_PG_init` if exported.
  pub fn open(path: &Path) -> Result<Self> {
    ensure_abi_symbols_linked();
    let c_path = CString::new(path.to_string_lossy().as_bytes()).map_err(|_| {
      AbiError::DynamicLoad(format!("invalid shared library path {}", path.display()))
    })?;
    // SAFETY: Loads `.so` with RTLD_NOW | RTLD_GLOBAL after ABI globals & symbols are anchored.
    let handle = unsafe { dlopen(c_path.as_ptr(), RTLD_NOW | RTLD_GLOBAL) };
    if handle.is_null() {
      let err_msg = last_dlerror().unwrap_or_else(|| String::from("unknown dlopen error"));
      return Err(AbiError::DynamicLoad(format!(
        "could not load library \"{}\": {err_msg}",
        path.display()
      )));
    }

    let mut lib = Self {
      path: path.to_path_buf(),
      handle,
      fini_fn: None,
      pg_major: PG_VERSION_NUM / 100,
    };

    lib.pg_major = lib.verify_magic()?;
    lib.fini_fn = lib.lookup_opt_init("_PG_fini");
    if let Some(init_fn) = lib.lookup_opt_init("_PG_init") {
      // SAFETY: Calls optional PostgreSQL extension initializer once on load.
      unsafe { init_fn() };
    }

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
    // SAFETY: Validated non-null magic block.
    let magic = unsafe { *magic_ptr };
    if magic.abi_fields.version < MIN_COMPAT_MAJOR {
      return Err(AbiError::MagicMismatch(format!(
        "extension built for older PostgreSQL version {} (expected >= 15)",
        magic.abi_fields.version / 100
      )));
    }
    if magic.abi_fields.funcmaxargs != 100 {
      return Err(AbiError::MagicMismatch(format!(
        "FUNC_MAX_ARGS mismatch: got {}, expected 100",
        magic.abi_fields.funcmaxargs
      )));
    }
    Ok(magic.abi_fields.version)
  }

  fn lookup_opt_init(&self, name: &str) -> Option<PgInitFn> {
    let raw = self.raw_dlsym(name).ok()??;
    // SAFETY: `_PG_init` / `_PG_fini` take no arguments and return void per PG spec.
    Some(unsafe { transmute::<*mut c_void, PgInitFn>(raw) })
  }

  /// Resolves a PostgreSQL V1 C function symbol and verifies `pg_finfo_<sym>` reports `api_version == 1`.
  pub fn resolve_v1_fn(&self, symbol: &str) -> Result<PgV1Fn> {
    let finfo_name = format!("pg_finfo_{symbol}");
    if let Some(finfo_raw) = self.raw_dlsym(&finfo_name)? {
      // SAFETY: `pg_finfo_<sym>` conforms to `PgFinfoFn`.
      let finfo_fn: PgFinfoFn = unsafe { transmute::<*mut c_void, PgFinfoFn>(finfo_raw) };
      // SAFETY: Calling metadata descriptor getter.
      let rec_ptr = unsafe { finfo_fn() };
      if !rec_ptr.is_null() {
        // SAFETY: Validated non-null `PgFinfoRecord`.
        let rec = unsafe { *rec_ptr };
        if rec.api_version != 1 {
          return Err(AbiError::DynamicLoad(format!(
            "unsupported PG calling convention version {} for symbol \"{symbol}\" (expected V1)",
            rec.api_version
          )));
        }
      }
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
      let _ = dlerror();
    }
    // SAFETY: Looks up `c_sym` inside opened `self.handle`.
    let ptr = unsafe { dlsym(self.handle, c_sym.as_ptr()) };
    if ptr.is_null()
      && let Some(err) = last_dlerror()
    {
      let _ = err;
      return Ok(None);
    }
    if ptr.is_null() {
      return Ok(None);
    }
    Ok(Some(ptr))
  }
}

impl Drop for PgSharedLib {
  fn drop(&mut self) {
    if let Some(fini_fn) = self.fini_fn {
      // SAFETY: Invokes optional `_PG_fini` on module unload.
      unsafe { fini_fn() };
    }
    if !self.handle.is_null() {
      // SAFETY: Balances successful `dlopen` handle when `PgSharedLib` drops.
      let _ = unsafe { dlclose(self.handle) };
      self.handle = null_mut();
    }
  }
}

fn last_dlerror() -> Option<String> {
  // SAFETY: Returns thread-local C error string from POSIX `dlerror`.
  let ptr: *const c_char = unsafe { dlerror() };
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

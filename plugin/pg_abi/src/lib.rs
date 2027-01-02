//! PostgreSQL 19 C-ABI dynamic extension host (`fmgr` V1, `palloc`, `ereport`, `SPI`, `.control`/`.sql`).

pub(crate) mod abi_type;
pub(crate) mod array;
pub(crate) mod btree_cmp;
pub(crate) mod control;
mod control_plan;
pub(crate) mod cryptohash;
pub mod err_table;
pub mod error;
pub(crate) mod error_shim;
pub mod ffi;
pub(crate) mod fmgr;
pub(crate) mod guc;
pub(crate) mod hash;
mod host_shim;
mod install_diff;
mod lib_cache;
pub(crate) mod loader;
pub(crate) mod memctx;
pub(crate) mod misc;
pub mod oid_map;
pub mod scope;
pub(crate) mod script;
mod so_path;
pub(crate) mod spi_shim;
pub(crate) mod spi_status;
pub(crate) mod srf;
pub(crate) mod stringinfo;
pub(crate) mod text_abi;
pub(crate) mod varlena;

use std::{borrow::Cow, env::var, path::PathBuf, rc::Rc};

use anydb_plugin_core::{PluginFuncDef, PluginFuncHandler, PluginRegistry, ascii_lower};
use anydb_spi_plugin::{
  PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginScope, PluginVolatility,
};
use anydb_spi_type::SqlType;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

#[doc(hidden)]
pub use crate::abi_type::{FunctionCallInfoBaseData, NullableDatum};
#[doc(hidden)]
pub use crate::array::owned_from_pg_array;
#[doc(hidden)]
pub use crate::install_diff::{
  new_function_contribution, new_guc_contribution, new_index_am_contribution, new_op_contribution,
};
#[doc(hidden)]
pub use crate::loader::PgSharedLib;
use crate::{
  control::PgControl,
  fmgr::{FnOidGuard, alloc_fn_oid, invoke_v1_scalar, register_oid_v1_fn_for_scope},
  guc::{
    apply_host_guc, set_abi_guc, set_abi_guc_in, sync_library_guc_to_registry,
    sync_opened_library_guc_to_registry,
  },
  host_shim::run_with_host,
  lib_cache::{DEFAULT_MAX_LIB_CNT, LibCacheEntry, LibOrder},
  loader::PgSharedLib as SharedLib,
  memctx::AbiExclusiveGuard,
  so_path::resolve_module_so,
  srf::context::invoke_v1_srf,
};
pub use crate::{
  control::{ControlInstallPlanInput, ControlInstallReq, ControlUpdatePlanInput, ControlUpdateReq},
  control_plan::{
    PreparedControlInstall, parse_created_type_def, prepare_control_install_from_input,
    prepare_control_update_from_input,
  },
  err_table::{PG_ERR_TABLE, PgDiag, PgErrorDef, Severity, lookup_condition},
  error::{AbiError, Result},
  error_shim::{
    has_pending_error, reset_pending_error, reset_pending_error_for_db,
    reset_pending_error_for_scope, take_pending_error,
  },
  fmgr::{
    deregister_db_fn_li, deregister_scope_fn_li, fmgr_arg_type, fn_oid_cnt, free_oid_cnt,
    next_fn_oid,
  },
  guc::{
    clear_db_guc, clear_scope_guc, get_abi_guc, get_abi_guc_in, guc_scope_cnt,
    set_guc_max_scope_cnt,
  },
  lib_cache::{clear_db_runtime, clear_scope_runtime},
  loader::ensure_abi_symbol_link,
  memctx::{MemStat, clear_db_mem, clear_scope_mem, mem_stat},
  oid_map::{Oid, OidMap},
  scope::{AbiScope, AbiScopeGuard},
  spi_shim::{datum_to_spi_text, spi_col_type},
  spi_status::spi_status_code,
};

/// Specification for loading a native PostgreSQL V1 C symbol.
#[derive(Debug, Clone)]
pub struct CFuncSpec<'a> {
  /// Target SQL function name.
  pub sql_name: &'a str,
  /// Module path (`$libdir/foo` or `.so` path).
  pub mod_spec: &'a str,
  /// C exported link symbol (`Pg_finfo_<sym>` / `<sym>`).
  pub link_symbol: &'a str,
  /// Positional SQL argument types.
  pub arg_ty_li: Vec<SqlType>,
  /// Return SQL type.
  pub ret_ty: SqlType,
  /// PostgreSQL `STRICT` semantics.
  pub strict: bool,
  /// Set-returning (`RETURNS SETOF`).
  pub returns_set: bool,
  /// Volatility tag.
  pub volatility: PluginVolatility,
  /// `(org, database)` scope installed around every C ABI invocation of this function.
  pub scope: AbiScope,
}

/// Whether this build compiled the mirrored upstream PostgreSQL 19 `contrib` modules.
///
/// Integration tests use it to distinguish "no PG 19 headers on this host, upstream suite
/// intentionally skipped" from "upstream build active, every expected `.so` must load".
pub const UPSTREAM_EXT_BUILD: bool = option_env!("PG_ABI_UPSTREAM_EXT").is_some();

/// Build-relative directory (inside the Cargo profile `build` directory) of the local
/// C ABI fixture compiled by this build, or `None` when no fixture was produced.
pub const FIXTURE_REL_DIR: Option<&str> = option_env!("PG_ABI_FIXTURE_REL");

/// Build-relative directory of the upstream PostgreSQL 19 `contrib` artifacts compiled by
/// this build, or `None` when the upstream suite was skipped.
pub const UPSTREAM_REL_DIR: Option<&str> = option_env!("PG_ABI_UPSTREAM_REL");

/// Upstream `contrib` modules the build script must produce when the build is active.
pub const UPSTREAM_EXT_NAME_LI: &[&str] = &[
  "ltree",
  "citext",
  "isn",
  "earthdistance",
  "uuid-ossp",
  "btree_gin",
  "pg_stat_statements",
];

/// Single-core PostgreSQL C-ABI extension host managing `.control` discovery, `.so` handles, and V1 dispatch.
pub struct PgAbiHost {
  control_dir_li: Vec<PathBuf>,
  lib_dir_li: Vec<PathBuf>,
  pub(crate) lib_map: HashMap<PathBuf, LibCacheEntry>,
  pub(crate) lib_order: LibOrder,
  pub(crate) access_tick: u64,
  pub(crate) max_lib_cnt: usize,
}

impl Default for PgAbiHost {
  fn default() -> Self {
    Self::new()
  }
}

impl PgAbiHost {
  /// Initializes the ABI host from the explicit `$ANYDB_EXT_DIR` search path.
  ///
  /// Every search directory is configured explicitly, either through the
  /// environment or [`Self::add_search_dir`]; the host never probes a host
  /// PostgreSQL installation behind the deployment's back.
  #[must_use]
  pub fn new() -> Self {
    ensure_abi_symbol_link();
    let mut control_dir_li = Vec::new();
    let mut lib_dir_li = Vec::new();
    if let Ok(custom) = var("ANYDB_EXT_DIR") {
      for part in custom.split(':').filter(|s| !s.is_empty()) {
        let p = PathBuf::from(part);
        control_dir_li.push(p.clone());
        lib_dir_li.push(p);
      }
    }
    Self {
      control_dir_li,
      lib_dir_li,
      lib_map: HashMap::new(),
      lib_order: LibOrder::default(),
      access_tick: 0,
      max_lib_cnt: DEFAULT_MAX_LIB_CNT,
    }
  }

  /// Registers an additional filesystem search directory for `.control`, `.sql`, and `.so` files.
  ///
  /// Explicit caller directories take precedence over environment-provided search roots, so a
  /// test or deployment can load its own build of an extension when several roots are visible.
  pub fn add_search_dir(&mut self, dir: impl Into<PathBuf>) {
    let path = dir.into();
    if !self.control_dir_li.contains(&path) {
      self.control_dir_li.insert(0, path.clone());
    }
    if !self.lib_dir_li.contains(&path) {
      self.lib_dir_li.insert(0, path);
    }
  }

  /// Discovers all `.control` manifests currently visible on configured search directories,
  /// failing closed on unreadable or malformed `.control` files.
  pub fn try_available_control_li(&self) -> Result<Vec<PgControl>> {
    PgControl::discover_li(&self.control_dir_li)
  }

  /// Locates a single `.control` manifest by extension name.
  pub fn find_control(&self, name: &str) -> Result<Option<PgControl>> {
    PgControl::find(name, &self.control_dir_li)
  }

  /// Updates the C variable behind an ABI-managed GUC when it exists.
  ///
  /// Session-visible state lives in the caller's scoped registry; this only
  /// mirrors the value into the extension's own storage for the active scope.
  pub fn update_guc(&self, name: &str, value: &str) -> Result<bool> {
    let _exclusive = AbiExclusiveGuard::enter();
    set_abi_guc(name, value).map_err(AbiError::from)
  }

  /// Updates an ABI-managed GUC inside an explicit `scope` and syncs the C variable.
  pub fn update_guc_in(&self, scope: PluginScope, name: &str, value: &str) -> Result<bool> {
    let _exclusive = AbiExclusiveGuard::enter();
    set_abi_guc_in(scope, name, value).map_err(AbiError::from)
  }

  /// Resolves an extension shared library path (`$libdir/foo`, relative name, or explicit `.so`).
  ///
  /// Absolute paths and any `..` component are rejected so a `.control` file cannot escape the
  /// configured library directories. The same probe backs `.sql` script substitution.
  pub fn resolve_so_path(&self, mod_spec: &str) -> Result<PathBuf> {
    resolve_module_so(mod_spec, &self.lib_dir_li)?.ok_or_else(|| {
      AbiError::DynamicLoad(format!(
        "could not access file \"{mod_spec}\": No such file or directory"
      ))
    })
  }

  /// Opens or returns a cached handle to `mod_spec`, registering all its custom GUCs in `registry`.
  pub fn open_library(
    &mut self,
    mod_spec: &str,
    registry: &mut PluginRegistry,
  ) -> Result<Rc<SharedLib>> {
    let path = self.resolve_so_path(mod_spec)?;
    let scope = registry.active_scope();
    let seq = self.next_lib_seq();
    if let Some(cached) = self.lib_map.get_mut(&path).map(|entry| {
      entry.last_used = seq;
      entry.scope_set.insert(scope);
      Rc::clone(&entry.lib)
    }) {
      self.record_lib_use(&path, seq);
      sync_library_guc_to_registry(&path, registry);
      return Ok(cached);
    }
    self.evict_excess_lib_li(self.max_lib_cnt.saturating_sub(1));
    let lib = Rc::new(SharedLib::open_verified(&path, &self.lib_dir_li)?);
    sync_opened_library_guc_to_registry(&path, registry);
    let mut scope_set = HashSet::new();
    scope_set.insert(scope);
    self.lib_map.insert(
      path.clone(),
      LibCacheEntry {
        lib: Rc::clone(&lib),
        scope_set,
        last_used: seq,
      },
    );
    self.record_lib_use(&path, seq);
    Ok(lib)
  }

  /// Loads a native PG V1 C function (scalar or SRF) and returns a ready [`PluginFuncDef`].
  pub fn load_c_func(
    &mut self,
    spec: CFuncSpec<'_>,
    registry: &mut PluginRegistry,
  ) -> Result<PluginFuncDef> {
    let lib = self.open_library(spec.mod_spec, registry)?;
    if let Some(entry) = self.lib_map.get_mut(lib.path()) {
      entry.scope_set.insert(spec.scope.plugin);
    }
    let fn_ptr = lib.resolve_v1_fn(spec.link_symbol)?;
    let fn_oid = alloc_fn_oid();
    register_oid_v1_fn_for_scope(fn_oid, fn_ptr, lib.path(), spec.scope.plugin);

    let arg_ty_for_call = spec.arg_ty_li.clone();
    let ret_ty = spec.ret_ty;
    let strict = spec.strict;
    let scope = spec.scope;
    let lib_keepalive = Rc::clone(&lib);
    let oid_guard = FnOidGuard { oid: fn_oid };

    let handler = if spec.returns_set {
      let out_ty_li = vec![ret_ty];
      PluginFuncHandler::SetReturning(Rc::new(move |arg_li, host, out| {
        let _keepalive = &lib_keepalive;
        let _oid_guard = &oid_guard;
        let _scope = scope.enter();
        apply_host_guc(host)?;
        run_with_host(host, || {
          invoke_v1_srf(
            fn_ptr,
            arg_li,
            &arg_ty_for_call,
            (ret_ty, &out_ty_li),
            strict,
            out,
          )
          .map_err(PluginErr::from)
        })
      }))
    } else {
      PluginFuncHandler::Scalar(Rc::new(move |arg_li, host| {
        let _keepalive = &lib_keepalive;
        let _oid_guard = &oid_guard;
        let _scope = scope.enter();
        apply_host_guc(host)?;
        run_with_host(host, || {
          invoke_v1_scalar(fn_ptr, arg_li, &arg_ty_for_call, ret_ty, strict)
            .map_err(PluginErr::from)
        })
      }))
    };

    Ok(PluginFuncDef::new(
      SpiPluginFuncDef {
        name: Cow::Owned(ascii_lower(spec.sql_name).into_owned()),
        arg_ty_li: Cow::Owned(spec.arg_ty_li),
        ret_ty,
        out_col_li: Cow::Borrowed(&[]),
        variadic: false,
        strict,
        volatility: spec.volatility,
        returns_set: spec.returns_set,
      },
      handler,
    ))
  }

  /// Returns cloned `(control_dir_li, lib_dir_li)` search roots for off-thread control parsing.
  #[must_use]
  pub fn search_dir_pair(&self) -> (Vec<PathBuf>, Vec<PathBuf>) {
    (self.control_dir_li.clone(), self.lib_dir_li.clone())
  }
}

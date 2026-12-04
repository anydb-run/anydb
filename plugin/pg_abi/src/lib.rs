//! PostgreSQL 19 C-ABI dynamic extension host (`fmgr` V1, `palloc`, `ereport`, `SPI`, `.control`/`.sql`).

pub mod abi_types;
pub mod array;
pub mod control;
pub mod error;
pub mod error_shim;
pub mod fmgr;
pub mod guc;
pub mod loader;
pub mod memctx;
pub mod script;
pub mod spi_shim;
pub mod srf;
pub mod stringinfo;
pub mod varlena;

use std::{
  env::{current_exe, var},
  fs::{read_dir, read_to_string},
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_base::SqlType;
use anydb_plugin_spi::{
  InstallExtOpt, InstalledExtension, PluginCallCtx, PluginErr, PluginFuncDef, PluginFuncHandler,
  PluginRegistry, PluginSqlHost, PluginSqlResult, PluginVolatility, Result as SpiResult,
  normalize_ext_name,
};
use ihash::{HashMap, HashMapExt};

pub use crate::loader::ensure_abi_symbols_linked;
use crate::{
  abi_types::PgOid,
  control::PgControl,
  error::{AbiError, Result},
  fmgr::{invoke_v1_scalar, register_oid_v1_fn},
  guc::{set_abi_guc, sync_gucs_to_registry},
  loader::PgSharedLib,
  script::{find_upgrade_chain, load_install_script, prepare_script_stmt_li},
  spi_shim::SpiHostGuard,
  srf::invoke_v1_srf,
};

/// Parsed `.control` metadata and SQL installation statements ready for async execution.
#[derive(Debug, Clone)]
pub struct PreparedControlInstall {
  /// Normalized extension name.
  pub name: String,
  /// Resolved target schema name.
  pub schema: String,
  /// Resolved extension version.
  pub version: String,
  /// Whether schema relocation is permitted.
  pub relocatable: bool,
  /// Extension comment.
  pub comment: String,
  /// Prerequisite extension names.
  pub requires: Vec<String>,
  /// Parsed SQL statements to execute in order.
  pub stmt_li: Vec<String>,
}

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
}

/// Request parameters for installing a `.control` + `.sql` extension.
#[derive(Debug, Clone, Copy, Default)]
pub struct ControlInstallReq<'a> {
  /// Extension name.
  pub name: &'a str,
  /// Optional target schema.
  pub schema: Option<&'a str>,
  /// Optional version override.
  pub version: Option<&'a str>,
  /// Recursively install missing prerequisites.
  pub cascade: bool,
}

/// Name of the C `.so` fixture compiled by `build.rs` for integration testing.
const FIXTURE_SO_NAME: &str = "c_ext_fixture.so";

/// Single-core PostgreSQL C-ABI extension host managing `.control` discovery, `.so` handles, and V1 dispatch.
pub struct PgAbiHost {
  control_dir_li: Vec<PathBuf>,
  lib_dir_li: Vec<PathBuf>,
  lib_map: HashMap<PathBuf, Rc<PgSharedLib>>,
  next_fn_oid: PgOid,
}

impl Default for PgAbiHost {
  fn default() -> Self {
    Self::new()
  }
}

impl PgAbiHost {
  /// Resolves the C `.so` fixture compiled by the crate build script.
  ///
  /// `OUT_DIR` is absolute and becomes stale when a shared `target` directory
  /// is reused from another worktree, so the fixture is looked up below the
  /// running test executable's own target profile.
  #[doc(hidden)]
  #[must_use]
  pub fn fixture_so_path() -> Option<PathBuf> {
    option_env!("PG_ABI_TEST_FIXTURE")?;
    let exe = current_exe().ok()?;
    exe.ancestors().skip(1).find_map(|anc| {
      let pkg_build_dir = anc.join("build").join("anydb_pg_abi");
      read_dir(pkg_build_dir)
        .ok()?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path().join("out").join(FIXTURE_SO_NAME))
        .find(|path| path.is_file())
    })
  }

  /// Initializes the ABI host with standard `$ANYDB_EXT_DIR` and PostgreSQL system directories.
  #[must_use]
  pub fn new() -> Self {
    ensure_abi_symbols_linked();
    let mut control_dir_li = Vec::new();
    let mut lib_dir_li = Vec::new();
    if let Ok(custom) = var("ANYDB_EXT_DIR") {
      for part in custom.split(':').filter(|s| !s.is_empty()) {
        let p = PathBuf::from(part);
        control_dir_li.push(p.clone());
        lib_dir_li.push(p);
      }
    }
    for candidate in [
      "/usr/share/postgresql/19/extension",
      "/usr/share/postgresql/18/extension",
      "/usr/share/postgresql/17/extension",
      "/usr/share/postgresql/16/extension",
      "/usr/local/pgsql/share/extension",
    ] {
      let p = PathBuf::from(candidate);
      if p.is_dir() {
        control_dir_li.push(p);
      }
    }
    for candidate in [
      "/usr/lib/postgresql/19/lib",
      "/usr/lib/postgresql/18/lib",
      "/usr/lib/postgresql/17/lib",
      "/usr/lib/postgresql/16/lib",
      "/usr/local/pgsql/lib",
    ] {
      let p = PathBuf::from(candidate);
      if p.is_dir() {
        lib_dir_li.push(p);
      }
    }
    Self {
      control_dir_li,
      lib_dir_li,
      lib_map: HashMap::new(),
      next_fn_oid: 50_000,
    }
  }

  /// Registers an additional filesystem search directory for `.control`, `.sql`, and `.so` files.
  pub fn add_search_dir(&mut self, dir: impl Into<PathBuf>) {
    let path = dir.into();
    if !self.control_dir_li.contains(&path) {
      self.control_dir_li.push(path.clone());
    }
    if !self.lib_dir_li.contains(&path) {
      self.lib_dir_li.push(path);
    }
  }

  /// Discovers all `.control` manifests currently visible on configured search directories.
  #[must_use]
  pub fn available_control_li(&self) -> Vec<PgControl> {
    PgControl::discover_li(&self.control_dir_li)
  }

  /// Locates a single `.control` manifest by extension name.
  pub fn find_control(&self, name: &str) -> Result<Option<PgControl>> {
    PgControl::find(name, &self.control_dir_li)
  }

  /// Synchronizes any `DefineCustom*Variable` GUCs from loaded C modules into `registry`, returning
  /// `true` if `name` matched an ABI-managed GUC when updating via SQL `SET`.
  pub fn update_guc(&self, name: &str, value: &str, registry: &mut PluginRegistry) -> bool {
    let updated = set_abi_guc(name, value);
    if updated {
      sync_gucs_to_registry(registry);
    }
    updated
  }

  /// Resolves an extension shared library path (`$libdir/foo`, relative name, or explicit `.so`).
  pub fn resolve_so_path(&self, mod_spec: &str) -> Result<PathBuf> {
    let trimmed = mod_spec.trim();
    let candidate = Path::new(trimmed);
    if candidate.is_file() {
      return Ok(candidate.to_path_buf());
    }
    let stem = trimmed.strip_prefix("$libdir/").unwrap_or(trimmed);
    for dir in &self.lib_dir_li {
      for file_name in [
        stem.to_owned(),
        format!("{stem}.so"),
        format!("lib{stem}.so"),
      ] {
        let p = dir.join(file_name);
        if p.is_file() {
          return Ok(p);
        }
      }
    }
    Err(AbiError::DynamicLoad(format!(
      "could not access file \"{mod_spec}\": No such file or directory"
    )))
  }

  /// Opens or returns a cached handle to `mod_spec`, registering all its custom GUCs in `registry`.
  pub fn open_library(
    &mut self,
    mod_spec: &str,
    registry: &mut PluginRegistry,
  ) -> Result<Rc<PgSharedLib>> {
    let path = self.resolve_so_path(mod_spec)?;
    if let Some(cached) = self.lib_map.get(&path) {
      return Ok(Rc::clone(cached));
    }
    let lib = Rc::new(PgSharedLib::open(&path)?);
    sync_gucs_to_registry(registry);
    self.lib_map.insert(path, Rc::clone(&lib));
    Ok(lib)
  }

  /// Loads a native PG V1 C function (scalar or SRF) and returns a ready [`PluginFuncDef`].
  pub fn load_c_func(
    &mut self,
    spec: CFuncSpec<'_>,
    registry: &mut PluginRegistry,
  ) -> Result<PluginFuncDef> {
    let lib = self.open_library(spec.mod_spec, registry)?;
    let fn_ptr = lib.resolve_v1_fn(spec.link_symbol)?;
    let fn_oid = self.next_fn_oid;
    self.next_fn_oid = self.next_fn_oid.saturating_add(1);
    register_oid_v1_fn(fn_oid, fn_ptr);

    let arg_ty_for_call = spec.arg_ty_li.clone();
    let ret_ty = spec.ret_ty;
    let strict = spec.strict;
    let lib_keepalive = Rc::clone(&lib);

    let handler = if spec.returns_set {
      let out_ty_li = vec![ret_ty];
      PluginFuncHandler::SetReturning(Rc::new(move |arg_li, ctx| {
        let _keepalive = &lib_keepalive;
        run_with_ctx(ctx, || {
          invoke_v1_srf(fn_ptr, arg_li, &arg_ty_for_call, ret_ty, &out_ty_li, strict)
            .map_err(PluginErr::from)
        })
      }))
    } else {
      PluginFuncHandler::Scalar(Rc::new(move |arg_li, ctx| {
        let _keepalive = &lib_keepalive;
        run_with_ctx(ctx, || {
          invoke_v1_scalar(fn_ptr, arg_li, &arg_ty_for_call, ret_ty, strict)
            .map_err(PluginErr::from)
        })
      }))
    };

    Ok(PluginFuncDef {
      name: spec.sql_name.to_ascii_lowercase(),
      arg_ty_li: spec.arg_ty_li,
      ret_ty,
      out_col_li: Vec::new(),
      variadic: false,
      strict,
      returns_set: spec.returns_set,
      volatility: spec.volatility,
      handler,
    })
  }

  /// Parses `.control` and installation `--ver.sql` statements without holding mutable borrows during execution.
  pub fn prepare_control_install(
    &self,
    req: ControlInstallReq<'_>,
  ) -> Result<PreparedControlInstall> {
    let ctrl = self.find_control(req.name)?.ok_or_else(|| {
      AbiError::ControlParse(format!("extension \"{}\" is not available", req.name))
    })?;
    let schema = req
      .schema
      .map(str::to_owned)
      .or_else(|| ctrl.schema.clone())
      .unwrap_or_else(|| String::from("public"));
    let (version, stmt_li) = load_install_script(&ctrl, req.version, &schema, &self.lib_dir_li)?;
    Ok(PreparedControlInstall {
      name: normalize_ext_name(&ctrl.name),
      schema,
      version,
      relocatable: ctrl.relocatable,
      comment: ctrl.comment,
      requires: ctrl.requires,
      stmt_li,
    })
  }

  /// Prepares upgrade script statements (`ALTER EXTENSION name UPDATE [TO ver]`).
  pub fn prepare_control_update(
    &self,
    name: &str,
    from_ver: &str,
    to_ver: Option<&str>,
    target_schema: &str,
  ) -> Result<(String, Vec<String>)> {
    let ctrl = self.find_control(name)?.ok_or_else(|| {
      AbiError::ControlParse(format!("extension \"{name}\" control file not found"))
    })?;
    let dest = to_ver.unwrap_or(&ctrl.default_version);
    let chain = find_upgrade_chain(&ctrl.script_dir(), &ctrl.name, Some(from_ver), dest)?;
    let mut stmt_li = Vec::new();
    for step_path in chain {
      let raw = read_to_string(&step_path)?;
      stmt_li.extend(prepare_script_stmt_li(
        &raw,
        &ctrl,
        target_schema,
        &self.lib_dir_li,
      ));
    }
    Ok((dest.to_owned(), stmt_li))
  }

  /// Installs a `.control` + `--ver.sql` native extension by running its SQL installation statements
  /// through `sql_host` and recording it in `registry`.
  pub fn install_control_extension(
    &mut self,
    req: ControlInstallReq<'_>,
    sql_host: &mut dyn PluginSqlHost,
    registry: &mut PluginRegistry,
  ) -> Result<InstalledExtension> {
    let prepared = self.prepare_control_install(req)?;
    for dep in &prepared.requires {
      if !registry.is_installed(dep) {
        if req.cascade {
          if registry.has_builtin(dep) {
            registry
              .install_builtin_with_host(
                dep,
                InstallExtOpt {
                  schema: Some(&prepared.schema),
                  version: None,
                  if_not_exists: true,
                  cascade: true,
                },
                Some(sql_host),
              )
              .map_err(AbiError::from)?;
          } else {
            self.install_control_extension(
              ControlInstallReq {
                name: dep,
                schema: Some(&prepared.schema),
                version: None,
                cascade: true,
              },
              sql_host,
              registry,
            )?;
          }
        } else {
          return Err(AbiError::ControlParse(format!(
            "required extension \"{dep}\" is not installed"
          )));
        }
      }
    }

    let before_funcs: Vec<String> = registry.all_func_li().into_iter().map(|f| f.name).collect();

    for stmt in prepared.stmt_li {
      sql_host.exec_sql(&stmt, false, 0).map_err(AbiError::from)?;
    }

    let mut new_funcs = Vec::new();
    for f in registry.all_func_li() {
      if !before_funcs.contains(&f.name) && !new_funcs.contains(&f.name) {
        new_funcs.push(f.name);
      }
    }

    let ext = InstalledExtension {
      oid: 0,
      name: prepared.name,
      schema: prepared.schema,
      version: prepared.version,
      relocatable: prepared.relocatable,
      comment: prepared.comment,
      from_native_abi: true,
      func_name_li: new_funcs,
      type_name_li: Vec::new(),
      op_key_li: Vec::new(),
    };
    let oid = registry.record_installed(ext.clone());
    Ok(InstalledExtension { oid, ..ext })
  }

  /// Runs an extension upgrade script chain (`ALTER EXTENSION name UPDATE [TO ver]`).
  pub fn update_control_extension(
    &mut self,
    name: &str,
    from_ver: &str,
    to_ver: Option<&str>,
    target_schema: &str,
    sql_host: &mut dyn PluginSqlHost,
  ) -> Result<String> {
    let (dest, stmt_li) = self.prepare_control_update(name, from_ver, to_ver, target_schema)?;
    for stmt in stmt_li {
      sql_host.exec_sql(&stmt, false, 0).map_err(AbiError::from)?;
    }
    Ok(dest)
  }
}

struct CtxSqlAdapter<'a> {
  ctx: &'a mut dyn PluginCallCtx,
}

impl PluginSqlHost for CtxSqlAdapter<'_> {
  fn exec_sql(&mut self, sql: &str, read_only: bool, max_rows: u64) -> SpiResult<PluginSqlResult> {
    self.ctx.exec_sql(sql, read_only, max_rows)
  }

  fn get_guc(&self, name: &str) -> Option<String> {
    self.ctx.get_guc(name)
  }

  fn set_guc(&mut self, name: &str, value: &str) -> SpiResult<()> {
    self.ctx.set_guc(name, value)
  }
}

fn run_with_ctx<T>(ctx: &mut dyn PluginCallCtx, f: impl FnOnce() -> SpiResult<T>) -> SpiResult<T> {
  let mut adapter = CtxSqlAdapter { ctx };
  let mut trait_obj: &mut dyn PluginSqlHost = &mut adapter;
  let _guard = SpiHostGuard::enter(&mut trait_obj);
  f()
}

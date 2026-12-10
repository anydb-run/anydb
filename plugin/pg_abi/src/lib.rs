//! PostgreSQL 19 C-ABI dynamic extension host (`fmgr` V1, `palloc`, `ereport`, `SPI`, `.control`/`.sql`).

pub(crate) mod abi_type;
pub(crate) mod array;
pub(crate) mod btree_cmp;
pub(crate) mod control;
pub(crate) mod cryptohash;
pub mod error;
pub(crate) mod error_shim;
pub mod ffi;
pub(crate) mod fmgr;
pub(crate) mod guc;
pub(crate) mod hash;
pub(crate) mod loader;
pub(crate) mod memctx;
pub(crate) mod misc;
pub mod scope;
pub(crate) mod script;
pub(crate) mod spi_shim;
pub(crate) mod srf;
pub(crate) mod stringinfo;
#[doc(hidden)]
pub mod test_support;
pub(crate) mod text_abi;
pub(crate) mod varlena;

use std::{
  borrow::Cow,
  env::{current_exe, var},
  fs::{read_dir, read_to_string},
  path::PathBuf,
  rc::Rc,
};

use anydb_base::SqlType;
use anydb_plugin_spi::{
  FuncSig, InstallExtOpt, InstalledExtension, PluginErr, PluginFuncDef, PluginFuncHandler,
  PluginHost, PluginRegistry, PluginTypeDef, PluginVolatility, Result as SpiResult, ascii_lower,
  normalize_ext_name,
};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

#[doc(hidden)]
pub use crate::abi_type::{FunctionCallInfoBaseData, NullableDatum};
#[doc(hidden)]
pub use crate::loader::PgSharedLib;
use crate::{
  control::PgControl,
  fmgr::{alloc_fn_oid, invoke_v1_scalar, register_oid_v1_fn_for_lib},
  guc::{
    apply_host_guc, set_abi_guc, sync_library_guc_to_registry, sync_opened_library_guc_to_registry,
  },
  loader::PgSharedLib as SharedLib,
  script::{find_upgrade_chain, load_install_script, prepare_script_stmt_li},
  spi_shim::SpiHostGuard,
  srf::context::invoke_v1_srf,
};
pub use crate::{
  error::{AbiError, Result},
  loader::ensure_abi_symbol_link,
  misc::{clear_interrupt, interrupt_pending, request_interrupt},
  scope::{AbiScope, AbiScopeGuard},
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
  pub require_li: Vec<String>,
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
  /// `(tenant, database)` scope installed around every C ABI invocation of this function.
  pub scope: AbiScope,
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

/// Whether this build compiled the mirrored upstream PostgreSQL 19 `contrib` modules.
///
/// Integration tests use it to distinguish "no PG 19 headers on this host, upstream suite
/// intentionally skipped" from "upstream build active, every expected `.so` must load".
pub const UPSTREAM_EXT_BUILD: bool = option_env!("PG_ABI_UPSTREAM_EXT").is_some();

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
  lib_map: HashMap<PathBuf, Rc<SharedLib>>,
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
    if let Some(dir) = option_env!("PG_ABI_FIXTURE_DIR") {
      let path = PathBuf::from(dir).join(FIXTURE_SO_NAME);
      if path.is_file() {
        return Some(path);
      }
    }
    build_artifact_path(FIXTURE_SO_NAME, false)
  }

  /// Resolves the directory holding upstream PostgreSQL 19 `contrib` `.so` files and
  /// their `.control` / versioned `.sql` assets compiled by the crate build script.
  ///
  /// Returns `None` when no PostgreSQL 19 server headers were available at build time,
  /// in which case the live upstream tests skip themselves.
  #[doc(hidden)]
  #[must_use]
  pub fn upstream_ext_dir() -> Option<PathBuf> {
    option_env!("PG_ABI_UPSTREAM_EXT")?;
    // The build script records its own `OUT_DIR/upstream`; prefer it so a cached test
    // binary cannot resolve an older build directory left behind by another worktree.
    if let Some(dir) = option_env!("PG_ABI_UPSTREAM_DIR") {
      let path = PathBuf::from(dir);
      if path.is_dir() {
        return Some(path);
      }
    }
    build_artifact_path("upstream", true)
  }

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

  /// Discovers all `.control` manifests currently visible on configured search directories.
  #[must_use]
  pub fn available_control_li(&self) -> Vec<PgControl> {
    PgControl::discover_li(&self.control_dir_li)
  }

  /// Locates a single `.control` manifest by extension name.
  pub fn find_control(&self, name: &str) -> Result<Option<PgControl>> {
    PgControl::find(name, &self.control_dir_li)
  }

  /// Updates the C variable behind an ABI-managed GUC when it exists.
  ///
  /// Session-visible state lives in the caller's scoped registry; this only
  /// mirrors the value into the extension's own storage.
  pub fn update_guc(&self, name: &str, value: &str) -> bool {
    match set_abi_guc(name, value) {
      Ok(updated) => updated,
      Err(err) => err.raise(),
    }
  }

  /// Resolves an extension shared library path (`$libdir/foo`, relative name, or explicit `.so`).
  ///
  /// Absolute paths and any `..` component are rejected so a `.control` file cannot escape the
  /// configured library directories.
  pub fn resolve_so_path(&self, mod_spec: &str) -> Result<PathBuf> {
    let trimmed = mod_spec.trim();
    if trimmed.is_empty() {
      return Err(AbiError::DynamicLoad(format!(
        "invalid module path \"{mod_spec}\""
      )));
    }
    if trimmed.split(['/', '\\']).any(|part| part == "..") {
      return Err(AbiError::DynamicLoad(format!(
        "module path traversal is not allowed: \"{mod_spec}\""
      )));
    }
    if trimmed.starts_with('/') || trimmed.starts_with('\\') {
      // An absolute module path is only accepted when it stays inside a configured library
      // directory (tests and deployments register their own extension roots).
      let candidate = PathBuf::from(trimmed);
      let allowed =
        self.lib_dir_li.iter().any(|dir| candidate.starts_with(dir)) && candidate.is_file();
      return if allowed {
        Ok(candidate)
      } else {
        Err(AbiError::DynamicLoad(format!(
          "module path is outside the configured library directories: \"{mod_spec}\""
        )))
      };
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
  ) -> Result<Rc<SharedLib>> {
    let path = self.resolve_so_path(mod_spec)?;
    if let Some(cached) = self.lib_map.get(&path) {
      let cached = Rc::clone(cached);
      sync_library_guc_to_registry(&path, registry);
      return Ok(cached);
    }
    let lib = Rc::new(SharedLib::open(&path)?);
    sync_opened_library_guc_to_registry(&path, registry);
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
    let fn_oid = alloc_fn_oid();
    register_oid_v1_fn_for_lib(fn_oid, fn_ptr, lib.path());

    let arg_ty_for_call = spec.arg_ty_li.clone();
    let ret_ty = spec.ret_ty;
    let strict = spec.strict;
    let scope = spec.scope;
    let lib_keepalive = Rc::clone(&lib);

    let handler = if spec.returns_set {
      let out_ty_li = vec![ret_ty];
      PluginFuncHandler::SetReturning(Rc::new(move |arg_li, host| {
        let _keepalive = &lib_keepalive;
        let _scope = scope.enter();
        apply_host_guc(host);
        run_with_host(host, || {
          invoke_v1_srf(fn_ptr, arg_li, &arg_ty_for_call, ret_ty, &out_ty_li, strict)
            .map_err(PluginErr::from)
        })
      }))
    } else {
      PluginFuncHandler::Scalar(Rc::new(move |arg_li, host| {
        let _keepalive = &lib_keepalive;
        apply_host_guc(host);
        run_with_host(host, || {
          invoke_v1_scalar(scope, fn_ptr, arg_li, &arg_ty_for_call, ret_ty, strict)
            .map_err(PluginErr::from)
        })
      }))
    };

    Ok(PluginFuncDef {
      name: Cow::Owned(ascii_lower(spec.sql_name).into_owned()),
      arg_ty_li: Cow::Owned(spec.arg_ty_li),
      ret_ty,
      out_col_li: Cow::Borrowed(&[]),
      variadic: false,
      strict,
      volatility: spec.volatility,
      handler,
    })
  }

  /// Parses `.control` and installation `--ver.sql` statements without holding mutable borrows.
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
    // A non-relocatable extension can only be installed in its declared schema.
    if !ctrl.relocatable
      && let Some(requested) = req.schema
      && ctrl
        .schema
        .as_deref()
        .is_some_and(|declared| declared != requested)
    {
      return Err(AbiError::ControlParse(format!(
        "extension \"{}\" is not relocatable and must use schema \"{}\"",
        req.name,
        ctrl.schema.as_deref().unwrap_or("public")
      )));
    }
    let (version, stmt_li) = load_install_script(&ctrl, req.version, &schema, &self.lib_dir_li)?;
    Ok(PreparedControlInstall {
      name: normalize_ext_name(&ctrl.name),
      schema,
      version,
      relocatable: ctrl.relocatable,
      comment: ctrl.comment,
      require_li: ctrl.requires,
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
  /// through `host` and recording it in `registry`.
  pub fn install_control_extension(
    &mut self,
    req: ControlInstallReq<'_>,
    host: &mut dyn PluginHost,
    registry: &mut PluginRegistry,
  ) -> Result<InstalledExtension> {
    let mut stack = Vec::new();
    self.install_control_extension_inner(req, host, registry, &mut stack)
  }

  /// Recursive install body tracking the prerequisite chain to reject dependency cycles.
  fn install_control_extension_inner(
    &mut self,
    req: ControlInstallReq<'_>,
    host: &mut dyn PluginHost,
    registry: &mut PluginRegistry,
    stack: &mut Vec<String>,
  ) -> Result<InstalledExtension> {
    let key = normalize_ext_name(req.name);
    if stack.iter().any(|name| name == &key) {
      return Err(AbiError::ControlParse(format!(
        "dependency cycle detected while installing \"{key}\": {}",
        stack.join(" -> ")
      )));
    }
    stack.push(key);
    let result = self.install_control_extension_body(req, host, registry, stack);
    stack.pop();
    result
  }

  fn install_control_extension_body(
    &mut self,
    req: ControlInstallReq<'_>,
    host: &mut dyn PluginHost,
    registry: &mut PluginRegistry,
    stack: &mut Vec<String>,
  ) -> Result<InstalledExtension> {
    let prepared = self.prepare_control_install(req)?;
    for dep in &prepared.require_li {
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
                Some(&mut *host),
              )
              .map_err(AbiError::from)?;
          } else {
            self.install_control_extension_inner(
              ControlInstallReq {
                name: dep,
                schema: Some(&prepared.schema),
                version: None,
                cascade: true,
              },
              host,
              registry,
              stack,
            )?;
          }
        } else {
          return Err(AbiError::ControlParse(format!(
            "required extension \"{dep}\" is not installed"
          )));
        }
      }
    }

    let before_set: HashSet<String> = registry
      .all_func_li()
      .into_iter()
      .map(|f| f.name.to_string())
      .collect();
    let type_def_li = parse_created_type_li(&prepared.stmt_li);

    for stmt in prepared.stmt_li {
      host.exec_sql(&stmt, false, 0).map_err(AbiError::from)?;
    }

    for ty in &type_def_li {
      registry.register_type(ty.clone());
    }

    let mut new_func_li = Vec::new();
    let mut new_sig_li = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for f in registry.all_func_li() {
      if !before_set.contains(f.name.as_ref()) && seen.insert(f.name.to_string()) {
        new_func_li.push(f.name.to_string());
        new_sig_li.push(FuncSig {
          name: f.name.to_string(),
          arg_ty_li: f.arg_ty_li.to_vec(),
          variadic: f.variadic,
        });
      }
    }

    let type_name_li = type_def_li.iter().map(|ty| ty.name.to_string()).collect();
    let ext = InstalledExtension {
      oid: 0,
      name: prepared.name,
      schema: prepared.schema,
      version: prepared.version,
      relocatable: prepared.relocatable,
      comment: prepared.comment,
      from_native_abi: true,
      func_name_li: new_func_li,
      func_sig_li: new_sig_li,
      type_name_li,
      op_def_li: Vec::new(),
      guc_name_li: Vec::new(),
      index_am_li: Vec::new(),
      require_li: prepared.require_li,
    };
    let oid = registry.record_installed(ext.clone())?;
    Ok(InstalledExtension { oid, ..ext })
  }

  /// Runs an extension upgrade script chain (`ALTER EXTENSION name UPDATE [TO ver]`).
  pub fn update_control_extension(
    &mut self,
    name: &str,
    from_ver: &str,
    to_ver: Option<&str>,
    target_schema: &str,
    host: &mut dyn PluginHost,
  ) -> Result<String> {
    let (dest, stmt_li) = self.prepare_control_update(name, from_ver, to_ver, target_schema)?;
    for stmt in stmt_li {
      host.exec_sql(&stmt, false, 0).map_err(AbiError::from)?;
    }
    Ok(dest)
  }
}

/// Extracts `CREATE TYPE` declarations from an extension install script so the registry can
/// describe the extension's SQL types (`citext`, `ltree`, `ean13`, ...).
fn parse_created_type_li(stmt_li: &[String]) -> Vec<PluginTypeDef> {
  let mut type_li: Vec<PluginTypeDef> = Vec::new();
  for stmt in stmt_li {
    let Some(def) = parse_created_type_def(stmt) else {
      continue;
    };
    match type_li.iter_mut().find(|prev| prev.name == def.name) {
      // A shell `CREATE TYPE name;` precedes the full definition; keep the richer record.
      Some(existing) if def.input_func.is_some() => *existing = def,
      Some(_) => {}
      None => type_li.push(def),
    }
  }
  type_li
}

/// Parses one `CREATE TYPE name (...)` / shell `CREATE TYPE name;` statement.
///
/// Custom extension types are mapped onto the closest host storage type: `LIKE = int8`
/// becomes [`SqlType::Int8`], every other declaration stays [`SqlType::Text`] (the varlena
/// family used by `ltree`, `citext`, and `hstore`).
#[must_use]
pub fn parse_created_type_def(stmt: &str) -> Option<PluginTypeDef> {
  const PREFIX: &str = "create type ";
  let trimmed = stmt.trim_start();
  let lower = trimmed.to_ascii_lowercase();
  if !lower.starts_with(PREFIX) {
    return None;
  }
  let rest = trimmed.get(PREFIX.len()..)?;
  let rest_lower = lower.get(PREFIX.len()..).unwrap_or_default();
  let name = parse_identifier(rest, 0)?.to_ascii_lowercase();
  if name.is_empty() {
    return None;
  }
  let base_ty = if lower.contains("like = pg_catalog.int8") || lower.contains("like = int8") {
    SqlType::Int8
  } else {
    SqlType::Text
  };
  Some(PluginTypeDef {
    case_insensitive: name == "citext",
    input_func: type_routine_name(rest, rest_lower, "input").map(Cow::Owned),
    output_func: type_routine_name(rest, rest_lower, "output").map(Cow::Owned),
    base_ty,
    name: Cow::Owned(name),
  })
}

/// Reads `KEY = routine` from a `CREATE TYPE (...)` option list with word boundaries.
fn type_routine_name(original: &str, lower: &str, key: &str) -> Option<String> {
  let key_pos = find_word(lower, key)?;
  let after_key = lower.get(key_pos + key.len()..)?;
  let eq_pos = after_key.find('=')?;
  let value_start = key_pos + key.len() + eq_pos + 1;
  let value_offset = original.get(..value_start)?.len();
  // `to_ascii_lowercase` preserves byte offsets, so the original can be sliced at the same point.
  let tail = original.get(value_offset..)?;
  let skip = tail.len() - tail.trim_start().len();
  let ident = parse_identifier(tail, skip)?;
  (!ident.is_empty()).then(|| ident.to_ascii_lowercase())
}

/// Parses an identifier at `offset`, stripping a schema qualifier and double quotes.
fn parse_identifier(text: &str, offset: usize) -> Option<&str> {
  let rest = text.get(offset..)?.trim_start();
  let raw = if let Some(stripped) = rest.strip_prefix('"') {
    &stripped[..stripped.find('"')?]
  } else {
    let end = rest
      .find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_' || ch == '.'))
      .unwrap_or(rest.len());
    &rest[..end]
  };
  Some(raw.rsplit('.').next().unwrap_or(raw))
}

/// Finds a standalone SQL keyword/identifier `word` in `haystack`.
fn find_word(haystack: &str, word: &str) -> Option<usize> {
  let bytes = haystack.as_bytes();
  let mut from = 0usize;
  while let Some(rel) = haystack.get(from..)?.find(word) {
    let start = from + rel;
    let before_ok = start == 0
      || !bytes
        .get(start - 1)
        .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_');
    let after = start + word.len();
    let after_ok = after >= bytes.len()
      || !bytes
        .get(after)
        .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_');
    if before_ok && after_ok {
      return Some(start);
    }
    from = start + word.len();
  }
  None
}

/// Resolves a build-script artifact below the running test executable's target profile.
fn build_artifact_path(name: &str, want_dir: bool) -> Option<PathBuf> {
  let exe = current_exe().ok()?;
  let matches = |path: &PathBuf| {
    if want_dir {
      path.is_dir()
    } else {
      path.is_file()
    }
  };
  exe.ancestors().skip(1).find_map(|anc| {
    let build_root = anc.join("build");
    read_dir(build_root)
      .ok()?
      .filter_map(|entry| entry.ok())
      .filter(|entry| {
        entry.file_name().to_str().is_some_and(|pkg| {
          // Cargo layouts differ between releases:
          //   build/anydb_pg_abi-<hash>/out  and  build/anydb_pg_abi/<hash>/out
          pkg == "anydb_pg_abi" || pkg.starts_with("anydb_pg_abi-")
        })
      })
      .find_map(|entry| {
        let direct = entry.path().join("out").join(name);
        if matches(&direct) {
          return Some(direct);
        }
        read_dir(entry.path()).ok()?.flatten().find_map(|hash| {
          let path = hash.path().join("out").join(name);
          matches(&path).then_some(path)
        })
      })
  })
}

/// Installs `host` as the active SPI backend while `f` runs, then restores the outer state.
fn run_with_host<T>(host: &mut dyn PluginHost, f: impl FnOnce() -> SpiResult<T>) -> SpiResult<T> {
  let mut slot: &mut dyn PluginHost = host;
  let _guard = SpiHostGuard::enter(&mut slot);
  f()
}

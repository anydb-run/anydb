//! Pure zero-cycle extension Service Provider Interface (`SPI`) for `anydb`.
//!
//! Both feature-gated Rust plugins (`plugin/trgm`, `plugin/crypto`, ...) and the
//! PostgreSQL 19 native C-ABI dynamic loader (`plugin/pg_abi`) implement the
//! traits in this crate, while `sql/plan`, `sql/exec` and `app/embed` consume
//! the single-core [`PluginRegistry`] without cyclic dependencies.

use core::{fmt, result::Result as StdResult};
use std::{path::PathBuf, rc::Rc};

use anydb_base::{
  OwnedDatum, SQLSTATE_DATA_EXCEPTION, SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_UNDEFINED_OBJECT, SqlDiag, SqlType,
};
use ihash::{HashMap, HashMapExt};

/// Boxed error payload keeping plugin `Result` values pointer-sized on hot paths.
pub type PluginErr = Box<SqlDiag>;

/// Result type returned by plugin helpers.
pub type Result<T> = StdResult<T, PluginErr>;

/// Constructs a boxed [`SqlDiag`] for plugin return paths.
#[inline]
pub fn plugin_err(sqlstate: &'static str, message: impl Into<String>) -> PluginErr {
  let message: String = message.into();
  Box::new(SqlDiag::new(sqlstate, message))
}

/// Execution volatility matching PostgreSQL `pg_proc.provolatile`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PluginVolatility {
  /// Always produces the same output for identical inputs.
  #[default]
  Immutable,
  /// Stable within a single table scan / statement.
  Stable,
  /// Side-effecting or time/random-dependent within one statement.
  Volatile,
}

impl PluginVolatility {
  /// Single-character tag stored in `pg_proc.provolatile`.
  #[inline]
  pub const fn as_char(self) -> char {
    match self {
      Self::Immutable => 'i',
      Self::Stable => 's',
      Self::Volatile => 'v',
    }
  }
}

/// Extension metadata mirroring a PostgreSQL `.control` manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginManifest {
  /// Canonical PostgreSQL extension name (`pg_extension.extname`).
  pub name: String,
  /// Default installed version when `VERSION` is omitted.
  pub default_version: String,
  /// Human-readable description shown in `pg_available_extensions`.
  pub comment: String,
  /// Whether objects may move across schemas via `ALTER EXTENSION ... SET SCHEMA`.
  pub relocatable: bool,
  /// Whether superuser privilege is required unless marked trusted.
  pub superuser: bool,
  /// Default target schema when `SCHEMA` is omitted in `CREATE EXTENSION`.
  pub schema: Option<String>,
  /// Required prerequisite extension names installed automatically under `CASCADE`.
  pub requires: Vec<String>,
  /// Shared library pathname for C/pgrx extensions (`$libdir/...`).
  pub module_pathname: Option<String>,
  /// Cargo feature flag providing this built-in plugin when statically linked.
  pub feature_name: Option<&'static str>,
}

impl PluginManifest {
  /// Builds a minimal relocatable extension manifest suitable for custom Rust plugins.
  pub fn simple(
    name: impl Into<String>,
    default_version: impl Into<String>,
    comment: impl Into<String>,
  ) -> Self {
    Self {
      name: name.into(),
      default_version: default_version.into(),
      comment: comment.into(),
      relocatable: true,
      superuser: false,
      schema: None,
      requires: Vec::new(),
      module_pathname: None,
      feature_name: None,
    }
  }
}

/// Operator metadata exported by an extension (`CREATE OPERATOR`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginOpDef {
  /// SQL operator token such as `%`, `<->`, `@>`, `?`, or `->`.
  pub symbol: String,
  /// Left operand type, or `None` for prefix unary operators.
  pub left_ty: Option<SqlType>,
  /// Right operand type.
  pub right_ty: SqlType,
  /// Operator return type.
  pub ret_ty: SqlType,
  /// Canonical lower-case plugin function backing this operator.
  pub func_name: String,
}

/// Custom or domain-like SQL type exported by an extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginTypeDef {
  /// Canonical lower-case SQL type name (e.g. `citext`, `hstore`).
  pub name: String,
  /// Underlying physical storage/execution type used inside `anydb`.
  pub base_ty: SqlType,
  /// Whether equality and ordering comparisons ignore ASCII case.
  pub case_insensitive: bool,
  /// Optional text input routine (`CREATE TYPE ... (INPUT = ...)`).
  pub input_func: Option<String>,
  /// Optional text output routine (`CREATE TYPE ... (OUTPUT = ...)`).
  pub output_func: Option<String>,
}

/// Custom GUC configuration variable registered by an extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginGucDef {
  /// Qualified name such as `pg_trgm.similarity_threshold`.
  pub name: String,
  /// Initial text representation.
  pub default_val: String,
  /// Short description.
  pub short_desc: String,
}

/// Custom index access method / operator class exported by an extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginIndexAmDef {
  /// Access method name (e.g. `hnsw`, `gin`, `gist`).
  pub name: String,
  /// Operator class names registered for this access method.
  pub opclass_li: Vec<String>,
}

/// Result row yielded by [`PluginSqlHost::exec_sql`].
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PluginSqlRow {
  /// Column values in select-list order.
  pub value_li: Vec<OwnedDatum>,
}

/// Result set returned by internal SQL execution via SPI.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PluginSqlResult {
  /// Column names.
  pub col_name_li: Vec<String>,
  /// Column SQL types.
  pub col_ty_li: Vec<SqlType>,
  /// Rows returned (empty for DDL/DML without `RETURNING`).
  pub row_li: Vec<PluginSqlRow>,
  /// Command row count reported via `SPI_processed`.
  pub affected_rows: u64,
}

/// Engine callback exposed to extensions and install scripts during `CREATE EXTENSION` / `SPI_execute`.
pub trait PluginSqlHost {
  /// Executes an internal SQL statement under active transaction & catalog context.
  fn exec_sql(&mut self, sql: &str, read_only: bool, max_rows: u64) -> Result<PluginSqlResult>;

  /// Reads a session GUC setting if defined.
  fn get_guc(&self, name: &str) -> Option<String>;

  /// Writes a session GUC setting.
  fn set_guc(&mut self, name: &str, value: &str) -> Result<()>;
}

/// Runtime context handed to a plugin function invocation.
pub trait PluginCallCtx {
  /// Reads a session or extension GUC setting.
  fn get_guc(&self, name: &str) -> Option<String>;

  /// Updates a session or extension GUC setting.
  fn set_guc(&mut self, name: &str, value: &str) -> Result<()>;

  /// Executes internal SQL via SPI when backed by a live session host.
  fn exec_sql(&mut self, sql: &str, read_only: bool, max_rows: u64) -> Result<PluginSqlResult>;
}

/// Default lightweight [`PluginCallCtx`] backed by an in-memory GUC map when no SQL host is active.
#[derive(Debug, Default)]
pub struct LocalPluginCallCtx<'a> {
  guc_map: Option<&'a mut HashMap<String, String>>,
}

impl<'a> LocalPluginCallCtx<'a> {
  /// Wraps an optional mutable GUC map.
  pub fn new(guc_map: Option<&'a mut HashMap<String, String>>) -> Self {
    Self { guc_map }
  }
}

impl PluginCallCtx for LocalPluginCallCtx<'_> {
  fn get_guc(&self, name: &str) -> Option<String> {
    let key = name.to_ascii_lowercase();
    self.guc_map.as_ref().and_then(|map| map.get(&key).cloned())
  }

  fn set_guc(&mut self, name: &str, value: &str) -> Result<()> {
    let key = name.to_ascii_lowercase();
    if let Some(map) = self.guc_map.as_mut() {
      map.insert(key, value.to_owned());
    }
    Ok(())
  }

  fn exec_sql(&mut self, _sql: &str, _read_only: bool, _max_rows: u64) -> Result<PluginSqlResult> {
    Err(plugin_err(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "SPI SQL execution requires an active SQL session host",
    ))
  }
}

/// Scalar function signature & handler closure.
pub type ScalarPluginFn = Rc<dyn Fn(&[OwnedDatum], &mut dyn PluginCallCtx) -> Result<OwnedDatum>>;

/// Bare function pointer for static scalar plugin functions.
pub type ScalarPluginFnPtr = fn(&[OwnedDatum], &mut dyn PluginCallCtx) -> Result<OwnedDatum>;

/// Set-returning function handler closure yielding multiple rows.
pub type SetPluginFn =
  Rc<dyn Fn(&[OwnedDatum], &mut dyn PluginCallCtx) -> Result<Vec<Vec<OwnedDatum>>>>;

/// Bare function pointer for static set-returning plugin functions.
pub type SetPluginFnPtr = fn(&[OwnedDatum], &mut dyn PluginCallCtx) -> Result<Vec<Vec<OwnedDatum>>>;

/// Callable implementation of one registered plugin function.
#[derive(Clone)]
pub enum PluginFuncHandler {
  /// Single-value scalar function.
  Scalar(ScalarPluginFn),
  /// Set-returning table/column function (`RETURNS SETOF` / `TABLE`).
  SetReturning(SetPluginFn),
}

impl fmt::Debug for PluginFuncHandler {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Scalar(_) => f.write_str("PluginFuncHandler::Scalar(..)"),
      Self::SetReturning(_) => f.write_str("PluginFuncHandler::SetReturning(..)"),
    }
  }
}

/// Declarative definition and handler for one SQL function contributed by an extension.
#[derive(Debug, Clone)]
pub struct PluginFuncDef {
  /// Lower-case SQL function name.
  pub name: String,
  /// Positional input parameter types.
  pub arg_ty_li: Vec<SqlType>,
  /// Primary return SQL type.
  pub ret_ty: SqlType,
  /// Optional multi-column output schema for `SETOF record` / `TABLE(...)` SRFs.
  pub out_col_li: Vec<(String, SqlType)>,
  /// Whether the function accepts trailing extra/optional arguments.
  pub variadic: bool,
  /// PostgreSQL `STRICT`: returns `NULL` automatically when any input is `NULL`.
  pub strict: bool,
  /// Whether this function yields a set of rows.
  pub returns_set: bool,
  /// Volatility marker (`i`, `s`, `v`).
  pub volatility: PluginVolatility,
  /// Callable implementation.
  pub handler: PluginFuncHandler,
}

impl PluginFuncDef {
  /// Builds a concise strict immutable scalar function definition.
  pub fn scalar(
    name: impl Into<String>,
    arg_ty_li: Vec<SqlType>,
    ret_ty: SqlType,
    handler: ScalarPluginFn,
  ) -> Self {
    Self {
      name: name.into().to_ascii_lowercase(),
      arg_ty_li,
      ret_ty,
      out_col_li: Vec::new(),
      variadic: false,
      strict: true,
      returns_set: false,
      volatility: PluginVolatility::Immutable,
      handler: PluginFuncHandler::Scalar(handler),
    }
  }

  /// Builds a strict immutable set-returning function (`RETURNS SETOF` / `TABLE`).
  pub fn set_returning(
    name: impl Into<String>,
    arg_ty_li: Vec<SqlType>,
    ret_ty: SqlType,
    handler: SetPluginFn,
  ) -> Self {
    Self {
      name: name.into().to_ascii_lowercase(),
      arg_ty_li,
      ret_ty,
      out_col_li: Vec::new(),
      variadic: false,
      strict: true,
      returns_set: true,
      volatility: PluginVolatility::Immutable,
      handler: PluginFuncHandler::SetReturning(handler),
    }
  }

  /// Builds a concise strict immutable scalar function from a bare function pointer.
  pub fn scalar_fn(
    name: impl Into<String>,
    arg_ty_li: Vec<SqlType>,
    ret_ty: SqlType,
    handler: ScalarPluginFnPtr,
  ) -> Self {
    Self::scalar(name, arg_ty_li, ret_ty, Rc::new(handler))
  }

  /// Builds a strict immutable set-returning function from a bare function pointer.
  pub fn set_fn(
    name: impl Into<String>,
    arg_ty_li: Vec<SqlType>,
    ret_ty: SqlType,
    handler: SetPluginFnPtr,
  ) -> Self {
    Self::set_returning(name, arg_ty_li, ret_ty, Rc::new(handler))
  }

  /// Declares multi-column output schema for table-returning SRFs.
  #[must_use]
  pub fn with_out_col_li(mut self, out_col_li: Vec<(String, SqlType)>) -> Self {
    self.out_col_li = out_col_li;
    self
  }

  /// Marks `strict` behavior (`false` = `CALLED ON NULL INPUT`).
  #[must_use]
  pub const fn with_strict(mut self, strict: bool) -> Self {
    self.strict = strict;
    self
  }

  /// Sets execution volatility.
  #[must_use]
  pub const fn with_volatility(mut self, volatility: PluginVolatility) -> Self {
    self.volatility = volatility;
    self
  }

  /// Marks variable arity (`variadic = true`).
  #[must_use]
  pub const fn with_variadic(mut self, variadic: bool) -> Self {
    self.variadic = variadic;
    self
  }

  /// Evaluates a scalar plugin function, applying PostgreSQL `STRICT` `NULL` propagation.
  pub fn eval_scalar(
    &self,
    arg_li: &[OwnedDatum],
    ctx: &mut dyn PluginCallCtx,
  ) -> Result<OwnedDatum> {
    if self.strict && arg_li.iter().any(OwnedDatum::is_null) {
      return Ok(OwnedDatum::Null);
    }
    match &self.handler {
      PluginFuncHandler::Scalar(func) => func(arg_li, ctx),
      PluginFuncHandler::SetReturning(func) => {
        let mut row_li = func(arg_li, ctx)?;
        Ok(
          row_li
            .drain(..)
            .next()
            .and_then(|mut cols| cols.drain(..).next())
            .unwrap_or(OwnedDatum::Null),
        )
      }
    }
  }

  /// Evaluates a set-returning plugin function into zero or more rows.
  pub fn eval_set(
    &self,
    arg_li: &[OwnedDatum],
    ctx: &mut dyn PluginCallCtx,
  ) -> Result<Vec<Vec<OwnedDatum>>> {
    if self.strict && arg_li.iter().any(OwnedDatum::is_null) {
      return Ok(Vec::new());
    }
    match &self.handler {
      PluginFuncHandler::SetReturning(func) => func(arg_li, ctx),
      PluginFuncHandler::Scalar(func) => Ok(vec![vec![func(arg_li, ctx)?]]),
    }
  }
}

/// Trait implemented by every built-in `plugin/*` provider and custom Rust plugin.
pub trait PgPlugin {
  /// Extension metadata and Cargo feature mapping.
  fn manifest(&self) -> PluginManifest;

  /// SQL scalar / SRF functions registered when installed.
  fn func_li(&self) -> Vec<PluginFuncDef> {
    Vec::new()
  }

  /// SQL operators registered when installed.
  fn op_li(&self) -> Vec<PluginOpDef> {
    Vec::new()
  }

  /// Custom SQL types registered when installed.
  fn type_li(&self) -> Vec<PluginTypeDef> {
    Vec::new()
  }

  /// Extension GUC settings registered when installed.
  fn guc_li(&self) -> Vec<PluginGucDef> {
    Vec::new()
  }

  /// Custom index access methods registered when installed.
  fn index_am_li(&self) -> Vec<PluginIndexAmDef> {
    Vec::new()
  }

  /// Whether core boot should automatically install this plugin without `CREATE EXTENSION`.
  fn auto_install(&self) -> bool {
    false
  }

  /// Lifecycle callback executed during `CREATE EXTENSION`.
  fn on_install(&self, _host: &mut dyn PluginSqlHost) -> Result<()> {
    Ok(())
  }

  /// Lifecycle callback executed during `DROP EXTENSION`.
  fn on_drop(&self, _host: &mut dyn PluginSqlHost) -> Result<()> {
    Ok(())
  }
}

/// Thread-safe factory producing a single-core `!Send` plugin instance on each worker thread.
pub type PluginFactory = Box<dyn Fn() -> Rc<dyn PgPlugin> + Send + Sync>;

struct PluginEntry {
  factory: PluginFactory,
  auto_install: bool,
}

/// Thread-safe Rust-as-config plugin recipe passed cleanly across `hio::run_each` cores.
///
/// Users compose built-in and custom [`PgPlugin`] implementations in `main.rs` via
/// [`PluginSet`]; each SQL worker core invokes the factories once on its own thread to
/// populate its thread-local [`PluginRegistry`] without `Arc` or `Mutex`.
pub struct PluginSet {
  entry_li: Vec<PluginEntry>,
  native_dir_li: Vec<PathBuf>,
  enable_native_abi: bool,
}

impl fmt::Debug for PluginSet {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PluginSet")
      .field("entry_cnt", &self.entry_li.len())
      .field("native_dir_li", &self.native_dir_li)
      .field("enable_native_abi", &self.enable_native_abi)
      .finish_non_exhaustive()
  }
}

impl Default for PluginSet {
  fn default() -> Self {
    Self::new()
  }
}

impl PluginSet {
  /// Creates an empty plugin configuration with native PG C-ABI loading enabled.
  #[must_use]
  pub fn new() -> Self {
    Self {
      entry_li: Vec::new(),
      native_dir_li: Vec::new(),
      enable_native_abi: true,
    }
  }

  /// Registers a clonable plugin as available for `CREATE EXTENSION` (or auto-installed if `plugin.auto_install()`).
  #[must_use]
  pub fn with_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    let auto_install = plugin.auto_install();
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || Rc::new(plugin.clone())),
      auto_install,
    });
    self
  }

  /// Registers a clonable plugin and automatically installs it on core boot.
  #[must_use]
  pub fn with_auto_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || Rc::new(plugin.clone())),
      auto_install: true,
    });
    self
  }

  /// Registers a per-core factory for plugins holding `!Send` / `Rc` state.
  #[must_use]
  pub fn with_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || Rc::new(factory())),
      auto_install: false,
    });
    self
  }

  /// Registers a per-core factory whose plugin is automatically installed on core boot.
  #[must_use]
  pub fn with_auto_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || Rc::new(factory())),
      auto_install: true,
    });
    self
  }

  /// Merges all entries and native ABI directories from another [`PluginSet`].
  pub fn extend_from(&mut self, other: Self) {
    self.entry_li.extend(other.entry_li);
    for dir in other.native_dir_li {
      if !self.native_dir_li.contains(&dir) {
        self.native_dir_li.push(dir);
      }
    }
    self.enable_native_abi &= other.enable_native_abi;
  }

  /// Enables or disables loading native PostgreSQL `.so`/`.control` extensions.
  #[must_use]
  pub const fn with_native_abi(mut self, enabled: bool) -> Self {
    self.enable_native_abi = enabled;
    self
  }

  /// Appends a search directory containing `.control` / `--ver.sql` / `.so` files.
  #[must_use]
  pub fn with_native_dir(mut self, dir: impl Into<PathBuf>) -> Self {
    let path = dir.into();
    if !self.native_dir_li.contains(&path) {
      self.native_dir_li.push(path);
    }
    self
  }

  /// Whether native PostgreSQL C-ABI extension loading is enabled.
  #[must_use]
  pub const fn native_abi_enabled(&self) -> bool {
    self.enable_native_abi
  }

  /// Custom search directories configured for `.control`/`.so` discovery.
  #[must_use]
  pub fn native_dir_li(&self) -> &[PathBuf] {
    &self.native_dir_li
  }

  /// Number of configured Rust plugin entries.
  #[must_use]
  pub const fn len(&self) -> usize {
    self.entry_li.len()
  }

  /// Whether no Rust plugin entries have been added.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.entry_li.is_empty()
  }

  /// Instantiates every configured plugin on the calling SQL worker core into `registry`.
  pub fn populate(&self, registry: &mut PluginRegistry) -> Result<()> {
    for entry in &self.entry_li {
      let plugin = (entry.factory)();
      let name = plugin.manifest().name;
      let auto = entry.auto_install || plugin.auto_install();
      registry.register_builtin(plugin);
      if auto {
        registry.install_builtin(&name, None, None, true, true)?;
      }
    }
    Ok(())
  }
}

/// Persistent + runtime record of an installed extension (`pg_extension`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstalledExtension {
  /// Catalog OID matching PostgreSQL `pg_extension.oid`.
  pub oid: u32,
  /// Canonical extension name.
  pub name: String,
  /// Installed target schema name.
  pub schema: String,
  /// Installed version string.
  pub version: String,
  /// Whether schema relocation is permitted.
  pub relocatable: bool,
  /// Extension description.
  pub comment: String,
  /// `true` when loaded via `.control`/`.so` native ABI; `false` for built-in Rust plugins.
  pub from_native_abi: bool,
  /// Lower-case function keys registered by this extension.
  pub func_name_li: Vec<String>,
  /// Lower-case type names registered by this extension.
  pub type_name_li: Vec<String>,
  /// Canonical operator keys registered by this extension.
  pub op_key_li: Vec<String>,
}

/// Summary row for `pg_available_extensions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvailableExtension {
  /// Extension name.
  pub name: String,
  /// Default version from built-in manifest or `.control` file.
  pub default_version: String,
  /// Currently installed version in the database, if installed.
  pub installed_version: Option<String>,
  /// Description string.
  pub comment: String,
}

/// Canonical operator lookup key `op|left_oid|right_oid`.
fn op_key(symbol: &str, left_ty: Option<SqlType>, right_ty: SqlType) -> String {
  let left = left_ty.map_or(0, |ty| ty.oid().get());
  format!("{symbol}|{left}|{}", right_ty.oid().get())
}

/// Normalizes common PostgreSQL extension naming variations (`uuid_ossp` -> `uuid-ossp` etc.).
pub fn normalize_ext_name(name: &str) -> String {
  let lower = name.trim().to_ascii_lowercase();
  match lower.as_str() {
    "uuid_ossp" | "uuid-ossp" => String::from("uuid-ossp"),
    "pgvector" | "vector" => String::from("vector"),
    _ => lower,
  }
}

/// Single-core extension & custom C-function registry shared across SQL bind and execution.
#[derive(Default)]
pub struct PluginRegistry {
  next_oid: u32,
  builtin_map: HashMap<String, Rc<dyn PgPlugin>>,
  installed_map: HashMap<String, InstalledExtension>,
  /// Lower-case function name -> candidate overloads.
  func_map: HashMap<String, Vec<PluginFuncDef>>,
  op_map: HashMap<String, PluginOpDef>,
  type_map: HashMap<String, PluginTypeDef>,
  guc_map: HashMap<String, String>,
  guc_def_map: HashMap<String, PluginGucDef>,
  index_am_map: HashMap<String, PluginIndexAmDef>,
}

impl fmt::Debug for PluginRegistry {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PluginRegistry")
      .field("builtin_cnt", &self.builtin_map.len())
      .field("installed_cnt", &self.installed_map.len())
      .field("func_cnt", &self.func_map.len())
      .finish_non_exhaustive()
  }
}

/// Options passed to [`PluginRegistry::install_builtin_with_host`].
#[derive(Debug, Clone, Copy, Default)]
pub struct InstallExtOpt<'a> {
  /// Optional target schema override.
  pub schema: Option<&'a str>,
  /// Optional version override.
  pub version: Option<&'a str>,
  /// Ignore when already installed.
  pub if_not_exists: bool,
  /// Recursively install missing prerequisites.
  pub cascade: bool,
}

impl PluginRegistry {
  /// First synthetic `pg_extension.oid` assigned to installed extensions.
  const FIRST_EXT_OID: u32 = 16_384;

  /// Creates an empty registry.
  pub fn new() -> Self {
    Self {
      next_oid: Self::FIRST_EXT_OID,
      builtin_map: HashMap::new(),
      installed_map: HashMap::new(),
      func_map: HashMap::new(),
      op_map: HashMap::new(),
      type_map: HashMap::new(),
      guc_map: HashMap::new(),
      guc_def_map: HashMap::new(),
      index_am_map: HashMap::new(),
    }
  }

  /// Allocates a fresh monotonic extension OID.
  fn alloc_oid(&mut self) -> u32 {
    let oid = self.next_oid.max(Self::FIRST_EXT_OID);
    self.next_oid = oid.saturating_add(1);
    oid
  }

  /// Registers an available built-in Rust [`PgPlugin`] provider.
  pub fn register_builtin(&mut self, plugin: Rc<dyn PgPlugin>) {
    let name = normalize_ext_name(&plugin.manifest().name);
    self.builtin_map.insert(name, plugin);
  }

  /// Returns whether a built-in Rust plugin with `name` is compiled in and available.
  pub fn has_builtin(&self, name: &str) -> bool {
    let key = normalize_ext_name(name);
    self.builtin_map.contains_key(&key)
  }

  /// Looks up a built-in manifest without installing it.
  pub fn builtin_manifest(&self, name: &str) -> Option<PluginManifest> {
    let key = normalize_ext_name(name);
    self.builtin_map.get(&key).map(|plugin| plugin.manifest())
  }

  /// Returns whether an extension is already installed in this database/instance.
  pub fn is_installed(&self, name: &str) -> bool {
    let key = normalize_ext_name(name);
    self.installed_map.contains_key(&key)
  }

  /// Installs a compiled-in Rust plugin, returning `Ok(true)` if newly installed or `Ok(false)` when `if_not_exists` skipped it.
  pub fn install_builtin(
    &mut self,
    name: &str,
    schema: Option<&str>,
    version: Option<&str>,
    if_not_exists: bool,
    cascade: bool,
  ) -> Result<bool> {
    let mut no_host: Option<&mut dyn PluginSqlHost> = None;
    self.install_builtin_inner(
      name,
      InstallExtOpt {
        schema,
        version,
        if_not_exists,
        cascade,
      },
      &mut no_host,
    )
  }

  /// Installs a compiled-in Rust plugin, executing its [`PgPlugin::on_install`] hook when `host` is active.
  pub fn install_builtin_with_host(
    &mut self,
    name: &str,
    opt: InstallExtOpt<'_>,
    mut host: Option<&mut dyn PluginSqlHost>,
  ) -> Result<bool> {
    self.install_builtin_inner(name, opt, &mut host)
  }

  fn install_builtin_inner(
    &mut self,
    name: &str,
    opt: InstallExtOpt<'_>,
    host: &mut Option<&mut dyn PluginSqlHost>,
  ) -> Result<bool> {
    let key = normalize_ext_name(name);
    if self.installed_map.contains_key(&key) {
      if opt.if_not_exists {
        return Ok(false);
      }
      return Err(plugin_err(
        SQLSTATE_DUPLICATE_OBJECT,
        format!("extension \"{key}\" already exists"),
      ));
    }
    let plugin = self.builtin_map.get(&key).cloned().ok_or_else(|| {
      plugin_err(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("extension \"{key}\" is not available"),
      )
    })?;
    let manifest = plugin.manifest();
    if let Some(requested_ver) = opt.version
      && requested_ver != manifest.default_version
    {
      return Err(plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        format!("extension \"{key}\" has no installation script for version \"{requested_ver}\""),
      ));
    }
    for req in &manifest.requires {
      let req_key = normalize_ext_name(req);
      if !self.installed_map.contains_key(&req_key) {
        if opt.cascade {
          self.install_builtin_inner(
            &req_key,
            InstallExtOpt {
              schema: opt.schema,
              version: None,
              if_not_exists: true,
              cascade: true,
            },
            host,
          )?;
        } else {
          return Err(Box::new(
            SqlDiag::new(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("required extension \"{req_key}\" is not installed"),
            )
            .with_hint("Use CASCADE to install required extensions."),
          ));
        }
      }
    }

    let target_schema = opt
      .schema
      .map(str::to_owned)
      .or(manifest.schema.clone())
      .unwrap_or_else(|| String::from("public"));
    let func_li = plugin.func_li();
    let op_li = plugin.op_li();
    let type_li = plugin.type_li();
    let guc_li = plugin.guc_li();
    let am_li = plugin.index_am_li();

    let mut func_name_li = Vec::with_capacity(func_li.len());
    for func in func_li {
      func_name_li.push(func.name.to_ascii_lowercase());
      self.register_func(func);
    }
    let mut op_key_li = Vec::with_capacity(op_li.len());
    for op in op_li {
      op_key_li.push(op_key(&op.symbol, op.left_ty, op.right_ty));
      self.register_op(op);
    }
    let mut type_name_li = Vec::with_capacity(type_li.len());
    for ty in type_li {
      type_name_li.push(ty.name.to_ascii_lowercase());
      self.register_type(ty);
    }
    for guc in guc_li {
      self.register_guc(guc);
    }
    for am in am_li {
      self.index_am_map.insert(am.name.to_ascii_lowercase(), am);
    }
    if let Some(sql_host) = host.as_deref_mut() {
      plugin.on_install(sql_host)?;
    }

    let oid = self.alloc_oid();
    self.installed_map.insert(
      key.clone(),
      InstalledExtension {
        oid,
        name: key,
        schema: target_schema,
        version: opt
          .version
          .map(str::to_owned)
          .unwrap_or(manifest.default_version),
        relocatable: manifest.relocatable,
        comment: manifest.comment,
        from_native_abi: false,
        func_name_li,
        type_name_li,
        op_key_li,
      },
    );
    Ok(true)
  }

  /// Registers a scalar or set-returning function (used by both built-in plugins and `LANGUAGE C`).
  pub fn register_func(&mut self, mut func: PluginFuncDef) {
    func.name = func.name.to_ascii_lowercase();
    let entry = self.func_map.entry(func.name.clone()).or_default();
    if let Some(existing) = entry
      .iter_mut()
      .find(|prev| prev.arg_ty_li == func.arg_ty_li && prev.variadic == func.variadic)
    {
      *existing = func;
    } else {
      entry.push(func);
    }
  }

  /// Registers an operator backed by a plugin function.
  pub fn register_op(&mut self, op: PluginOpDef) {
    let key = op_key(&op.symbol, op.left_ty, op.right_ty);
    self.op_map.insert(key, op);
  }

  /// Registers a custom plugin SQL type.
  pub fn register_type(&mut self, mut ty: PluginTypeDef) {
    ty.name = ty.name.to_ascii_lowercase();
    self.type_map.insert(ty.name.clone(), ty);
  }

  /// Registers a custom plugin GUC variable, seeding its default when unset.
  pub fn register_guc(&mut self, mut guc: PluginGucDef) {
    guc.name = guc.name.to_ascii_lowercase();
    self
      .guc_map
      .entry(guc.name.clone())
      .or_insert_with(|| guc.default_val.clone());
    self.guc_def_map.insert(guc.name.clone(), guc);
  }

  /// Records an installed extension (including extensions loaded via `plugin/pg_abi`).
  pub fn record_installed(&mut self, mut ext: InstalledExtension) -> u32 {
    let key = normalize_ext_name(&ext.name);
    if ext.oid == 0 {
      ext.oid = self.alloc_oid();
    } else if ext.oid >= self.next_oid {
      self.next_oid = ext.oid.saturating_add(1);
    }
    ext.name = key.clone();
    let oid = ext.oid;
    self.installed_map.insert(key, ext);
    oid
  }

  /// Removes an installed extension and any functions/operators/types it registered.
  pub fn drop_extension(&mut self, name: &str, if_exists: bool) -> Result<bool> {
    self.drop_extension_with_host(name, if_exists, None)
  }

  /// Removes an installed extension, running [`PgPlugin::on_drop`] when `host` is supplied.
  pub fn drop_extension_with_host(
    &mut self,
    name: &str,
    if_exists: bool,
    host: Option<&mut dyn PluginSqlHost>,
  ) -> Result<bool> {
    let key = normalize_ext_name(name);
    let Some(ext) = self.installed_map.remove(&key) else {
      if if_exists {
        return Ok(false);
      }
      return Err(plugin_err(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("extension \"{key}\" does not exist"),
      ));
    };
    if let (Some(sql_host), Some(plugin)) = (host, self.builtin_map.get(&key).cloned()) {
      plugin.on_drop(sql_host)?;
    }
    for fname in &ext.func_name_li {
      self.func_map.remove(&fname.to_ascii_lowercase());
    }
    for okey in &ext.op_key_li {
      self.op_map.remove(okey);
    }
    for tname in &ext.type_name_li {
      self.type_map.remove(&tname.to_ascii_lowercase());
    }
    Ok(true)
  }

  /// Moves a relocatable installed extension to `new_schema`.
  pub fn rename_extension_schema(&mut self, name: &str, new_schema: &str) -> Result<()> {
    let key = normalize_ext_name(name);
    let Some(ext) = self.installed_map.get_mut(&key) else {
      return Err(plugin_err(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("extension \"{key}\" does not exist"),
      ));
    };
    if !ext.relocatable {
      return Err(plugin_err(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("extension \"{key}\" does not support SET SCHEMA"),
      ));
    }
    ext.schema = new_schema.to_owned();
    Ok(())
  }

  /// Updates an installed extension's recorded version string.
  pub fn update_extension_version(&mut self, name: &str, new_version: &str) -> Result<()> {
    let key = normalize_ext_name(name);
    let Some(ext) = self.installed_map.get_mut(&key) else {
      return Err(plugin_err(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("extension \"{key}\" does not exist"),
      ));
    };
    ext.version = new_version.to_owned();
    Ok(())
  }

  /// Looks up a registered custom index access method by name.
  pub fn index_am(&self, name: &str) -> Option<&PluginIndexAmDef> {
    self.index_am_map.get(&name.to_ascii_lowercase())
  }

  /// Returns whether a custom index access method is currently registered.
  pub fn has_index_am(&self, name: &str) -> bool {
    self.index_am(name).is_some()
  }

  /// Looks up a single installed extension record by name.
  pub fn installed(&self, name: &str) -> Option<&InstalledExtension> {
    let key = normalize_ext_name(name);
    self.installed_map.get(&key)
  }

  /// Resolves a plugin function matching `name` and `arg_cnt` (preferring exact arity match).
  pub fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<&PluginFuncDef> {
    let key = name.to_ascii_lowercase();
    let cand_li = self.func_map.get(&key)?;
    cand_li
      .iter()
      .find(|f| f.arg_ty_li.len() == arg_cnt)
      .or_else(|| {
        cand_li
          .iter()
          .find(|f| f.variadic && arg_cnt >= f.arg_ty_li.len())
      })
      .or_else(|| cand_li.first())
  }

  /// Resolves a plugin operator by token and operand types.
  pub fn resolve_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<&PluginOpDef> {
    let exact = op_key(symbol, left_ty, right_ty);
    if let Some(op) = self.op_map.get(&exact) {
      return Some(op);
    }
    if left_ty == Some(SqlType::Unknown) || right_ty == SqlType::Unknown {
      let norm_left = left_ty.map(|ty| {
        if ty == SqlType::Unknown {
          SqlType::Text
        } else {
          ty
        }
      });
      let norm_right = if right_ty == SqlType::Unknown {
        SqlType::Text
      } else {
        right_ty
      };
      let text_key = op_key(symbol, norm_left, norm_right);
      if let Some(op) = self.op_map.get(&text_key) {
        return Some(op);
      }
    }
    let any_right = op_key(symbol, left_ty, SqlType::AnyElement);
    if let Some(op) = self.op_map.get(&any_right) {
      return Some(op);
    }
    let any_both = op_key(
      symbol,
      left_ty.map(|_| SqlType::AnyElement),
      SqlType::AnyElement,
    );
    self.op_map.get(&any_both)
  }

  /// Resolves a custom type registered by an installed extension.
  pub fn resolve_type(&self, name: &str) -> Option<&PluginTypeDef> {
    self.type_map.get(&name.to_ascii_lowercase())
  }

  /// Reads a registered extension GUC value.
  pub fn get_guc(&self, name: &str) -> Option<&str> {
    self
      .guc_map
      .get(&name.to_ascii_lowercase())
      .map(String::as_str)
  }

  /// Updates an extension GUC value.
  pub fn set_guc(&mut self, name: &str, value: impl Into<String>) {
    self.guc_map.insert(name.to_ascii_lowercase(), value.into());
  }

  /// Direct mutable access to the internal GUC map for building [`LocalPluginCallCtx`].
  pub fn guc_map_mut(&mut self) -> &mut HashMap<String, String> {
    &mut self.guc_map
  }

  /// Lists every installed extension sorted by OID (`pg_extension`).
  pub fn installed_li(&self) -> Vec<InstalledExtension> {
    let mut out: Vec<InstalledExtension> = self.installed_map.values().cloned().collect();
    out.sort_by_key(|ext| ext.oid);
    out
  }

  /// Lists every built-in and installed extension sorted by name (`pg_available_extensions`).
  pub fn available_li(&self) -> Vec<AvailableExtension> {
    let mut out: HashMap<String, AvailableExtension> = HashMap::new();
    for (name, plugin) in &self.builtin_map {
      let manifest = plugin.manifest();
      out.insert(
        name.clone(),
        AvailableExtension {
          name: manifest.name,
          default_version: manifest.default_version,
          installed_version: self.installed_map.get(name).map(|e| e.version.clone()),
          comment: manifest.comment,
        },
      );
    }
    for (name, installed) in &self.installed_map {
      out
        .entry(name.clone())
        .or_insert_with(|| AvailableExtension {
          name: installed.name.clone(),
          default_version: installed.version.clone(),
          installed_version: Some(installed.version.clone()),
          comment: installed.comment.clone(),
        });
    }
    let mut sorted: Vec<AvailableExtension> = out.into_values().collect();
    sorted.sort_by(|a, b| a.name.cmp(&b.name));
    sorted
  }

  /// Lists every registered plugin function across all installed extensions.
  pub fn all_func_li(&self) -> Vec<PluginFuncDef> {
    let mut out = Vec::new();
    for list in self.func_map.values() {
      out.extend(list.iter().cloned());
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
  }
}

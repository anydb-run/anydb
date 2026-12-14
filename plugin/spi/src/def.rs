//! Declarative extension descriptors mirrored from PostgreSQL catalogs.
//!
//! These types describe extension metadata (manifest, functions, operators,
//! types, GUCs and index access methods) without owning any mutable execution
//! state, so they can be cloned cheaply into catalog snapshots.

use std::borrow::Cow;

use anydb_base::{OwnedDatum, SqlType};

use crate::name::NameFold;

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
  pub require_li: Vec<String>,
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
      require_li: Vec::new(),
      module_pathname: None,
      feature_name: None,
    }
  }
}

/// Operator metadata exported by an extension (`CREATE OPERATOR`).
///
/// Built-in providers keep every textual field borrowed from a `'static`
/// literal, while dynamically loaded extensions fill them with owned values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginOpDef {
  /// SQL operator token such as `%`, `<->`, `@>`, `?`, or `->`.
  pub symbol: Cow<'static, str>,
  /// Left operand type, or `None` for prefix unary operators.
  pub left_ty: Option<SqlType>,
  /// Right operand type.
  pub right_ty: SqlType,
  /// Operator return type.
  pub ret_ty: SqlType,
  /// Canonical lower-case plugin function backing this operator.
  pub func_name: Cow<'static, str>,
}

impl PluginOpDef {
  /// Builds a binary operator definition from static literals.
  #[must_use]
  pub const fn static_binary(
    symbol: &'static str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
    ret_ty: SqlType,
    func_name: &'static str,
  ) -> Self {
    Self {
      symbol: Cow::Borrowed(symbol),
      left_ty,
      right_ty,
      ret_ty,
      func_name: Cow::Borrowed(func_name),
    }
  }
}

/// Custom or domain-like SQL type exported by an extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginTypeDef {
  /// Canonical lower-case SQL type name (e.g. `citext`, `hstore`).
  pub name: Cow<'static, str>,
  /// Underlying physical storage/execution type used inside `anydb`.
  pub base_ty: SqlType,
  /// Whether equality and ordering comparisons ignore ASCII case.
  pub case_insensitive: bool,
  /// Optional text input routine (`CREATE TYPE ... (INPUT = ...)`).
  pub input_func: Option<Cow<'static, str>>,
  /// Optional text output routine (`CREATE TYPE ... (OUTPUT = ...)`).
  pub output_func: Option<Cow<'static, str>>,
}

impl PluginTypeDef {
  /// Builds a type definition from static literals.
  #[must_use]
  pub const fn static_def(
    name: &'static str,
    base_ty: SqlType,
    case_insensitive: bool,
    input_func: Option<&'static str>,
    output_func: Option<&'static str>,
  ) -> Self {
    Self {
      name: Cow::Borrowed(name),
      base_ty,
      case_insensitive,
      input_func: match input_func {
        Some(func) => Some(Cow::Borrowed(func)),
        None => None,
      },
      output_func: match output_func {
        Some(func) => Some(Cow::Borrowed(func)),
        None => None,
      },
    }
  }
}

/// Custom GUC configuration variable registered by an extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginGucDef {
  /// Qualified name such as `pg_trgm.similarity_threshold`.
  pub name: Cow<'static, str>,
  /// Initial text representation.
  pub default_val: Cow<'static, str>,
  /// Short description.
  pub short_desc: Cow<'static, str>,
}

impl PluginGucDef {
  /// Builds a GUC definition from static literals.
  #[must_use]
  pub const fn static_def(
    name: &'static str,
    default_val: &'static str,
    short_desc: &'static str,
  ) -> Self {
    Self {
      name: Cow::Borrowed(name),
      default_val: Cow::Borrowed(default_val),
      short_desc: Cow::Borrowed(short_desc),
    }
  }
}

/// Custom index access method / operator class exported by an extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginIndexAmDef {
  /// Access method name (e.g. `hnsw`, `gin`, `gist`).
  pub name: Cow<'static, str>,
  /// Operator class names registered for this access method.
  pub opclass_li: Cow<'static, [Cow<'static, str>]>,
}

impl PluginIndexAmDef {
  /// Builds an access-method definition from a static operator-class table.
  #[must_use]
  pub const fn static_def(name: &'static str, opclass_li: &'static [Cow<'static, str>]) -> Self {
    Self {
      name: Cow::Borrowed(name),
      opclass_li: Cow::Borrowed(opclass_li),
    }
  }
}

/// Result row yielded by [`crate::PluginHost::exec_sql`].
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
  pub affected_row_cnt: u64,
}

/// Returns `name` lower-cased without allocating when it is already ASCII lower case.
#[inline]
pub fn ascii_lower(name: &str) -> Cow<'_, str> {
  if name.bytes().any(|byte| byte.is_ascii_uppercase()) {
    Cow::Owned(name.to_ascii_lowercase())
  } else {
    Cow::Borrowed(name)
  }
}

/// Normalizes common PostgreSQL extension naming variations (`uuid_ossp` -> `uuid-ossp` etc.).
///
/// Registry lookups use [`NameFold`] directly; this owned helper remains for
/// catalog records and callers outside the SPI hot path.
pub fn normalize_ext_name(name: &str) -> String {
  NameFold::canonical(name).as_str().to_owned()
}

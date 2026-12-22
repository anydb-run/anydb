//! Pure declarative descriptors for plugins, manifests, functions, and SQL results.

use std::borrow::Cow;
use core::fmt;

use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};

use crate::error::{PluginErr, PluginResult};

/// Execution volatility matching PostgreSQL `pg_proc.provolatile`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum PluginVolatility {
  /// Always yields the same output for identical inputs.
  #[default]
  Immutable,
  /// Stable within a single table scan or statement.
  Stable,
  /// Side-effecting or time/random-dependent within one statement.
  Volatile,
}

impl PluginVolatility {
  /// Single-character tag stored in `pg_proc.provolatile`.
  #[inline]
  #[must_use]
  pub const fn as_char(self) -> char {
    match self {
      Self::Immutable => 'i',
      Self::Stable => 's',
      Self::Volatile => 'v',
    }
  }
}

/// Isolation key binding one plugin runtime view to `(tenant, database, generation)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct PluginScope {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Owning database identifier within the tenant.
  pub db_id: DatabaseId,
  /// Monotonic database lifecycle generation preventing stale handle reuse.
  pub db_gen: u64,
}

impl PluginScope {
  /// Builds a scope with generation `0`.
  #[inline]
  #[must_use]
  pub const fn new(tenant_id: TenantId, db_id: DatabaseId) -> Self {
    Self {
      tenant_id,
      db_id,
      db_gen: 0,
    }
  }

  /// Builds a scope carrying an explicit database generation.
  #[inline]
  #[must_use]
  pub const fn with_gen(tenant_id: TenantId, db_id: DatabaseId, db_gen: u64) -> Self {
    Self {
      tenant_id,
      db_id,
      db_gen,
    }
  }

  /// Returns a copy bound to `db_gen`.
  #[inline]
  #[must_use]
  pub const fn with_db_gen(mut self, db_gen: u64) -> Self {
    self.db_gen = db_gen;
    self
  }

  /// Whether both scopes refer to the same `(tenant, database)` ignoring generation.
  #[inline]
  #[must_use]
  pub const fn same_db(self, other: Self) -> bool {
    self.tenant_id.get() == other.tenant_id.get() && self.db_id.get() == other.db_id.get()
  }
}

impl fmt::Display for PluginScope {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    if self.db_gen == 0 {
      write!(f, "{}/{}", self.tenant_id, self.db_id)
    } else {
      write!(f, "{}/{}#{}", self.tenant_id, self.db_id, self.db_gen)
    }
  }
}

/// One output column of a table-returning plugin function.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginOutCol {
  /// Column name.
  pub name: Cow<'static, str>,
  /// Column SQL type.
  pub ty: SqlType,
}

impl PluginOutCol {
  /// Builds an output column descriptor from static literals.
  #[inline]
  #[must_use]
  pub const fn static_def(name: &'static str, ty: SqlType) -> Self {
    Self {
      name: Cow::Borrowed(name),
      ty,
    }
  }
}

/// Pure declarative descriptor for one SQL function exported by a plugin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginFuncDef {
  /// Canonical lower-case SQL function name.
  pub name: Cow<'static, str>,
  /// Positional input parameter types.
  pub arg_ty_li: Cow<'static, [SqlType]>,
  /// Primary SQL return type.
  pub ret_ty: SqlType,
  /// Optional multi-column output schema for `SETOF record` / `TABLE(...)` functions.
  pub out_col_li: Cow<'static, [PluginOutCol]>,
  /// Whether the function accepts trailing optional/extra arguments.
  pub variadic: bool,
  /// PostgreSQL `STRICT`: returns `NULL` automatically when any input is `NULL`.
  pub strict: bool,
  /// Execution volatility marker.
  pub volatility: PluginVolatility,
  /// Whether the function yields a set of rows rather than a single scalar datum.
  pub returns_set: bool,
}

impl PluginFuncDef {
  /// Builds a strict immutable scalar function descriptor from static literals.
  #[inline]
  #[must_use]
  pub const fn static_scalar(
    name: &'static str,
    arg_ty_li: &'static [SqlType],
    ret_ty: SqlType,
  ) -> Self {
    Self {
      name: Cow::Borrowed(name),
      arg_ty_li: Cow::Borrowed(arg_ty_li),
      ret_ty,
      out_col_li: Cow::Borrowed(&[]),
      variadic: false,
      strict: true,
      volatility: PluginVolatility::Immutable,
      returns_set: false,
    }
  }

  /// Builds a strict immutable set-returning function descriptor from static literals.
  #[inline]
  #[must_use]
  pub const fn static_set(
    name: &'static str,
    arg_ty_li: &'static [SqlType],
    ret_ty: SqlType,
    out_col_li: &'static [PluginOutCol],
  ) -> Self {
    Self {
      name: Cow::Borrowed(name),
      arg_ty_li: Cow::Borrowed(arg_ty_li),
      ret_ty,
      out_col_li: Cow::Borrowed(out_col_li),
      variadic: false,
      strict: true,
      volatility: PluginVolatility::Immutable,
      returns_set: true,
    }
  }

  /// Replaces the output column schema.
  #[inline]
  #[must_use]
  pub fn with_out_col_li(mut self, out_col_li: Vec<PluginOutCol>) -> Self {
    self.out_col_li = Cow::Owned(out_col_li);
    self
  }

  /// Sets strict `NULL` propagation behavior.
  #[inline]
  #[must_use]
  pub const fn with_strict(mut self, strict: bool) -> Self {
    self.strict = strict;
    self
  }

  /// Sets execution volatility.
  #[inline]
  #[must_use]
  pub const fn with_volatility(mut self, volatility: PluginVolatility) -> Self {
    self.volatility = volatility;
    self
  }

  /// Marks variable arity (`variadic = true`).
  #[inline]
  #[must_use]
  pub const fn with_variadic(mut self, variadic: bool) -> Self {
    self.variadic = variadic;
    self
  }

  /// Checks whether `arg_cnt` satisfies this function signature.
  #[inline]
  pub fn check_arity(&self, arg_cnt: usize) -> PluginResult<()> {
    let expected = self.arg_ty_li.len();
    if arg_cnt == expected || (self.variadic && arg_cnt >= expected) {
      Ok(())
    } else {
      Err(PluginErr::arity_mismatch(expected, arg_cnt))
    }
  }
}

/// Operator metadata exported by an extension (`CREATE OPERATOR`).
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
  /// Canonical lower-case function backing this operator.
  pub func_name: Cow<'static, str>,
}

impl PluginOpDef {
  /// Builds an operator descriptor from static literals.
  #[inline]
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
  /// Canonical lower-case SQL type name.
  pub name: Cow<'static, str>,
  /// Underlying physical storage/execution type.
  pub base_ty: SqlType,
  /// Whether equality and ordering comparisons ignore ASCII case.
  pub case_insensitive: bool,
  /// Optional text input routine name.
  pub input_func: Option<Cow<'static, str>>,
  /// Optional text output routine name.
  pub output_func: Option<Cow<'static, str>>,
}

impl PluginTypeDef {
  /// Builds a custom type descriptor from static literals.
  #[inline]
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

/// Custom GUC configuration variable exported by an extension.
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
  /// Builds a GUC descriptor from static literals.
  #[inline]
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

/// Custom index access method and operator classes exported by an extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginIndexAmDef {
  /// Access method name (e.g. `hnsw`, `gin`, `gist`).
  pub name: Cow<'static, str>,
  /// Operator class names registered for this access method.
  pub opclass_li: Cow<'static, [Cow<'static, str>]>,
}

impl PluginIndexAmDef {
  /// Builds an index access method descriptor from static literals.
  #[inline]
  #[must_use]
  pub const fn static_def(name: &'static str, opclass_li: &'static [Cow<'static, str>]) -> Self {
    Self {
      name: Cow::Borrowed(name),
      opclass_li: Cow::Borrowed(opclass_li),
    }
  }
}

/// Extension metadata mirroring a PostgreSQL `.control` manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginManifest {
  /// Canonical extension name.
  pub name: Cow<'static, str>,
  /// Default version when `VERSION` is omitted.
  pub default_version: Cow<'static, str>,
  /// Human-readable description shown in extension catalogs.
  pub comment: Cow<'static, str>,
  /// Whether objects may move across schemas via `ALTER EXTENSION ... SET SCHEMA`.
  pub relocatable: bool,
  /// Whether superuser privilege is required unless marked trusted.
  pub superuser: bool,
  /// Default target schema when `SCHEMA` is omitted in `CREATE EXTENSION`.
  pub schema: Option<Cow<'static, str>>,
  /// Prerequisite extension names installed automatically under `CASCADE`.
  pub require_li: Cow<'static, [Cow<'static, str>]>,
  /// Shared library pathname for native C/pgrx extensions.
  pub module_pathname: Option<Cow<'static, str>>,
  /// Cargo feature flag providing this plugin when statically linked.
  pub feature_name: Option<&'static str>,
}

impl PluginManifest {
  /// Builds a minimal relocatable extension manifest.
  #[must_use]
  pub fn simple(
    name: impl Into<Cow<'static, str>>,
    default_version: impl Into<Cow<'static, str>>,
    comment: impl Into<Cow<'static, str>>,
  ) -> Self {
    Self {
      name: name.into(),
      default_version: default_version.into(),
      comment: comment.into(),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Cow::Borrowed(&[]),
      module_pathname: None,
      feature_name: None,
    }
  }

  /// Builds a minimal relocatable manifest from static literals.
  #[inline]
  #[must_use]
  pub const fn static_simple(
    name: &'static str,
    default_version: &'static str,
    comment: &'static str,
  ) -> Self {
    Self {
      name: Cow::Borrowed(name),
      default_version: Cow::Borrowed(default_version),
      comment: Cow::Borrowed(comment),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Cow::Borrowed(&[]),
      module_pathname: None,
      feature_name: None,
    }
  }
}

/// One row returned by internal SQL execution through [`crate::PluginHost::query_sql`].
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PluginSqlRow {
  /// Column values in select-list order.
  pub value_li: Vec<OwnedDatum>,
}

/// Result set returned by internal SQL execution through [`crate::PluginHost::query_sql`].
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PluginSqlResult {
  /// Column names in select-list order.
  pub col_name_li: Vec<Box<str>>,
  /// Column SQL types in select-list order.
  pub col_ty_li: Vec<SqlType>,
  /// Rows returned (empty for DDL/DML without `RETURNING`).
  pub row_li: Vec<PluginSqlRow>,
  /// Affected or returned row count.
  pub affected_row_cnt: u64,
}

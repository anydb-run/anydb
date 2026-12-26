//! Pure declarative descriptors for plugins, manifests, functions, and SQL results.

use core::{fmt, slice};
use std::borrow::Cow;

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

/// One row returned by internal SQL execution through [`crate::PluginHost::exec_sql`].
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PluginSqlRow {
  /// Column values in select-list order.
  pub value_li: Vec<OwnedDatum>,
}

/// Result set returned by internal SQL execution through [`crate::PluginHost::exec_sql`].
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

/// Reusable flat row buffer for set-returning plugin functions.
///
/// Emitting cells directly into one caller-owned [`PluginSetBuf`] avoids
/// per-row `Vec<OwnedDatum>` allocations across large set-returning calls.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PluginSetBuf {
  /// Row-major cell backing storage holding `row_cnt * col_cnt` datums.
  pub cell_li: Vec<OwnedDatum>,
  /// Scratch staging row cleared and filled by streaming emitters before commit.
  pub row_scratch: Vec<OwnedDatum>,
  /// Fixed column width per row (`0` until the first row or [`Self::reset_cols`] sets it).
  pub col_cnt: usize,
  /// Number of materialized rows currently held in [`Self::cell_li`].
  pub row_cnt: usize,
}

impl PluginSetBuf {
  /// Allocates an empty set buffer without pre-reserved storage.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Allocates an empty set buffer pre-sized for `row_cap` rows of width `col_cnt`.
  #[inline]
  #[must_use]
  pub fn with_capacity(row_cap: usize, col_cnt: usize) -> Self {
    Self {
      cell_li: Vec::with_capacity(row_cap.saturating_mul(col_cnt)),
      row_scratch: Vec::with_capacity(col_cnt),
      col_cnt,
      row_cnt: 0,
    }
  }

  /// Clears all rows while retaining backing vector capacities for reuse.
  #[inline]
  pub fn clear(&mut self) {
    self.cell_li.clear();
    self.row_scratch.clear();
    self.col_cnt = 0;
    self.row_cnt = 0;
  }

  /// Clears all rows and pre-declares a fixed column width for incoming rows.
  #[inline]
  pub fn reset_cols(&mut self, col_cnt: usize) {
    self.clear();
    self.col_cnt = col_cnt;
  }

  /// Reserves capacity for at least `additional_rows` rows of width `col_cnt`.
  #[inline]
  pub fn reserve_rows(&mut self, additional_rows: usize, col_cnt: usize) {
    if col_cnt > 0 {
      self
        .cell_li
        .reserve(additional_rows.saturating_mul(col_cnt));
    }
  }

  /// Returns `true` when zero rows have been materialized.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.row_cnt == 0
  }

  /// Returns the number of materialized rows.
  #[inline]
  #[must_use]
  pub const fn row_cnt(&self) -> usize {
    self.row_cnt
  }

  /// Returns the column width of materialized rows (`0` when unset).
  #[inline]
  #[must_use]
  pub const fn col_cnt(&self) -> usize {
    self.col_cnt
  }

  fn ensure_width(&mut self, width: usize) -> PluginResult<()> {
    if width == 0 {
      return Err(PluginErr::InvalidDef(
        "plugin set row must contain at least one column".into(),
      ));
    }
    if self.row_cnt == 0 && self.col_cnt == 0 {
      self.col_cnt = width;
      return Ok(());
    }
    if self.col_cnt != width {
      return Err(PluginErr::InvalidDef(
        format!(
          "plugin set row width mismatch: expected {}, got {width}",
          self.col_cnt
        )
        .into(),
      ));
    }
    Ok(())
  }

  /// Appends a single-column row.
  #[inline]
  pub fn push_row_1(&mut self, col0: OwnedDatum) -> PluginResult<()> {
    self.ensure_width(1)?;
    self.cell_li.push(col0);
    self.row_cnt += 1;
    Ok(())
  }

  /// Appends a two-column row.
  #[inline]
  pub fn push_row_2(&mut self, col0: OwnedDatum, col1: OwnedDatum) -> PluginResult<()> {
    self.ensure_width(2)?;
    self.cell_li.push(col0);
    self.cell_li.push(col1);
    self.row_cnt += 1;
    Ok(())
  }

  /// Appends one row by cloning elements from `row`.
  pub fn push_row_slice(&mut self, row: &[OwnedDatum]) -> PluginResult<()> {
    self.ensure_width(row.len())?;
    self.cell_li.extend_from_slice(row);
    self.row_cnt += 1;
    Ok(())
  }

  /// Appends one row yielded by `row` directly into flat storage.
  pub fn push_row_iter<I>(&mut self, row: I) -> PluginResult<()>
  where
    I: IntoIterator<Item = OwnedDatum>,
  {
    let start = self.cell_li.len();
    self.cell_li.extend(row);
    let width = self.cell_li.len() - start;
    if let Err(err) = self.ensure_width(width) {
      self.cell_li.truncate(start);
      return Err(err);
    }
    self.row_cnt += 1;
    Ok(())
  }

  /// Moves the staged values in [`Self::row_scratch`] into flat storage as one row.
  pub fn push_row_from_scratch(&mut self) -> PluginResult<()> {
    let width = self.row_scratch.len();
    if let Err(err) = self.ensure_width(width) {
      self.row_scratch.clear();
      return Err(err);
    }
    self.cell_li.append(&mut self.row_scratch);
    self.row_cnt += 1;
    Ok(())
  }

  /// Returns one borrowed row slice by zero-based index.
  #[inline]
  #[must_use]
  pub fn row_at(&self, row_idx: usize) -> Option<&[OwnedDatum]> {
    if row_idx >= self.row_cnt || self.col_cnt == 0 {
      return None;
    }
    let start = row_idx.checked_mul(self.col_cnt)?;
    let end = start.checked_add(self.col_cnt)?;
    self.cell_li.get(start..end)
  }

  /// Iterates over all materialized rows as borrowed datum slices.
  #[inline]
  pub fn row_iter(&self) -> slice::ChunksExact<'_, OwnedDatum> {
    if self.col_cnt == 0 {
      [].chunks_exact(1)
    } else {
      self.cell_li.chunks_exact(self.col_cnt)
    }
  }

  /// Converts the flat buffer into owned row vectors (used primarily by tests).
  #[must_use]
  pub fn into_rows(self) -> Vec<Vec<OwnedDatum>> {
    if self.col_cnt == 0 || self.row_cnt == 0 {
      return Vec::new();
    }
    let mut out = Vec::with_capacity(self.row_cnt);
    let mut it = self.cell_li.into_iter();
    for _ in 0..self.row_cnt {
      let mut row = Vec::with_capacity(self.col_cnt);
      for _ in 0..self.col_cnt {
        if let Some(cell) = it.next() {
          row.push(cell);
        }
      }
      out.push(row);
    }
    out
  }

  /// Clones the flat buffer into owned row vectors (used primarily by tests).
  #[must_use]
  pub fn to_rows(&self) -> Vec<Vec<OwnedDatum>> {
    self.row_iter().map(<[OwnedDatum]>::to_vec).collect()
  }
}

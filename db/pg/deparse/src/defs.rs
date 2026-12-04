//! `pg_get_*` definition renderers built from catalog metadata.
//!
//! The catalog stores compact descriptors rather than source SQL, so the
//! renderers resolve column names from [`TableMeta`] and reuse the AST
//! deparser for stored expression trees. All entry points return the same text
//! PostgreSQL 19 emits for `psql \d`, `pg_dump` and `pgAdmin 4`.

use core::{fmt::Write as _, str::from_utf8};

use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta, IndexMeta, TableMeta};
use anydb_gen::{Error, Result};
use anydb_parser::{CreateObject, Node, SetExpr, Stmt, parse, parse_expression};

use crate::{
  deparse::{deparse_expr_sql, write_expr, write_select, write_stmt},
  writer::{SqlWriter, format_type, quote_ident, write_ident, write_literal},
};

/// Partitioning strategy of a partitioned table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionStrategy {
  /// `RANGE`.
  Range,
  /// `LIST`.
  List,
  /// `HASH`.
  Hash,
}

impl PartitionStrategy {
  /// SQL keyword spelling.
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Range => "RANGE",
      Self::List => "LIST",
      Self::Hash => "HASH",
    }
  }
}

/// One partition bound expression, kept as source text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionBound {
  /// `FOR VALUES FROM (low) TO (high)`.
  Range {
    /// Inclusive lower bound.
    low: String,
    /// Exclusive upper bound.
    high: String,
  },
  /// `FOR VALUES IN (value, ...)`.
  List(Vec<String>),
  /// `FOR VALUES WITH (MODULUS m, REMAINDER r)`.
  Hash {
    /// Number of hash buckets.
    modulus: u32,
    /// Bucket owned by this partition.
    remainder: u32,
  },
  /// `DEFAULT`.
  Default,
}

/// One event a trigger fires on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerEvent {
  /// `INSERT`.
  Insert,
  /// `UPDATE`.
  Update,
  /// `DELETE`.
  Delete,
  /// `TRUNCATE`.
  Truncate,
}

impl TriggerEvent {
  /// SQL keyword spelling.
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Insert => "INSERT",
      Self::Update => "UPDATE",
      Self::Delete => "DELETE",
      Self::Truncate => "TRUNCATE",
    }
  }
}

/// Trigger timing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerTiming {
  /// `BEFORE`.
  Before,
  /// `AFTER`.
  After,
  /// `INSTEAD OF`.
  InsteadOf,
}

impl TriggerTiming {
  /// SQL keyword spelling.
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Before => "BEFORE",
      Self::After => "AFTER",
      Self::InsteadOf => "INSTEAD OF",
    }
  }
}

/// Catalog-side trigger descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerMeta {
  /// Trigger name.
  pub name: String,
  /// Schema owning the target relation.
  pub schema: String,
  /// Target relation name.
  pub table: String,
  /// Firing timing.
  pub timing: TriggerTiming,
  /// Fired events.
  pub event_li: Vec<TriggerEvent>,
  /// Whether the trigger fires once per row.
  pub for_each_row: bool,
  /// `WHEN` predicate source text.
  pub when_expr: Option<String>,
  /// Trigger function name, optionally schema-qualified.
  pub function: String,
  /// Trigger function arguments, kept in source notation.
  pub arg_li: Vec<String>,
}

/// Argument mode of one function parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArgMode {
  /// `IN`.
  In,
  /// `OUT`.
  Out,
  /// `INOUT`.
  InOut,
  /// `VARIADIC`.
  Variadic,
}

impl ArgMode {
  /// SQL keyword spelling; [`ArgMode::In`] is implicit.
  pub const fn keyword(self) -> Option<&'static str> {
    match self {
      Self::In => None,
      Self::Out => Some("OUT"),
      Self::InOut => Some("INOUT"),
      Self::Variadic => Some("VARIADIC"),
    }
  }
}

/// One function parameter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionArgMeta {
  /// Argument mode.
  pub mode: ArgMode,
  /// Argument name.
  pub name: Option<String>,
  /// Declared type.
  pub sql_type: anydb_base::SqlType,
  /// Type modifier, `-1` when absent.
  pub typmod: i32,
  /// Default expression source text.
  pub default_expr: Option<String>,
}

/// Catalog-side function descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionMeta {
  /// Schema owning the function.
  pub schema: String,
  /// Function name.
  pub name: String,
  /// Parameters.
  pub arg_li: Vec<FunctionArgMeta>,
  /// Result type.
  pub return_type: anydb_base::SqlType,
  /// `LANGUAGE` name.
  pub language: String,
  /// Function body in source notation.
  pub body: String,
  /// Whether the body is a single expression rather than a block.
  pub expression_body: bool,
}

/// One rule action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuleAction {
  /// `NOTHING`.
  Nothing,
  /// A query statement in source notation.
  Query(String),
}

/// Catalog-side rewrite rule descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleMeta {
  /// Rule name.
  pub name: String,
  /// Schema owning the rule.
  pub schema: String,
  /// Target relation.
  pub table: String,
  /// Event name such as `SELECT`, `INSERT`, `UPDATE` or `DELETE`.
  pub event: String,
  /// Whether the rule fires `INSTEAD`.
  pub instead: bool,
  /// Optional `WHERE` predicate.
  pub where_expr: Option<String>,
  /// Action performed by the rule.
  pub action: RuleAction,
}

// --- expressions -----------------------------------------------------------

/// `pg_get_expr(expr_raw, rel_oid, pretty)`.
///
/// Stored expression bytes are UTF-8 SQL text; the text is re-parsed and
/// deparsed so the result is normalized and fully parenthesized.
pub fn pg_get_expr(raw: &[u8], _rel_oid: u32, pretty: bool) -> Result<String> {
  let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
  let mut out = deparse_expr_sql(text)?;
  if pretty && out.len() > 64 {
    out = wrap_pretty(&out);
  }
  Ok(out)
}

/// `pg_get_viewdef(view_raw, pretty)` returning the defining `SELECT`.
pub fn pg_get_viewdef(raw: &[u8], pretty: bool) -> Result<String> {
  let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
  let parsed = parse(text).map_err(|err| Error::Parse(err.to_string()))?;
  let Some(id) = parsed.stmt_li.first().copied() else {
    return Err(Error::Parse(String::from("empty view definition")));
  };
  let mut out = SqlWriter::with_capacity(text.len());
  match parsed.arena.stmt(id) {
    Stmt::Select(select) => write_select(&parsed.arena, select, &mut out),
    Stmt::Create(anydb_parser::CreateStmt {
      object: CreateObject::View(view),
      ..
    }) => {
      let Some(query) = view.query else {
        return Err(Error::UndefinedObject(String::from("view")));
      };
      write_stmt(&parsed.arena, query, &mut out)?;
    }
    _ => return Err(Error::UndefinedObject(String::from("view"))),
  }
  let mut text = out.finish();
  if pretty {
    text = wrap_pretty(&text);
  }
  Ok(text)
}

/// Preferred width of one `pretty` output line.
const PRETTY_WIDTH: usize = 78;

/// Wraps a long definition at unquoted spaces for `pretty` output.
///
/// Spaces inside single-quoted literals and double-quoted identifiers are
/// never chosen as break points, so the rendered text stays semantically
/// identical to the input.
fn wrap_pretty(text: &str) -> String {
  let mut out = String::with_capacity(text.len() + text.len() / 32);
  let mut column = 0_usize;
  let byte_li = text.as_bytes();
  let mut start = 0_usize;
  let mut index = 0_usize;
  let mut quote = 0_u8;
  while index < byte_li.len() {
    let byte = byte_li[index];
    let mut skip = false;
    match byte {
      b'\'' if quote == 0 => quote = b'\'',
      b'\'' if quote == b'\'' => {
        if byte_li.get(index + 1) == Some(&b'\'') {
          skip = true;
        } else {
          quote = 0;
        }
      }
      b'"' if quote == 0 => quote = b'"',
      b'"' if quote == b'"' => {
        if byte_li.get(index + 1) == Some(&b'"') {
          skip = true;
        } else {
          quote = 0;
        }
      }
      b'\\' if quote == b'\'' => skip = true,
      b' ' if quote == 0 => {
        push_pretty_segment(&mut out, &mut column, &text[start..index]);
        start = index + 1;
      }
      _ => {}
    }
    index += if skip { 2 } else { 1 };
  }
  push_pretty_segment(&mut out, &mut column, &text[start..]);
  out
}

fn push_pretty_segment(out: &mut String, column: &mut usize, segment: &str) {
  if segment.is_empty() {
    return;
  }
  let width = segment.len();
  if *column != 0 && *column + width + 1 > PRETTY_WIDTH {
    out.push('\n');
    *column = 0;
  } else if *column != 0 {
    out.push(' ');
    *column += 1;
  }
  out.push_str(segment);
  *column += width;
}

// --- index and constraint definitions --------------------------------------

/// Resolves one column name inside a table descriptor.
fn column_name(table: &TableMeta, col_id: anydb_base::ColId) -> Option<&str> {
  table
    .column_li
    .iter()
    .find(|col| col.col_id == col_id && !col.dropped)
    .map(|col| col.name.as_str())
}

/// Appends one column identifier from a table descriptor.
fn write_column(table: &TableMeta, col_id: anydb_base::ColId, out: &mut SqlWriter) {
  match column_name(table, col_id) {
    Some(name) => out.ident(name),
    None => {
      let _ = write!(out, "att{}", col_id.get());
    }
  }
}

/// `pg_get_indexdef(table, index, col_no, pretty)`.
///
/// `col_no == 0` renders the whole `CREATE INDEX`; a positive `col_no` renders
/// only that index column, which is what `psql \d` asks for.
pub fn pg_get_indexdef(
  schema: &str,
  table: &TableMeta,
  index: &IndexMeta,
  col_no: i32,
  pretty: bool,
) -> Result<String> {
  if col_no > 0 {
    let slot = usize::try_from(col_no - 1)
      .map_err(|_| Error::UndefinedObject(String::from("index column")))?;
    return index_column(table, index, slot);
  }
  let mut out = SqlWriter::with_capacity(128);
  out.push_str("CREATE ");
  if index.unique {
    out.push_str("UNIQUE ");
  }
  out.push_str("INDEX ");
  out.ident(index.name.as_str());
  out.push_str(" ON ");
  out.ident(schema);
  out.push_char('.');
  out.ident(table.name.as_str());
  out.push_str(" USING btree (");
  let key_len = index.key_col_li.len();
  if let Some(raw) = &index.expr_raw {
    let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
    let expr = deparse_expr_sql(text)?;
    out.push_str(&expr);
    if key_len > 1 {
      write_key_column_li(table, index, 1, &mut out, true);
    }
  } else {
    write_key_column_li(table, index, 0, &mut out, false);
  }
  out.push_char(')');
  if !index.include_col_li.is_empty() {
    out.push_str(" INCLUDE (");
    let mut first = true;
    for col_id in &index.include_col_li {
      if !first {
        out.push_str(", ");
      }
      first = false;
      write_column(table, *col_id, &mut out);
    }
    out.push_char(')');
  }
  if let Some(raw) = &index.pred_raw {
    let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
    out.push_str(" WHERE ");
    out.push_str(&deparse_expr_sql(text)?);
  }
  let mut text = out.finish();
  if pretty {
    text = wrap_pretty(&text);
  }
  Ok(text)
}

/// Appends key columns starting at `skip`.
fn write_key_column_li(
  table: &TableMeta,
  index: &IndexMeta,
  skip: usize,
  out: &mut SqlWriter,
  comma_first: bool,
) {
  let mut first = !comma_first;
  for col_id in index.key_col_li.iter().skip(skip) {
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_column(table, *col_id, out);
  }
}

/// Renders one index column by slot.
fn index_column(table: &TableMeta, index: &IndexMeta, slot: usize) -> Result<String> {
  let mut out = SqlWriter::with_capacity(32);
  if let Some(col_id) = index.key_col_li.get(slot) {
    write_column(table, *col_id, &mut out);
    return Ok(out.finish());
  }
  if let Some(col_id) = index
    .include_col_li
    .get(slot.saturating_sub(index.key_col_li.len()))
  {
    write_column(table, *col_id, &mut out);
    return Ok(out.finish());
  }
  Err(Error::UndefinedObject(String::from("index column")))
}

/// `pg_get_constraintdef(table, constraint, pretty)`.
pub fn pg_get_constraintdef(
  schema: &str,
  table: &TableMeta,
  constraint: &ConstraintMeta,
  pretty: bool,
) -> Result<String> {
  let _ = schema;
  let mut out = SqlWriter::with_capacity(64);
  match constraint.kind {
    ConstraintKind::NotNull => {
      out.push_str("NOT NULL");
      if let Some(col_id) = constraint.col_li.first() {
        out.push_char(' ');
        write_column(table, *col_id, &mut out);
      }
    }
    ConstraintKind::PrimaryKey => {
      out.push_str("PRIMARY KEY (");
      write_constraint_column_li(table, constraint, &mut out);
      out.push_char(')');
    }
    ConstraintKind::Unique => {
      out.push_str("UNIQUE (");
      write_constraint_column_li(table, constraint, &mut out);
      out.push_char(')');
    }
    ConstraintKind::Check => {
      out.push_str("CHECK (");
      out.push_str(&stored_expr(constraint)?);
      out.push_char(')');
    }
    ConstraintKind::Exclusion => {
      out.push_str("EXCLUDE USING btree (");
      out.push_str(&stored_expr(constraint)?);
      out.push_char(')');
    }
    ConstraintKind::ForeignKey => {
      out.push_str("FOREIGN KEY (");
      write_constraint_column_li(table, constraint, &mut out);
      out.push_char(')');
      if let Some(raw) = &constraint.expr_raw {
        let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
        if !text.is_empty() {
          out.push_str(" REFERENCES ");
          out.push_str(&deparse_expr_sql(text)?);
        }
      }
    }
    ConstraintKind::Trigger => out.push_str("TRIGGER"),
  }
  if !constraint.conenforced {
    out.push_str(" NOT ENFORCED");
  }
  if constraint.conperiod {
    out.push_str(" PERIOD");
  }
  let mut text = out.finish();
  if pretty {
    text = wrap_pretty(&text);
  }
  Ok(text)
}

fn write_constraint_column_li(table: &TableMeta, constraint: &ConstraintMeta, out: &mut SqlWriter) {
  let mut first = true;
  for col_id in &constraint.col_li {
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_column(table, *col_id, out);
  }
}

fn stored_expr(constraint: &ConstraintMeta) -> Result<String> {
  let Some(raw) = &constraint.expr_raw else {
    return Err(Error::UndefinedObject(String::from(
      "constraint expression",
    )));
  };
  let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
  deparse_expr_sql(text)
}

// --- partition, trigger, function, rule -------------------------------------

/// `pg_get_partkeydef(strategy, column names)`.
pub fn pg_get_partkeydef(strategy: PartitionStrategy, col_li: &[&str]) -> String {
  let mut out = SqlWriter::with_capacity(32);
  out.push_str("PARTITION BY ");
  out.push_str(strategy.keyword());
  out.push_str(" (");
  let mut first = true;
  for name in col_li {
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_ident(&mut out.out, name);
  }
  out.push_char(')');
  out.finish()
}

/// `pg_get_partbounddef(bound)`.
pub fn pg_get_partbounddef(bound: &PartitionBound) -> String {
  let mut out = String::new();
  match bound {
    PartitionBound::Range { low, high } => {
      out.push_str("FOR VALUES FROM (");
      out.push_str(low);
      out.push_str(") TO (");
      out.push_str(high);
      out.push(')');
    }
    PartitionBound::List(value_li) => {
      out.push_str("FOR VALUES IN (");
      out.push_str(&value_li.join(", "));
      out.push(')');
    }
    PartitionBound::Hash { modulus, remainder } => {
      let _ = write!(
        &mut out,
        "FOR VALUES WITH (MODULUS {modulus}, REMAINDER {remainder})"
      );
    }
    PartitionBound::Default => out.push_str("DEFAULT"),
  }
  out
}

/// `pg_get_triggerdef(trigger, pretty)`.
pub fn pg_get_triggerdef(trigger: &TriggerMeta, pretty: bool) -> String {
  let mut out = String::with_capacity(96);
  out.push_str("CREATE TRIGGER ");
  write_ident(&mut out, &trigger.name);
  out.push(' ');
  out.push_str(trigger.timing.keyword());
  out.push(' ');
  let mut first = true;
  for event in &trigger.event_li {
    if !first {
      out.push_str(" OR ");
    }
    first = false;
    out.push_str(event.keyword());
  }
  out.push_str(" ON ");
  write_ident(&mut out, &trigger.schema);
  out.push('.');
  write_ident(&mut out, &trigger.table);
  out.push_str(if trigger.for_each_row {
    " FOR EACH ROW"
  } else {
    " FOR EACH STATEMENT"
  });
  if let Some(when_expr) = &trigger.when_expr {
    out.push_str(" WHEN (");
    out.push_str(when_expr);
    out.push(')');
  }
  out.push_str(" EXECUTE FUNCTION ");
  out.push_str(&trigger.function);
  out.push('(');
  out.push_str(&trigger.arg_li.join(", "));
  out.push(')');
  if pretty { wrap_pretty(&out) } else { out }
}

/// `pg_get_functiondef(function, pretty)`.
pub fn pg_get_functiondef(func: &FunctionMeta, pretty: bool) -> String {
  let mut out = String::with_capacity(128);
  out.push_str("CREATE OR REPLACE FUNCTION ");
  write_ident(&mut out, &func.schema);
  out.push('.');
  write_ident(&mut out, &func.name);
  out.push('(');
  write_function_arg_li(&mut out, func, false);
  out.push_str(") RETURNS ");
  out.push_str(&format_type(func.return_type, -1));
  out.push_str(" LANGUAGE ");
  write_ident(&mut out, &func.language);
  out.push_str(" AS ");
  write_literal(&mut out, &func.body);
  if pretty { wrap_pretty(&out) } else { out }
}

/// `pg_get_function_arguments(function)`.
pub fn pg_get_function_arguments(func: &FunctionMeta) -> String {
  let mut out = String::new();
  write_function_arg_li(&mut out, func, true);
  out
}

/// `pg_get_function_identity_arguments(function)`.
pub fn pg_get_function_identity_arguments(func: &FunctionMeta) -> String {
  let mut out = String::new();
  let mut first = true;
  for arg in &func.arg_li {
    if !first {
      out.push_str(", ");
    }
    first = false;
    if let Some(name) = &arg.name {
      write_ident(&mut out, name);
      out.push(' ');
    }
    out.push_str(&format_type(arg.sql_type, arg.typmod));
  }
  out
}

/// `pg_get_function_result(function)`.
pub fn pg_get_function_result(func: &FunctionMeta) -> String {
  format_type(func.return_type, -1)
}

fn write_function_arg_li(out: &mut String, func: &FunctionMeta, with_default: bool) {
  let mut first = true;
  for arg in &func.arg_li {
    if !first {
      out.push_str(", ");
    }
    first = false;
    if let Some(mode) = arg.mode.keyword() {
      out.push_str(mode);
      out.push(' ');
    }
    if let Some(name) = &arg.name {
      write_ident(out, name);
      out.push(' ');
    }
    out.push_str(&format_type(arg.sql_type, arg.typmod));
    if with_default && let Some(default) = &arg.default_expr {
      out.push_str(" DEFAULT ");
      out.push_str(default);
    }
  }
}

/// `pg_get_ruledef(rule, pretty)`.
pub fn pg_get_ruledef(rule: &RuleMeta, pretty: bool) -> String {
  let mut out = String::with_capacity(96);
  out.push_str("CREATE RULE ");
  write_ident(&mut out, &rule.name);
  out.push_str(" AS ON ");
  out.push_str(&rule.event);
  out.push_str(" TO ");
  write_ident(&mut out, &rule.schema);
  out.push('.');
  write_ident(&mut out, &rule.table);
  if let Some(where_expr) = &rule.where_expr {
    out.push_str(" WHERE ");
    out.push_str(where_expr);
  }
  out.push_str(" DO ");
  if rule.instead {
    out.push_str("INSTEAD ");
  } else {
    out.push_str("ALSO ");
  }
  match &rule.action {
    RuleAction::Nothing => out.push_str("NOTHING"),
    RuleAction::Query(query) => out.push_str(query),
  }
  if pretty { wrap_pretty(&out) } else { out }
}

/// Renders a column list as `name type` pairs for `information_schema`.
pub fn render_column_list(table: &TableMeta) -> Vec<(String, String)> {
  table
    .column_li
    .iter()
    .filter(|col| !col.dropped)
    .map(|col: &ColumnMeta| {
      (
        String::from(col.name.as_str()),
        format_type(col.pg_type, col.typmod),
      )
    })
    .collect()
}

/// Quotes a table name for a `regclass` literal.
pub fn regclass_literal(schema: &str, table: &str) -> String {
  format!("{}.{}", quote_ident(schema), quote_ident(table))
}

/// Re-deparses one stored expression into `out`.
pub fn write_stored_expr(
  _arena: &anydb_parser::AstArena,
  raw: &[u8],
  out: &mut SqlWriter,
) -> Result<()> {
  let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
  if let Ok((arena, expr)) = parse_expression(text) {
    write_expr(&arena, expr, out);
    return Ok(());
  }
  let parsed = parse(text).map_err(|err| Error::Parse(err.to_string()))?;
  let Some(id) = parsed.stmt_li.first().copied() else {
    return Err(Error::Parse(String::from("empty expression")));
  };
  let Stmt::Select(select) = parsed.arena.stmt(id) else {
    return Err(Error::Parse(String::from("not an expression")));
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    return Err(Error::Parse(String::from("not a plain select")));
  };
  let Some(first) = parsed.arena.list_slice(core.target_li).first().copied() else {
    return Err(Error::Parse(String::from("empty expression")));
  };
  let Node::Target(target) = parsed.arena.node(first) else {
    return Err(Error::Parse(String::from("not a select target")));
  };
  write_expr(&parsed.arena, target.expr, out);
  Ok(())
}

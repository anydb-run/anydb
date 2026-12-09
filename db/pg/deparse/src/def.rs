//! `pg_get_*` definition renderers built from catalog metadata.
//!
//! The catalog stores compact descriptors rather than source SQL, so the
//! renderers resolve column names from [`TableMeta`] and reuse the AST
//! deparser for stored expression trees. All entry points return the same text
//! PostgreSQL 19 emits for `psql \d`, `pg_dump` and `pgAdmin 4`.

use core::str::from_utf8;

use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta, IndexMeta, TableMeta};
use anydb_index::{EXPR_MAGIC, compile_expr, deparse_expr};
use anydb_parser::{ErrorKind, Node, SetExpr, Stmt, parse, parse_expression};

use crate::{
  Error, Result,
  deparse::{deparse_expr_sql, map_parse, write_expr},
  writer::{SqlWriter, format_type, wrap_pretty, write_format_type},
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

/// Parses one expression and appends its SQL form to `out`.
fn write_expr_sql(text: &str, out: &mut SqlWriter) -> Result<()> {
  let (arena, expr) = parse_expression(text).map_err(map_parse)?;
  write_expr(&arena, expr, out)
}

/// Appends stored index expression or predicate bytes (either `EXPR_MAGIC`
/// binary or UTF-8 SQL text) to `out`.
fn write_index_expr_bytes(table: &TableMeta, raw: &[u8], out: &mut SqlWriter) -> Result<()> {
  if raw.starts_with(&EXPR_MAGIC.to_le_bytes()) {
    let slot_col_li = table
      .column_li
      .iter()
      .filter(|col| !col.dropped)
      .map(|col| col.col_id)
      .collect();
    let plan = compile_expr(raw, slot_col_li).map_err(|_| Error::InvalidExpression)?;
    let sql = deparse_expr(&plan, |col_id| column_name(table, col_id).map(String::from))
      .map_err(|_| Error::InvalidExpression)?;
    return write_expr_sql(&sql, out);
  }
  let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
  write_expr_sql(text, out)
}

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
      out.push_str("att");
      out.int(col_id.get());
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
    write_index_expr_bytes(table, raw, &mut out)?;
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
    out.push_str(" WHERE ");
    write_index_expr_bytes(table, raw, &mut out)?;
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
      write_stored_constraint_expr(constraint, &mut out)?;
      out.push_char(')');
    }
    ConstraintKind::Exclusion => {
      out.push_str("EXCLUDE USING btree (");
      write_stored_constraint_expr(constraint, &mut out)?;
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
          write_expr_sql(text, &mut out)?;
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

fn write_stored_constraint_expr(constraint: &ConstraintMeta, out: &mut SqlWriter) -> Result<()> {
  let Some(raw) = &constraint.expr_raw else {
    return Err(Error::UndefinedObject(String::from(
      "constraint expression",
    )));
  };
  let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
  write_expr_sql(text, out)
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
    out.ident(name);
  }
  out.push_char(')');
  out.finish()
}

/// `pg_get_partbounddef(bound)`.
pub fn pg_get_partbounddef(bound: &PartitionBound) -> String {
  let mut out = SqlWriter::new();
  match bound {
    PartitionBound::Range { low, high } => {
      out.push_str("FOR VALUES FROM (");
      out.push_str(low);
      out.push_str(") TO (");
      out.push_str(high);
      out.push_char(')');
    }
    PartitionBound::List(value_li) => {
      out.push_str("FOR VALUES IN (");
      let mut first = true;
      for value in value_li {
        if !first {
          out.push_str(", ");
        }
        first = false;
        out.push_str(value);
      }
      out.push_char(')');
    }
    PartitionBound::Hash { modulus, remainder } => {
      out.push_str("FOR VALUES WITH (MODULUS ");
      out.int(*modulus);
      out.push_str(", REMAINDER ");
      out.int(*remainder);
      out.push_char(')');
    }
    PartitionBound::Default => out.push_str("DEFAULT"),
  }
  out.finish()
}

/// `pg_get_triggerdef(trigger, pretty)`.
pub fn pg_get_triggerdef(trigger: &TriggerMeta, pretty: bool) -> String {
  let mut out = SqlWriter::with_capacity(96);
  out.push_str("CREATE TRIGGER ");
  out.ident(&trigger.name);
  out.push_char(' ');
  out.push_str(trigger.timing.keyword());
  out.push_char(' ');
  let mut first = true;
  for event in &trigger.event_li {
    if !first {
      out.push_str(" OR ");
    }
    first = false;
    out.push_str(event.keyword());
  }
  out.push_str(" ON ");
  out.ident(&trigger.schema);
  out.push_char('.');
  out.ident(&trigger.table);
  out.push_str(if trigger.for_each_row {
    " FOR EACH ROW"
  } else {
    " FOR EACH STATEMENT"
  });
  if let Some(when_expr) = &trigger.when_expr {
    out.push_str(" WHEN (");
    out.push_str(when_expr);
    out.push_char(')');
  }
  out.push_str(" EXECUTE FUNCTION ");
  out.push_str(&trigger.function);
  out.push_char('(');
  let mut first = true;
  for arg in &trigger.arg_li {
    if !first {
      out.push_str(", ");
    }
    first = false;
    out.push_str(arg);
  }
  out.push_char(')');
  let text = out.finish();
  if pretty { wrap_pretty(&text) } else { text }
}

/// `pg_get_functiondef(function, pretty)`.
pub fn pg_get_functiondef(func: &FunctionMeta, pretty: bool) -> String {
  let mut out = SqlWriter::with_capacity(128);
  out.push_str("CREATE OR REPLACE FUNCTION ");
  out.ident(&func.schema);
  out.push_char('.');
  out.ident(&func.name);
  out.push_char('(');
  write_function_arg_li(&mut out, func, false);
  out.push_str(") RETURNS ");
  write_format_type(&mut out, func.return_type, -1);
  out.push_str(" LANGUAGE ");
  out.ident(&func.language);
  out.push_str(" AS ");
  out.literal(&func.body);
  let text = out.finish();
  if pretty { wrap_pretty(&text) } else { text }
}

/// `pg_get_function_arguments(function)`.
pub fn pg_get_function_arguments(func: &FunctionMeta) -> String {
  let mut out = SqlWriter::new();
  write_function_arg_li(&mut out, func, true);
  out.finish()
}

/// `pg_get_function_identity_arguments(function)`.
pub fn pg_get_function_identity_arguments(func: &FunctionMeta) -> String {
  let mut out = SqlWriter::new();
  let mut first = true;
  for arg in &func.arg_li {
    if !first {
      out.push_str(", ");
    }
    first = false;
    if let Some(name) = &arg.name {
      out.ident(name);
      out.push_char(' ');
    }
    write_format_type(&mut out, arg.sql_type, arg.typmod);
  }
  out.finish()
}

/// `pg_get_function_result(function)`.
pub fn pg_get_function_result(func: &FunctionMeta) -> String {
  format_type(func.return_type, -1)
}

fn write_function_arg_li(out: &mut SqlWriter, func: &FunctionMeta, with_default: bool) {
  let mut first = true;
  for arg in &func.arg_li {
    if !first {
      out.push_str(", ");
    }
    first = false;
    if let Some(mode) = arg.mode.keyword() {
      out.push_str(mode);
      out.push_char(' ');
    }
    if let Some(name) = &arg.name {
      out.ident(name);
      out.push_char(' ');
    }
    write_format_type(out, arg.sql_type, arg.typmod);
    if with_default && let Some(default) = &arg.default_expr {
      out.push_str(" DEFAULT ");
      out.push_str(default);
    }
  }
}

/// `pg_get_ruledef(rule, pretty)`.
pub fn pg_get_ruledef(rule: &RuleMeta, pretty: bool) -> String {
  let mut out = SqlWriter::with_capacity(96);
  out.push_str("CREATE RULE ");
  out.ident(&rule.name);
  out.push_str(" AS ON ");
  out.push_str(&rule.event);
  out.push_str(" TO ");
  out.ident(&rule.schema);
  out.push_char('.');
  out.ident(&rule.table);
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
  let text = out.finish();
  if pretty { wrap_pretty(&text) } else { text }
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
  let mut out = SqlWriter::with_capacity(schema.len() + table.len() + 3);
  out.ident(schema);
  out.push_char('.');
  out.ident(table);
  out.finish()
}

/// Re-deparses one stored expression into `out`.
pub fn write_stored_expr(
  _arena: &anydb_parser::AstArena,
  raw: &[u8],
  out: &mut SqlWriter,
) -> Result<()> {
  let text = from_utf8(raw).map_err(|_| Error::InvalidExpression)?;
  match parse_expression(text) {
    Ok((arena, expr)) => return write_expr(&arena, expr, out),
    Err(error) if matches!(error.kind, ErrorKind::Limit) => return Err(Error::DepthLimit),
    Err(_) => {}
  }
  let parsed = parse(text).map_err(map_parse)?;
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
  write_expr(&parsed.arena, target.expr, out)?;
  Ok(())
}

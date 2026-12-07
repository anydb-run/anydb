//! Compiled metadata handed to the shared procedural VM.
//!
//! The executable body itself is a [`RoutineBlock`] produced by the lowering
//! compiler. This module only carries the declared interface, result shape and
//! trigger plumbing that the caller needs before and after a VM run.

use anydb_sql_vm::RoutineBlock;
use hipstr::LocalHipStr;

use crate::ast::{FunctionKind, ParamMode, Volatility};

/// Hard cap on compiler recursion; matches the parser and the shared VM.
pub const MAX_RECURSION_DEPTH: u16 = 256;

/// Prefix reserved for compiler-generated host-expression statements.
///
/// A control character cannot occur in user SQL, so the host adapter can route
/// these statements without inspecting or colliding with real text.
pub const EXPR_MARKER: char = '\u{1}';

/// Marks one scalar expression the host adapter must evaluate.
pub fn host_marker(sql: &str) -> String {
  format!("{EXPR_MARKER}h:{sql}")
}

/// Marks one `LIKE` expression evaluated by the host adapter itself.
pub fn like_marker(case_insensitive: bool, negated: bool) -> String {
  format!(
    "{EXPR_MARKER}l:{}:{}",
    u8::from(case_insensitive),
    u8::from(negated)
  )
}

/// Marks one string-concatenation expression evaluated by the host adapter.
pub fn concat_marker() -> String {
  format!("{EXPR_MARKER}c:")
}

/// Marks a record field read that must fail while the record is unassigned.
pub fn record_marker(field: &str) -> String {
  format!("{EXPR_MARKER}r:{field}")
}

/// Marks one array element read handled by the host adapter.
pub fn array_get_marker() -> String {
  format!("{EXPR_MARKER}a:get")
}

/// Marks one array element write handled by the host adapter.
pub fn array_set_marker() -> String {
  format!("{EXPR_MARKER}a:set")
}

/// Marks one `RAISE` format expansion handled by the host adapter.
pub fn format_marker() -> String {
  format!("{EXPR_MARKER}f:")
}

/// Scalar marker returned by a lowering of `RETURN NEW` in a trigger.
pub const RETURN_NEW_MARKER: &str = "\u{1}new";

/// Scalar marker returned by a lowering of `RETURN OLD` in a trigger.
pub const RETURN_OLD_MARKER: &str = "\u{1}old";

/// One compiled parameter.
#[derive(Debug, Clone)]
pub struct ParamDef {
  /// Declared name, or `None` for an unnamed positional parameter.
  pub name: Option<String>,
  /// Name of the variable the lowering compiler binds in the VM root scope.
  pub var: LocalHipStr<'static>,
  /// Passing mode.
  pub mode: ParamMode,
  /// Declared type text.
  pub type_name: String,
  /// Whether a caller may omit the argument because a default exists.
  pub has_default: bool,
}

/// Declared result shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetKind {
  /// No value.
  Void,
  /// One scalar.
  Scalar,
  /// `SETOF scalar`.
  SetOfScalar,
  /// One record built from `OUT` parameters.
  Record,
  /// `RETURNS TABLE`.
  Table,
  /// `RETURNS trigger` row or statement trigger.
  Trigger,
}

/// One `OUT` / `INOUT` / `RETURNS TABLE` result column.
#[derive(Debug, Clone)]
pub struct OutCol {
  /// Column name.
  pub name: String,
  /// Root-scope variable holding the value.
  pub var: LocalHipStr<'static>,
}

/// One compiled routine lowered to the shared procedural VM.
#[derive(Debug, Clone)]
pub struct CompiledFunction {
  /// Schema-qualified name.
  pub name: String,
  /// Declaration kind.
  pub kind: FunctionKind,
  /// Volatility.
  pub volatility: Volatility,
  /// `STRICT`.
  pub strict: bool,
  /// `SECURITY DEFINER`.
  pub security_definer: bool,
  /// Function-level `SET`.
  pub set_guc: bool,
  /// Parameters in declaration order.
  pub param_li: Vec<ParamDef>,
  /// Result shape.
  pub ret: RetKind,
  /// Result columns.
  pub out_col_li: Vec<OutCol>,
  /// Entry block executed by the shared VM.
  pub block: RoutineBlock,
  /// Original `CREATE` text.
  pub source: String,
  /// Original body text.
  pub body_src: String,
}

impl CompiledFunction {
  /// Number of input parameters, including `VARIADIC`.
  pub fn input_cnt(&self) -> usize {
    self
      .param_li
      .iter()
      .filter(|param| param.mode.is_input())
      .count()
  }

  /// Number of required input parameters before defaults apply.
  pub fn required_cnt(&self) -> usize {
    self
      .param_li
      .iter()
      .filter(|param| param.mode.is_input() && !param.has_default)
      .count()
  }

  /// Whether the function is a set-returning form.
  pub fn is_set(&self) -> bool {
    matches!(self.ret, RetKind::SetOfScalar | RetKind::Table)
  }
}

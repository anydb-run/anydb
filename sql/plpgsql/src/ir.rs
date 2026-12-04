//! Indexed IR shared by the compiler, cache and interpreter.
//!
//! Variables are compile-time slot numbers, expressions live in one arena, and
//! control flow is a flat instruction vector. Execution therefore touches only
//! `Vec` indexing: no name lookup and no tree walking on the hot path.

use anydb_base::OwnedDatum;

use crate::{
  ast::{DiagItem, FunctionKind, ParamMode, RaiseLevel, RaiseOption, Volatility},
  value::{BinOp, UnOp},
};

/// Compile-time variable slot.
pub type SlotId = u16;
/// Expression arena handle.
pub type ExprId = u32;

/// Storage shape of one slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotKind {
  /// One [`OwnedDatum`].
  Scalar,
  /// A row with runtime column names.
  Record,
  /// A one-dimensional array.
  Array,
}

/// One compiled slot.
#[derive(Debug, Clone)]
pub struct SlotDef {
  /// Declared name, absent for compiler temporaries.
  pub name: Option<String>,
  /// Storage shape.
  pub kind: SlotKind,
  /// `CONSTANT` declaration.
  pub constant: bool,
  /// `NOT NULL` declaration.
  pub not_null: bool,
}

/// One compiled parameter.
#[derive(Debug, Clone)]
pub struct ParamDef {
  /// Declared name.
  pub name: Option<String>,
  /// Passing mode.
  pub mode: ParamMode,
  /// Declared type text.
  pub type_name: String,
  /// Slot receiving the value.
  pub slot: SlotId,
  /// Default expression, evaluated when the caller omits the argument.
  pub default: Option<ExprId>,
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
  /// Slot holding the value.
  pub slot: SlotId,
}

/// One compiled embedded statement.
#[derive(Debug, Clone)]
pub struct SqlSpec {
  /// SQL text with `$n` placeholders.
  pub sql: String,
  /// Parameter expressions in placeholder order.
  pub param_li: Vec<ExprId>,
}

/// One assignment destination at runtime.
#[derive(Debug, Clone)]
pub enum Place {
  /// Scalar slot.
  Slot(SlotId),
  /// Record field.
  Field {
    /// Record slot.
    slot: SlotId,
    /// Field name.
    field: Box<str>,
  },
  /// Array element.
  Index {
    /// Array slot.
    slot: SlotId,
    /// Subscript.
    index: ExprId,
  },
  /// Whole record from one result row.
  Record(SlotId),
}

/// Handler condition compiled to an exact class or SQLSTATE.
#[derive(Debug, Clone)]
pub enum HandlerCond {
  /// Exact five-character SQLSTATE.
  Sqlstate(String),
  /// Two-character class prefix.
  Class(String),
  /// `OTHERS`.
  Others,
}

impl HandlerCond {
  /// Whether a raised SQLSTATE is caught by this condition.
  pub fn is_match(&self, sqlstate: &str) -> bool {
    match self {
      Self::Sqlstate(expected) => expected == sqlstate,
      Self::Class(class) => sqlstate.starts_with(class),
      // PostgreSQL never lets OTHERS swallow cancellation or assertion
      // failures.
      Self::Others => !matches!(sqlstate, "57014" | "P0004"),
    }
  }
}

/// Compiled `RAISE`.
#[derive(Debug, Clone)]
pub struct RaiseInstr {
  /// Severity.
  pub level: RaiseLevel,
  /// Bare `RAISE;`.
  pub rethrow: bool,
  /// Literal SQLSTATE from `RAISE SQLSTATE`.
  pub sqlstate: Option<String>,
  /// Format string.
  pub format: Option<ExprId>,
  /// Format arguments.
  pub arg_li: Vec<ExprId>,
  /// `USING` options.
  pub option_li: Vec<(RaiseOption, ExprId)>,
}

/// One IR instruction.
#[derive(Debug, Clone)]
pub enum Instr {
  /// Assign an expression to a place.
  Assign {
    /// Destination.
    target: Place,
    /// Value.
    expr: ExprId,
  },
  /// Enter a `BEGIN` block scope.
  BlockEnter {
    /// Handler entry point, when the block has an `EXCEPTION` section.
    handler: Option<u32>,
    /// Whether this block owns an implicit savepoint.
    savepoint: bool,
    /// Cursor count when the block was entered.
    cursor_base: u16,
  },
  /// Leave a block normally.
  BlockLeave,
  /// Reset one block-local slot to its declaration-time empty state.
  SlotReset(SlotId),
  /// Unconditional jump.
  Jump(u32),
  /// Conditional jump.
  JumpIf {
    /// Condition.
    expr: ExprId,
    /// Destination.
    target: u32,
    /// Jump when true rather than false.
    when_true: bool,
  },
  /// Unwind nested block frames, then jump.
  JumpFrame {
    /// Destination.
    target: u32,
    /// Runtime frames that must remain.
    frame_keep: u16,
    /// Active handler contexts that must remain.
    handler_keep: u16,
  },
  /// Unwind nested block frames when the condition holds, then jump.
  JumpFrameIf {
    /// Condition.
    expr: ExprId,
    /// Destination.
    target: u32,
    /// Runtime frames that must remain.
    frame_keep: u16,
    /// Active handler contexts that must remain.
    handler_keep: u16,
    /// Jump when true rather than false.
    when_true: bool,
  },
  /// Initialise an integer `FOR` loop.
  ForRangeInit {
    /// Loop variable.
    slot: SlotId,
    /// Lower bound.
    lo: ExprId,
    /// Upper bound slot.
    hi: SlotId,
    /// Step slot.
    step: SlotId,
    /// `REVERSE`.
    reverse: bool,
  },
  /// Exit the loop when the bound is exhausted.
  ForRangeCheck {
    /// Loop variable.
    slot: SlotId,
    /// Upper bound.
    hi: SlotId,
    /// Step.
    step: SlotId,
    /// Exit target.
    target: u32,
  },
  /// Advance the loop variable.
  ForRangeNext {
    /// Loop variable.
    slot: SlotId,
    /// Step.
    step: SlotId,
  },
  /// Materialize a static query into a cursor.
  CursorOpen {
    /// Cursor id.
    id: u16,
    /// Record slot receiving each row.
    rec: SlotId,
    /// Query.
    spec: u16,
  },
  /// Materialize a dynamic query into a cursor.
  CursorOpenExecute {
    /// Cursor id.
    id: u16,
    /// Record slot receiving each row.
    rec: SlotId,
    /// SQL text expression.
    sql: ExprId,
    /// `USING` parameters.
    using_li: Vec<ExprId>,
  },
  /// Fetch the next row, jumping to `target` when exhausted.
  CursorNext {
    /// Cursor id.
    id: u16,
    /// Record slot receiving the row.
    rec: SlotId,
    /// Exhausted target.
    target: u32,
  },
  /// Release a cursor.
  CursorClose {
    /// Cursor id.
    id: u16,
  },
  /// Execute a static statement.
  ExecSql {
    /// Statement.
    spec: u16,
    /// `INTO` targets.
    into: Vec<Place>,
    /// `INTO STRICT`.
    strict: bool,
  },
  /// Execute a dynamic statement.
  ExecDynamic {
    /// SQL text expression.
    sql: ExprId,
    /// `USING` parameters.
    using_li: Vec<ExprId>,
    /// `INTO` targets.
    into: Vec<Place>,
    /// `INTO STRICT`.
    strict: bool,
  },
  /// Execute a statement and discard its result.
  Perform {
    /// Statement.
    spec: u16,
  },
  /// Return from the function, optionally with a value.
  ReturnValue {
    /// Scalar result.
    expr: Option<ExprId>,
  },
  /// Append one row to the result set.
  ReturnNext {
    /// Scalar value for `SETOF scalar`.
    expr: Option<ExprId>,
  },
  /// Append a static query's rows to the result set.
  ReturnQuery {
    /// Query.
    spec: u16,
  },
  /// Return a trigger record (`NEW`/`OLD`) or `NULL` (`None`).
  ReturnRecord {
    /// Record slot to return, or `None` for `RETURN NULL`.
    slot: Option<SlotId>,
  },
  /// Append a dynamic query's rows to the result set.
  ReturnQueryExecute {
    /// SQL text expression.
    sql: ExprId,
    /// `USING` parameters.
    using_li: Vec<ExprId>,
  },
  /// Raise or report a condition.
  Raise(RaiseInstr),
  /// `GET DIAGNOSTICS`.
  GetDiag {
    /// `STACKED` rather than `CURRENT`.
    stacked: bool,
    /// Destination/item pairs.
    assign_li: Vec<(Place, DiagItem)>,
  },
  /// Guarded transaction control.
  Commit,
  /// Guarded transaction control.
  Rollback,
  /// Select the handler matching the current diagnostic.
  HandlerMatch {
    /// Conditions.
    cond_li: Vec<HandlerCond>,
    /// Next handler when nothing matches.
    target: u32,
  },
  /// Mark the end of an exception handler.
  HandlerLeave,
}

/// One expression node.
#[derive(Debug, Clone)]
pub enum ExprNode {
  /// Literal.
  Const(OwnedDatum),
  /// Slot value.
  Slot(SlotId),
  /// Record field.
  Field {
    /// Record slot.
    slot: SlotId,
    /// Field name.
    field: Box<str>,
  },
  /// Array element.
  Index {
    /// Array slot.
    slot: SlotId,
    /// Subscript.
    index: ExprId,
  },
  /// Unary operator.
  Unary(UnOp, ExprId),
  /// Binary operator.
  Binary(BinOp, ExprId, ExprId),
  /// `IS [NOT] NULL`.
  IsNull(ExprId, bool),
  /// `IS [NOT] TRUE/FALSE`.
  IsTruth(ExprId, bool, bool),
  /// `IN` list.
  InList {
    /// Input.
    expr: ExprId,
    /// Candidates.
    list: Vec<ExprId>,
    /// `NOT IN`.
    negated: bool,
  },
  /// `BETWEEN`.
  Between {
    /// Input.
    expr: ExprId,
    /// Lower bound.
    lo: ExprId,
    /// Upper bound.
    hi: ExprId,
    /// `NOT BETWEEN`.
    negated: bool,
  },
  /// `LIKE`.
  Like {
    /// Input.
    expr: ExprId,
    /// Pattern.
    pattern: ExprId,
    /// `NOT LIKE`.
    negated: bool,
    /// `ILIKE`.
    case_insensitive: bool,
  },
  /// Expression delegated to the host.
  Host {
    /// SQL text with `$n` placeholders.
    sql: String,
    /// Parameters.
    param_li: Vec<ExprId>,
  },
  /// `CASE` expression.
  Case {
    /// Simple-case operand.
    operand: Option<ExprId>,
    /// Condition/result pairs.
    when_li: Vec<(ExprId, ExprId)>,
    /// Else value.
    else_expr: Option<ExprId>,
  },
}

/// One compiled function.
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
  /// All slots.
  pub slot_li: Vec<SlotDef>,
  /// Instructions.
  pub instr_li: Vec<Instr>,
  /// Expression arena.
  pub expr_li: Vec<ExprNode>,
  /// Embedded statements.
  pub sql_li: Vec<SqlSpec>,
  /// Cursor count.
  pub cursor_cnt: u16,
  /// Implicit `NEW` record slot for `RETURNS trigger`.
  pub trigger_new_slot: Option<SlotId>,
  /// Implicit `OLD` record slot for `RETURNS trigger`.
  pub trigger_old_slot: Option<SlotId>,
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
      .filter(|param| param.mode.is_input() && param.default.is_none())
      .count()
  }

  /// Whether the function is a set-returning form.
  pub fn is_set(&self) -> bool {
    matches!(self.ret, RetKind::SetOfScalar | RetKind::Table)
  }
}

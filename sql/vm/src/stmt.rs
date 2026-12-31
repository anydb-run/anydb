use hipstr::LocalHipStr;

use crate::{
  diagnostic::{Diagnostic, ExceptionWhen},
  expr::{HostOp, RoutineExpr},
  scope::RoutinePlace,
};

/// Storage shape declared by one variable.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum VarKind {
  /// One scalar SQL value.
  #[default]
  Scalar,
  /// One record with the declared field names.
  ///
  /// The VM never adds fields on assignment, so every field place must name an
  /// entry of this list; lowering supplies the canonical (already folded)
  /// spelling.
  Record {
    /// Field names in declaration order.
    field_li: Vec<LocalHipStr<'static>>,
  },
  /// One one-dimensional array.
  Array,
}

/// One variable declaration executed when its block is entered.
#[derive(Debug, Clone, PartialEq)]
pub struct DeclareStmt {
  /// Variable name.
  pub name: LocalHipStr<'static>,
  /// Declared storage shape.
  pub kind: VarKind,
  /// Initial value; `None` means SQL `NULL`.
  pub value: Option<RoutineExpr>,
  /// Whether assignments are rejected.
  pub constant: bool,
  /// Whether an assignment of SQL `NULL` is rejected.
  pub not_null: bool,
}

/// One block of statements with its declarations and exception handlers.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RoutineBlock {
  /// Optional block label used by `EXIT <label>`.
  pub label: Option<LocalHipStr<'static>>,
  /// Declarations executed before the body; failures bypass this block's own
  /// handlers.
  pub decl_li: Vec<DeclareStmt>,
  /// Statements executed in order.
  pub body_li: Vec<RoutineStmt>,
  /// Handlers consulted when a statement raises a condition.
  pub handler_li: Vec<ExceptionHandler>,
}

/// Whether a handler resumes after the failing statement or exits the block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HandlerKind {
  /// `EXCEPTION` / `DECLARE ... HANDLER FOR` exits the block after handling.
  #[default]
  Exit,
  /// MariaDB `DECLARE CONTINUE HANDLER` resumes after the failing statement.
  Continue,
}

/// One exception handler of a block.
#[derive(Debug, Clone, PartialEq)]
pub struct ExceptionHandler {
  /// Resume behaviour after the handler body completes.
  pub kind: HandlerKind,
  /// Conditions caught by this handler.
  pub when: ExceptionWhen,
  /// Handler body.
  pub body: Box<RoutineBlock>,
}

/// One `IF` arm.
#[derive(Debug, Clone, PartialEq)]
pub struct IfBranch {
  /// Arm predicate.
  pub condition: RoutineExpr,
  /// Arm body.
  pub body: Box<RoutineBlock>,
}

/// Payload of an inclusive integer `FOR` loop.
#[derive(Debug, Clone, PartialEq)]
pub struct ForStmt {
  /// Optional loop label.
  pub label: Option<LocalHipStr<'static>>,
  /// Loop variable.
  pub var: LocalHipStr<'static>,
  /// First value.
  pub from: RoutineExpr,
  /// Last value.
  pub to: RoutineExpr,
  /// Optional `BY` step.
  pub step: Option<RoutineExpr>,
  /// Whether the loop counts down.
  pub reverse: bool,
  /// Loop body.
  pub body: Box<RoutineBlock>,
}

/// One `SELECT ... INTO` or `EXECUTE` source.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlSource {
  /// Statement text known at compile time.
  Static(LocalHipStr<'static>),
  /// Statement text produced at run time.
  Dynamic(Box<RoutineExpr>),
}

/// One `INSERT`/`UPDATE`/`DELETE`/`EXECUTE` assignment target.
#[derive(Debug, Clone, PartialEq)]
pub struct ExecuteStmt {
  /// Statement source.
  pub source: SqlSource,
  /// Bound arguments.
  pub arg_li: Vec<RoutineExpr>,
  /// `INTO` targets; a missing row raises `NO_DATA_FOUND` under `strict`.
  pub into_li: Vec<RoutinePlace>,
  /// Whether a statement that affects no row raises an error.
  pub strict: bool,
}

/// One cursor opened by `OPEN`.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenCursorStmt {
  /// Cursor name.
  pub name: LocalHipStr<'static>,
  /// Query source.
  pub source: SqlSource,
  /// Bound query arguments.
  pub arg_li: Vec<RoutineExpr>,
}

/// One `FETCH ... INTO`.
#[derive(Debug, Clone, PartialEq)]
pub struct FetchCursorStmt {
  /// Cursor name.
  pub name: LocalHipStr<'static>,
  /// Target variables or fields.
  pub into_li: Vec<RoutinePlace>,
}

/// One `RETURN NEXT expr` or `RETURN QUERY ...`.
#[derive(Debug, Clone, PartialEq)]
pub struct ReturnQueryStmt {
  /// Query source.
  pub source: SqlSource,
  /// Bound query arguments.
  pub arg_li: Vec<RoutineExpr>,
}

/// One `RETURN NEXT` row.
#[derive(Debug, Clone, PartialEq)]
pub struct ReturnNextStmt {
  /// Row fields in declaration order.
  pub field_li: Vec<RoutineExpr>,
}

/// One `RETURN <record>`.
#[derive(Debug, Clone, PartialEq)]
pub struct ReturnRecordStmt {
  /// Record fields in declaration order.
  pub field_li: Vec<RoutineExpr>,
}

/// Trigger row image selected by `RETURN NEW` or `RETURN OLD`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerImage {
  /// The rewritten `NEW` row.
  New,
  /// The unchanged `OLD` row.
  Old,
}

/// One typed host operation executed as a statement.
///
/// This form carries `OUT` parameter targets and bulk collection results that
/// cannot be expressed as one scalar [`RoutineExpr::HostExpr`].
#[derive(Debug, Clone, PartialEq)]
pub struct HostOpStmt {
  /// Typed operation.
  pub op: HostOp,
  /// Arguments evaluated by the VM before the operation runs.
  pub arg_li: Vec<RoutineExpr>,
  /// Targets receiving every result value, in order.
  pub into_li: Vec<RoutinePlace>,
}

/// Severity of a `RAISE` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RaiseLevel {
  /// `RAISE EXCEPTION`.
  #[default]
  Exception,
  /// `RAISE WARNING`.
  Warning,
  /// `RAISE NOTICE`.
  Notice,
  /// `RAISE INFO`.
  Info,
  /// `RAISE LOG`.
  Log,
  /// `RAISE DEBUG`.
  Debug,
}

/// Message format of one `RAISE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaiseFormat {
  /// Re-raise without a new message.
  Bare,
  /// `RAISE 'message'`.
  Message,
  /// `RAISE SQLSTATE 'xxxxx'`.
  Condition,
  /// `RAISE condition_name`.
  ConditionName,
}

/// One `USING` option of a `RAISE` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaiseOption {
  /// `MESSAGE`.
  Message,
  /// `DETAIL`.
  Detail,
  /// `HINT`.
  Hint,
  /// `ERRCODE`.
  Errcode,
  /// `COLUMN`.
  Column,
  /// `CONSTRAINT`.
  Constraint,
  /// `DATATYPE`.
  Datatype,
  /// `TABLE`.
  Table,
  /// `SCHEMA`.
  Schema,
}

impl RaiseStmt {
  /// Builds an `EXCEPTION` carrying `condition`.
  pub fn exception(condition: Diagnostic) -> Self {
    Self {
      level: RaiseLevel::Exception,
      format: RaiseFormat::Condition,
      condition: Some(condition),
      message: None,
      arg_li: Vec::new(),
      using_li: Vec::new(),
    }
  }
}

/// One `RAISE` statement payload.
#[derive(Debug, Clone, PartialEq)]
pub struct RaiseStmt {
  /// Severity.
  pub level: RaiseLevel,
  /// Message format.
  pub format: RaiseFormat,
  /// Explicit condition carried by `USING` or a named condition.
  pub condition: Option<Diagnostic>,
  /// Message expression for [`RaiseFormat::Message`].
  pub message: Option<RoutineExpr>,
  /// Format arguments applied to `message`.
  pub arg_li: Vec<RoutineExpr>,
  /// `USING` options evaluated when the statement runs.
  pub using_li: Vec<(RaiseOption, RoutineExpr)>,
}

/// One `GET DIAGNOSTICS` field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiagField {
  /// `ROW_COUNT`.
  RowCount,
  /// `PG_ROUTINE_OID`.
  RoutineOid,
  /// `MESSAGE_TEXT`.
  MessageText,
  /// `RETURNED_SQLSTATE`.
  SqlState,
  /// `COLUMN_NAME`.
  ColumnName,
  /// `CONSTRAINT_NAME`.
  ConstraintName,
  /// `TABLE_NAME`.
  TableName,
  /// `SCHEMA_NAME`.
  SchemaName,
  /// `PG_DATATYPE_NAME`.
  DatatypeName,
  /// `PG_EXCEPTION_DETAIL`.
  Detail,
  /// `PG_EXCEPTION_HINT`.
  Hint,
  /// `PG_EXCEPTION_CONTEXT`.
  Context,
}

/// One `GET DIAGNOSTICS` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct GetDiagStmt {
  /// Whether the statement reads `STACKED` rather than `CURRENT`.
  pub stacked: bool,
  /// Requested fields and their targets.
  pub item_li: Vec<(DiagField, RoutinePlace)>,
}

/// One assignment statement.
#[derive(Debug, Clone, PartialEq)]
pub struct AssignStmt {
  /// Assignment target.
  pub place: RoutinePlace,
  /// New value.
  pub value: RoutineExpr,
}

/// One `IF` statement payload.
#[derive(Debug, Clone, PartialEq)]
pub struct IfStmt {
  /// Arms tested in source order.
  pub branch_li: Vec<IfBranch>,
  /// Optional fallback block.
  pub else_block: Option<Box<RoutineBlock>>,
}

/// One condition-controlled loop payload.
#[derive(Debug, Clone, PartialEq)]
pub struct WhileStmt {
  /// Optional loop label.
  pub label: Option<LocalHipStr<'static>>,
  /// Loop predicate.
  pub condition: RoutineExpr,
  /// Loop body.
  pub body: Box<RoutineBlock>,
}

/// One unconditional loop payload.
#[derive(Debug, Clone, PartialEq)]
pub struct LoopStmt {
  /// Optional loop label.
  pub label: Option<LocalHipStr<'static>>,
  /// Loop body.
  pub body: Box<RoutineBlock>,
}

/// One `REPEAT ... UNTIL` loop payload.
///
/// The predicate is tested after every iteration, so the body always runs at
/// least once. `ITERATE` resumes at the predicate, not at the body start.
#[derive(Debug, Clone, PartialEq)]
pub struct RepeatStmt {
  /// Optional loop label.
  pub label: Option<LocalHipStr<'static>>,
  /// Loop body.
  pub body: Box<RoutineBlock>,
  /// Exit predicate evaluated after every iteration.
  pub until: RoutineExpr,
}

/// Statement of the shared procedural control-flow model.
#[derive(Debug, Clone, PartialEq)]
pub enum RoutineStmt {
  /// Assign a new value to an existing variable or field.
  Assign(Box<AssignStmt>),
  /// Conditional execution.
  If(Box<IfStmt>),
  /// Condition-controlled loop.
  While(Box<WhileStmt>),
  /// Unconditional loop terminated by `EXIT`.
  Loop(Box<LoopStmt>),
  /// Post-tested `REPEAT ... UNTIL` loop.
  Repeat(Box<RepeatStmt>),
  /// Inclusive integer `FOR` loop.
  For(Box<ForStmt>),
  /// Leave the innermost loop or the named loop or block.
  Exit {
    /// Optional label.
    label: Option<LocalHipStr<'static>>,
  },
  /// Start the next iteration of the innermost or named loop.
  Continue {
    /// Optional loop label.
    label: Option<LocalHipStr<'static>>,
  },
  /// Leave the routine, optionally producing a value.
  Return(Option<Box<RoutineExpr>>),
  /// Emit one `RETURN NEXT` row.
  ReturnNext(Box<ReturnNextStmt>),
  /// Run one `RETURN QUERY`.
  ReturnQuery(Box<ReturnQueryStmt>),
  /// Return one record.
  ReturnRecord(Box<ReturnRecordStmt>),
  /// Return a trigger row image.
  ReturnTrigger(TriggerImage),
  /// Execute one typed host operation.
  HostOp(Box<HostOpStmt>),
  /// Raise an application condition.
  Raise(Box<RaiseStmt>),
  /// Re-raise the diagnostic captured by the current handler.
  Rethrow,
  /// Execute one SQL statement through the host.
  Execute(Box<ExecuteStmt>),
  /// Open a forward-only cursor through the host.
  OpenCursor(Box<OpenCursorStmt>),
  /// Fetch one row into the listed places.
  FetchCursor(Box<FetchCursorStmt>),
  /// Close an open cursor.
  CloseCursor {
    /// Cursor name.
    name: LocalHipStr<'static>,
  },
  /// Commit the procedure's non-atomic transaction.
  Commit,
  /// Roll back the procedure's non-atomic transaction.
  Rollback,
  /// Read the current diagnostics area.
  GetDiag(Box<GetDiagStmt>),
  /// Nested block with its own frame and handlers.
  Block(Box<RoutineBlock>),
}

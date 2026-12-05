use hipstr::LocalHipStr;

use crate::{
  diagnostic::{Diagnostic, ExceptionWhen},
  expr::RoutineExpr,
};

/// One variable declaration executed when its block is entered.
#[derive(Debug, Clone, PartialEq)]
pub struct DeclareStmt {
  /// Variable name.
  pub name: LocalHipStr<'static>,
  /// Initial value; `None` means SQL `NULL`.
  pub value: Option<RoutineExpr>,
  /// Whether assignments are rejected.
  pub constant: bool,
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

/// Statement of the shared procedural control-flow model.
#[derive(Debug, Clone, PartialEq)]
pub enum RoutineStmt {
  /// Assign a new value to an existing variable.
  Assign {
    /// Variable name.
    name: LocalHipStr<'static>,
    /// New value.
    value: RoutineExpr,
  },
  /// Conditional execution.
  If {
    /// Arms tested in source order.
    branch_li: Vec<IfBranch>,
    /// Optional fallback block.
    else_block: Option<Box<RoutineBlock>>,
  },
  /// Condition-controlled loop.
  While {
    /// Optional loop label.
    label: Option<LocalHipStr<'static>>,
    /// Loop predicate.
    condition: RoutineExpr,
    /// Loop body.
    body: Box<RoutineBlock>,
  },
  /// Unconditional loop terminated by `EXIT`.
  Loop {
    /// Optional loop label.
    label: Option<LocalHipStr<'static>>,
    /// Loop body.
    body: Box<RoutineBlock>,
  },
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
  Return {
    /// Optional return value.
    value: Option<RoutineExpr>,
  },
  /// Raise an application condition.
  Raise(Diagnostic),
  /// Re-raise the diagnostic captured by the current handler.
  Rethrow,
  /// Execute one SQL statement through the host.
  Execute {
    /// SQL text.
    sql: LocalHipStr<'static>,
    /// Bound arguments.
    arg_li: Vec<RoutineExpr>,
  },
  /// Open a forward-only cursor through the host.
  OpenCursor {
    /// Cursor name.
    name: LocalHipStr<'static>,
    /// Query text.
    sql: LocalHipStr<'static>,
    /// Bound arguments.
    arg_li: Vec<RoutineExpr>,
  },
  /// Fetch one row into the listed variables.
  FetchCursor {
    /// Cursor name.
    name: LocalHipStr<'static>,
    /// Target variables.
    into_li: Vec<LocalHipStr<'static>>,
  },
  /// Close an open cursor.
  CloseCursor {
    /// Cursor name.
    name: LocalHipStr<'static>,
  },
  /// Nested block with its own frame and handlers.
  Block(Box<RoutineBlock>),
}

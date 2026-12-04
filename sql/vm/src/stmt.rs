use anydb_base::OwnedDatum;

use crate::{
  diagnostic::{Diagnostic, ExceptionWhen},
  expr::RoutineExpr,
};

/// One block of statements with its exception handlers.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RoutineBlock {
  /// Statements executed in order.
  pub body_li: Vec<RoutineStmt>,
  /// Handlers consulted when a statement raises a condition.
  pub handler_li: Vec<ExceptionHandler>,
}

/// One exception handler of a block.
#[derive(Debug, Clone, PartialEq)]
pub struct ExceptionHandler {
  /// Conditions caught by this handler.
  pub when: ExceptionWhen,
  /// Handler body.
  pub body: RoutineBlock,
}

/// One `IF` arm.
#[derive(Debug, Clone, PartialEq)]
pub struct IfBranch {
  /// Arm predicate.
  pub condition: RoutineExpr,
  /// Arm body.
  pub body: RoutineBlock,
}

/// Statement of the shared procedural control-flow model.
#[derive(Debug, Clone, PartialEq)]
pub enum RoutineStmt {
  /// Declare a variable in the current frame.
  Declare {
    /// Variable name.
    name: String,
    /// Initial value; `None` means SQL `NULL`.
    value: Option<RoutineExpr>,
    /// Whether assignments are rejected.
    constant: bool,
  },
  /// Assign a new value to an existing variable.
  Assign {
    /// Variable name.
    name: String,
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
    label: Option<String>,
    /// Loop predicate.
    condition: RoutineExpr,
    /// Loop body.
    body: Box<RoutineBlock>,
  },
  /// Unconditional loop terminated by `EXIT`.
  Loop {
    /// Optional loop label.
    label: Option<String>,
    /// Loop body.
    body: Box<RoutineBlock>,
  },
  /// Inclusive integer `FOR` loop.
  For {
    /// Optional loop label.
    label: Option<String>,
    /// Loop variable.
    var: String,
    /// First value.
    from: RoutineExpr,
    /// Last value.
    to: RoutineExpr,
    /// Loop body.
    body: Box<RoutineBlock>,
  },
  /// Leave the innermost loop or the named loop.
  Exit {
    /// Optional loop label.
    label: Option<String>,
  },
  /// Start the next iteration of the innermost or named loop.
  Continue {
    /// Optional loop label.
    label: Option<String>,
  },
  /// Leave the routine, optionally producing a value.
  Return {
    /// Optional return value.
    value: Option<RoutineExpr>,
  },
  /// Raise an application condition.
  Raise(Diagnostic),
  /// Execute one SQL statement through the host.
  Execute {
    /// SQL text.
    sql: String,
    /// Bound arguments.
    arg_li: Vec<RoutineExpr>,
  },
  /// Open a forward-only cursor through the host.
  OpenCursor {
    /// Cursor name.
    name: String,
    /// Query text.
    sql: String,
    /// Bound arguments.
    arg_li: Vec<RoutineExpr>,
  },
  /// Fetch one row into the listed variables.
  FetchCursor {
    /// Cursor name.
    name: String,
    /// Target variables.
    into_li: Vec<String>,
  },
  /// Close an open cursor.
  CloseCursor {
    /// Cursor name.
    name: String,
  },
  /// Nested block with its own frame and handlers.
  Block(Box<RoutineBlock>),
}

/// Non-local control flow produced by one statement or block.
#[derive(Debug, Clone, PartialEq)]
pub enum RoutineFlow {
  /// Execution continues with the next statement.
  Normal,
  /// `CONTINUE` targeting an optional loop label.
  Continue(Option<String>),
  /// `EXIT` targeting an optional loop label.
  Exit(Option<String>),
  /// `RETURN` with an optional value.
  Return(Option<OwnedDatum>),
}

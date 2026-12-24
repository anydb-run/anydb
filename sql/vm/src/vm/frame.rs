use core::mem::size_of;

use anydb_base::OwnedDatum;
use hipstr::LocalHipStr;

use crate::{
  Error,
  expr::RoutineExpr,
  stmt::{DeclareStmt, RoutineBlock, RoutineStmt},
};

/// Identity of one live block or loop frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct FrameId(pub(super) u64);

/// One open cursor, bound to the frame that opened it.
pub(super) struct CursorSlot<C> {
  pub(super) name: LocalHipStr<'static>,
  pub(super) owner: FrameId,
  pub(super) cursor: C,
}

/// One statement-level block execution.
pub(super) struct BlockFrame<'a> {
  pub(super) id: FrameId,
  pub(super) block: &'a RoutineBlock,
  pub(super) decl_pc: usize,
  pub(super) body_pc: usize,
  pub(super) diag_base: usize,
  pub(super) in_decl: bool,
  pub(super) savepoint: bool,
  /// Whether this block is currently running one of its own handlers.
  pub(super) handler_active: bool,
  /// Whether releasing this frame re-activates its parent block.
  pub(super) handler_body: bool,
}

impl<'a> BlockFrame<'a> {
  pub(super) const fn new(id: FrameId, block: &'a RoutineBlock, diag_base: usize) -> Self {
    Self {
      id,
      block,
      decl_pc: 0,
      body_pc: 0,
      diag_base,
      in_decl: true,
      savepoint: false,
      handler_active: false,
      handler_body: false,
    }
  }
}

/// Runtime state of one loop.
pub(super) enum LoopState<'a> {
  While {
    condition: &'a RoutineExpr,
    body: &'a RoutineBlock,
  },
  Forever {
    body: &'a RoutineBlock,
  },
  Repeat {
    until: &'a RoutineExpr,
    body: &'a RoutineBlock,
    /// Whether the body has already run at least once.
    entered: bool,
  },
  For(Box<ForState<'a>>),
}

/// Runtime state of one `FOR` loop.
pub(super) struct ForState<'a> {
  pub(super) var: &'a str,
  pub(super) body: &'a RoutineBlock,
  pub(super) started: bool,
  pub(super) finished: bool,
  pub(super) current: i128,
  pub(super) end: i128,
  pub(super) step: i128,
  pub(super) slot: usize,
  pub(super) scope_frame: bool,
}

/// One active loop execution.
pub(super) struct LoopFrame<'a> {
  pub(super) label: Option<&'a str>,
  pub(super) state: LoopState<'a>,
}

/// Explicit execution frame; the interpreter never recurses on the native
/// stack, so deeply nested blocks cannot abort the process.
pub(super) enum Frame<'a> {
  Block(BlockFrame<'a>),
  Loop(LoopFrame<'a>),
}

/// Non-local control flow produced by one statement.
pub(super) enum Flow<'a> {
  Continue(Option<&'a str>),
  Exit(Option<&'a str>),
  Return(Option<OwnedDatum>),
}

/// Result of executing one statement.
pub(super) enum Step<'a> {
  Normal,
  Flow(Flow<'a>),
  NotFound,
}

/// Action selected for the innermost block on one interpreter step.
pub(super) enum BlockAction<'a> {
  Decl(&'a DeclareStmt),
  BeginBody(&'a RoutineBlock),
  Stmt(&'a RoutineStmt),
  Done,
}

/// Finds the target frame for `EXIT` or `CONTINUE`.
pub(super) fn find_target<'a>(
  frame_li: &[Frame<'a>],
  label: Option<&str>,
  continue_only: bool,
) -> Option<usize> {
  for (index, frame) in frame_li.iter().enumerate().rev() {
    match frame {
      Frame::Loop(loop_frame) => {
        if label.is_none() || loop_frame.label == label {
          return Some(index);
        }
      }
      Frame::Block(block_frame) => {
        if continue_only {
          continue;
        }
        if let Some(label) = label
          && block_frame.block.label.as_deref() == Some(label)
        {
          return Some(index);
        }
      }
    }
  }
  None
}

/// Builds the error for a control transfer whose target is not active.
pub(super) fn label_error(label: Option<&str>) -> Error {
  match label {
    Some(label) => Error::UndefinedLabel(LocalHipStr::from(label.to_owned())),
    None => Error::ControlOutsideLoop,
  }
}

const _: [(); 1] = [(); (size_of::<Frame<'static>>() <= 56) as usize];
const _: [(); 1] = [(); (size_of::<RoutineStmt>() <= 48) as usize];
const _: [(); 1] = [(); (size_of::<Error>() <= 32) as usize];

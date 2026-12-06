//! Trigger-engine failures carrying standard SQLSTATE codes.
//!
//! Engine faults live in [`EngineError`] and stay host independent. A caller's
//! own error type crosses the boundary unchanged through [`HostFailure`], so
//! the server layer can turn it into a wire diagnostic without losing type
//! information.

use core::error::Error as CoreError;

use anydb_base::{
  ColId, SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_OBJECT_DEFINITION, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_SYNTAX_ERROR,
};
use hipstr::LocalHipStr;
use thiserror::Error;

use crate::meta::Event;

/// `statement_too_complex`, raised when trigger recursion exceeds
/// `max_stack_depth`.
pub const SQLSTATE_STACK_DEPTH: &str = "54001";
/// `not_null_violation`.
pub const SQLSTATE_NOT_NULL_VIOLATION: &str = "23502";
/// `check_violation`.
pub const SQLSTATE_CHECK_VIOLATION: &str = "23514";
/// `duplicate_column`.
pub const SQLSTATE_DUPLICATE_COLUMN: &str = "42701";

/// Error contract of a trigger host.
///
/// The host owns the surrounding executor error type and knows its SQLSTATE;
/// the engine forwards it untouched inside [`Error::Host`].
pub trait HostFailure: CoreError + 'static {
  /// Standard SQLSTATE code of this failure.
  fn sqlstate(&self) -> &'static str;
}

/// A fault raised by the trigger engine itself.
#[derive(Debug, Error)]
pub enum EngineError {
  /// A trigger called another trigger past the configured depth.
  #[error("stack depth limit exceeded")]
  StackDepthExceeded,
  /// The statement was cancelled while firing triggers.
  #[error("canceling statement due to user request")]
  Canceled,
  /// Two triggers on one relation share a name.
  #[error("trigger \"{0}\" for relation already exists")]
  DuplicateTrigger(LocalHipStr<'static>),
  /// A trigger was registered without a name.
  #[error("trigger name must not be empty")]
  EmptyTriggerName,
  /// A trigger was registered without a firing event.
  #[error("trigger event is not specified")]
  EmptyEventSet,
  /// A trigger was registered without a function.
  #[error("trigger function is not specified")]
  EmptyFunctionName,
  /// `TRUNCATE` cannot fire once per row.
  #[error("TRUNCATE FOR EACH ROW triggers are not supported")]
  RowTruncate,
  /// `INSTEAD OF` only applies per row.
  #[error("INSTEAD OF triggers must be FOR EACH ROW")]
  InsteadOfStatement,
  /// `INSTEAD OF` triggers cannot filter on `WHEN`.
  #[error("INSTEAD OF triggers cannot have WHEN conditions")]
  InsteadOfWhen,
  /// `UPDATE OF` needs an `UPDATE` event.
  #[error("UPDATE OF column list is only allowed for UPDATE triggers")]
  UpdateOfNotUpdate,
  /// `INSTEAD OF` triggers cannot watch a column list.
  #[error("INSTEAD OF triggers cannot have column lists")]
  UpdateOfInsteadOf,
  /// `UPDATE OF` names the same column twice.
  #[error("column \"{0}\" specified more than once")]
  DuplicateColumn(ColId),
  /// Transition tables only exist for `AFTER` triggers.
  #[error("transition table name can only be specified for an AFTER trigger")]
  TransitionNotAfter,
  /// One trigger cannot capture a transition table for several events.
  #[error("transition tables cannot be specified for triggers with more than one event")]
  TransitionMultiEvent,
  /// `TRUNCATE` has no transition rows.
  #[error("TRUNCATE triggers with transition tables are not supported")]
  TransitionTruncate,
  /// `UPDATE OF` and `REFERENCING` cannot be combined.
  #[error("transition tables cannot be specified for triggers with column lists")]
  TransitionColumnList,
  /// `OLD TABLE` is meaningless for `INSERT`.
  #[error("OLD TABLE can only be specified for a DELETE or UPDATE trigger")]
  TransitionOldOnInsert,
  /// `NEW TABLE` is meaningless for `DELETE`.
  #[error("NEW TABLE can only be specified for an INSERT or UPDATE trigger")]
  TransitionNewOnDelete,
  /// `OLD TABLE` and `NEW TABLE` need distinct aliases.
  #[error("OLD TABLE name and NEW TABLE name cannot be the same")]
  TransitionAliasSame,
  /// A transition alias is empty.
  #[error("transition table name must not be empty")]
  TransitionAliasEmpty,
  /// Issue 37 policy: no transition capture on `ON CONFLICT DO UPDATE`.
  #[error("transition tables cannot be used with INSERT ... ON CONFLICT DO UPDATE")]
  TransitionOnConflict,
  /// The statement declared `REFERENCING` but no capture was registered.
  #[error("transition table capture is not registered for this statement")]
  TransitionMissing,
  /// A rewritten row does not match the table shape.
  #[error("invalid row shape: {0}")]
  RowShape(&'static str),
  /// `BEFORE ROW` was asked to fire for an event that has no row image.
  #[error("event {0:?} has no row-level firing")]
  RowEvent(Event),
  /// A `NOT NULL` column became null after a `BEFORE` trigger rewrite.
  #[error("null value in column \"{0}\" violates not-null constraint")]
  NotNullViolation(LocalHipStr<'static>),
  /// A `CHECK` constraint fails on the rewritten row.
  #[error("new row violates check constraint \"{0}\"")]
  CheckViolation(LocalHipStr<'static>),
  /// A transition segment payload is malformed.
  #[error("transition spill: {0}")]
  SpillCodec(&'static str),
  /// The per-transaction command counter would overflow.
  #[error("command counter overflow")]
  CommandIdExhausted,
  /// A relation has too many triggers for the compact dispatch table.
  #[error("too many triggers on one relation")]
  TriggerLimitExceeded,
}

impl EngineError {
  /// Standard SQLSTATE code of this fault.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::StackDepthExceeded => SQLSTATE_STACK_DEPTH,
      Self::Canceled => SQLSTATE_QUERY_CANCELED,
      Self::DuplicateTrigger(_) => SQLSTATE_DUPLICATE_OBJECT,
      Self::EmptyTriggerName
      | Self::EmptyEventSet
      | Self::EmptyFunctionName
      | Self::UpdateOfNotUpdate
      | Self::TransitionAliasEmpty => SQLSTATE_SYNTAX_ERROR,
      Self::DuplicateColumn(_) => SQLSTATE_DUPLICATE_COLUMN,
      Self::TransitionNotAfter
      | Self::TransitionOldOnInsert
      | Self::TransitionNewOnDelete
      | Self::TransitionAliasSame => SQLSTATE_INVALID_OBJECT_DEFINITION,
      Self::RowTruncate
      | Self::InsteadOfStatement
      | Self::InsteadOfWhen
      | Self::UpdateOfInsteadOf
      | Self::TransitionMultiEvent
      | Self::TransitionTruncate
      | Self::TransitionColumnList
      | Self::TransitionOnConflict => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::TransitionMissing | Self::SpillCodec(_) | Self::RowEvent(_) => SQLSTATE_INTERNAL_ERROR,
      Self::RowShape(_) => SQLSTATE_DATATYPE_MISMATCH,
      Self::CommandIdExhausted | Self::TriggerLimitExceeded => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      Self::NotNullViolation(_) => SQLSTATE_NOT_NULL_VIOLATION,
      Self::CheckViolation(_) => SQLSTATE_CHECK_VIOLATION,
    }
  }
}

/// Trigger-engine failure: either a host error or an engine fault.
#[derive(Debug, Error)]
pub enum Error<E: HostFailure> {
  /// The host refused or failed an operation.
  #[error(transparent)]
  Host(E),
  /// The engine itself rejected the operation.
  #[error(transparent)]
  Engine(#[from] EngineError),
}

impl<E: HostFailure> Error<E> {
  /// Standard SQLSTATE code of the failure.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Host(err) => err.sqlstate(),
      Self::Engine(err) => err.sqlstate(),
    }
  }
}

impl<E: HostFailure> From<E> for Error<E> {
  fn from(err: E) -> Self {
    Self::Host(err)
  }
}

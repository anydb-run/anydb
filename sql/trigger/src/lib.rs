//! Row- and statement-level trigger engine for PostgreSQL 19.
//!
//! Firing is driven by the event bitmap on [`TriggerMask`], so a table without
//! triggers pays one bitwise AND per statement. Triggers in one phase run in
//! `tgname` byte order; a `BEFORE` row trigger may rewrite `NEW`, after which
//! the generated-column, `NOT NULL`/`CHECK`, secondary-index and partition
//! routing checks run again. Returning `NULL` from a `BEFORE` row trigger is
//! reported as [`Action::Skip`] and drops the tuple.
//!
//! Transition tables stream through [`anydb_fory`] spill segments instead of
//! buffering an unbounded row set, and replication apply honors
//! [`Enable::Replica`] / [`Enable::Always`] per [`ReplRole`]. Nested firing is
//! bounded by [`StackGuard`] with SQLSTATE `54001`, and [`CommandScope`] keeps
//! a statement from reading its own writes.
//!
//! Transition capture serves `AFTER STATEMENT` and `AFTER ROW` triggers. The
//! executor queues row events and calls `after_row` at statement end with the
//! completed capture, before `AFTER STATEMENT` triggers. The DDL layer rejects
//! row-level capture on partitions and inheritance children.
//!
//! Everything runs on one `hio` reactor: [`TriggerHost`] and
//! [`TransitionSpill`] are `!Send` host services, and the crate uses no locks,
//! atomics or cross-thread channels.

mod codec;
mod command;
mod error;
mod host;
mod meta;
mod row;
mod runner;
mod spill;
mod stack;

pub use command::{CommandId, CommandScope, CommandTracker, visible_to};
pub use error::{
  EngineError, Error, HostFailure, SQLSTATE_CHECK_VIOLATION, SQLSTATE_DUPLICATE_COLUMN,
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_OBJECT_DEFINITION, SQLSTATE_NOT_NULL_VIOLATION,
  SQLSTATE_STACK_DEPTH,
};
pub use host::TriggerHost;
pub use meta::{
  Enable, Event, EventSet, Level, PHASE_CNT, ReplRole, Timing, TransitionName, TriggerMask,
  TriggerMeta, TriggerSet,
};
pub use row::{Action, IndexMutation, RowAction, RowImage, changed_col_li};
pub use runner::TriggerRunner;
pub use spill::{
  DEFAULT_WORK_MEM, SpillHandle, TransitionBuffer, TransitionCapture, TransitionIter,
  TransitionSpill, TransitionTable,
};
pub use stack::{DEFAULT_MAX_STACK_DEPTH, StackGuard, StackToken};

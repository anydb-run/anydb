//! Row- and statement-level trigger engine for SQL engines.
//!
//! Firing is driven by the event bitmap on [`TriggerMask`], so a table without
//! triggers pays one bitwise AND per statement. Triggers in one phase run in the
//! dialect's configured order; a `BEFORE` row trigger may rewrite `NEW`, after which
//! the generated-column, `NOT NULL`/`CHECK`, secondary-index and partition
//! routing checks run again. Returning `NULL` from a `BEFORE` row trigger is
//! reported as [`Action::Skip`] and drops the tuple.
//!
//! Transition tables stream through [`anydb_frame`] spill segments instead of
//! buffering an unbounded row set, and replication apply honors
//! [`Enable::Replica`] / [`Enable::Always`] per [`ReplRole`]. Nested firing is
//! bounded by [`StackGuard`] with SQLSTATE `54001`.
//!
//! Transition capture serves `AFTER STATEMENT` and `AFTER ROW` triggers. The
//! executor queues row events and calls `after_row` at statement end with the
//! completed capture, before `AFTER STATEMENT` triggers. The DDL layer rejects
//! row-level capture on partitions and inheritance children.
//!
//! Everything runs on one `hio` reactor: [`TriggerHost`] and
//! [`TransitionSpill`] are `!Send` host services, and the crate uses no locks,
//! atomics or cross-thread channels.

mod after;
mod codec;
mod error;
mod host;
mod invoke;
mod meta;
mod row;
mod runner;
mod spill;
mod stack;

pub use after::{AfterEvent, AfterQueue, AfterQueueCursor};
pub use error::{EngineError, Error, HostFailure, SQLSTATE_DUPLICATE_COLUMN, SQLSTATE_STACK_DEPTH};
pub use host::TriggerHost;
pub use invoke::{
  ANYDB_INVOKE_FN, DEFAULT_INVOKE_BACKOFF_MS, DEFAULT_INVOKE_MAX_RETRY, INVOKE_OUTBOX_END,
  INVOKE_OUTBOX_PREFIX, InvokeOutboxEntry, invoke_outbox_key, is_anydb_invoke_fn,
  is_anydb_invoke_parts, parse_invoke_path, push_json_str, split_invoke_target,
};
pub use meta::{
  Enable, Event, EventSet, Level, PHASE_CNT, ReplRole, Timing, TransitionName, TriggerMask,
  TriggerMeta, TriggerSet,
};
pub use row::{Action, RowImage, RowView};
pub use runner::{AfterRowInput, TriggerRunner};
pub use spill::{
  DEFAULT_WORK_MEM, SpillHandle, TransitionBuffer, TransitionCapture, TransitionIter,
  TransitionSpill, TransitionTable,
};
pub use stack::{DEFAULT_MAX_STACK_DEPTH, StackGuard, StackToken};

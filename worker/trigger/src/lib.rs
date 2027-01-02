//! Cross-database transactional Outbox, path rule router, and async trigger dispatcher.

#![forbid(unsafe_code)]

mod dispatch;
mod driver;
mod engine;
mod error;
mod outbox;
mod outbox_ops;
mod rule;
mod sink;

pub use dispatch::{DispatchStats, TriggerDispatcher, WorkerInvoker};
pub use driver::{
  StdTriggerClock, StdTriggerWake, TriggerClock, TriggerLoop, TriggerWake, outcome_pad,
};
pub use engine::EngineInvoker;
pub use error::{TriggerErr, TriggerResult};
pub use hio_sync::{AbortSource, AbortToken};
pub use outbox::{KvTriggerOutbox, OutboxClaim, OutboxItem, OutboxTenantHub, TriggerOutbox};
pub use rule::{RuleRouter, TriggerRule};
pub use sink::{SysErrorSink, build_rel_engine, derive_error_id};

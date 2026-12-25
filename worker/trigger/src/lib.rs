//! Cross-database transactional Outbox, path rule router, and async trigger dispatcher.

#![forbid(unsafe_code)]

mod dispatch;
mod driver;
mod engine;
mod error;
mod outbox;
mod rule;
mod sink;

pub use dispatch::{DispatchStats, TriggerDispatcher, WorkerInvoker};
pub use driver::{TriggerClock, TriggerLoop, TriggerWake, outcome_pad};
pub use engine::EngineInvoker;
pub use error::{TriggerErr, TriggerResult};
pub use outbox::{KvTriggerOutbox, OutboxClaim, OutboxItem, OutboxTenantHub, TriggerOutbox};
pub use rule::{RuleRouter, TriggerRule};
pub use sink::SysErrorSink;

//! Cross-database transactional Outbox, path rule router, and async trigger dispatcher.

mod dispatch;
mod driver;
mod engine;
mod error;
mod outbox;
mod rule;

pub use dispatch::{DispatchStats, TriggerDispatcher, WorkerInvoker};
pub use driver::{TriggerClock, TriggerLoop, TriggerWake, outcome_pad};
pub use engine::EngineInvoker;
pub use error::{TriggerErr, TriggerResult};
pub use outbox::{KvTriggerOutbox, OutboxItem, SysErrorSink, SysTriggerOutbox, TriggerOutbox};
pub use rule::{RuleRouter, TriggerRule};

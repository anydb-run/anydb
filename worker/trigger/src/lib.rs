//! Cross-database transactional Outbox, path rule router, and async trigger dispatcher.

mod dispatch;
mod error;
mod outbox;
mod rule;

pub use dispatch::{DispatchStats, TriggerDispatcher, WorkerInvoker};
pub use error::{TriggerErr, TriggerResult};
pub use outbox::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
pub use rule::{RuleRouter, TriggerRule};

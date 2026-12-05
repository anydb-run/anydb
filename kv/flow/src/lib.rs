//! Single-core cooperative flow control for KV scans, coprocessor paging, CDC
//! consumption and the executor above them.
//!
//! Every primitive is built on `hio`: concurrency accounting uses
//! [`hio::sync::Semaphore`], cancellation uses [`hio::sync::AbortToken`],
//! orderly drain uses [`hio::sync::Gate`], and deadlines use
//! [`hio::time::timeout_at`]. This crate adds the domain policy on top: an
//! AIMD window damped by TiKV `HealthFeedback`, platform-agnostic retry
//! classification, and the [`with_budget`] timeout/cancel combinator.

mod error;
mod retry;
mod stream;
mod window;

pub use error::FlowError;
pub use retry::{RetryBackoff, RetryCfg, RetryClass, RetryFailure, run_with_retry};
pub use stream::{bounded_fanout, with_budget};
pub use window::{AdaptiveWindow, HealthSignal, WindowCfg};

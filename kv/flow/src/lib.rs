//! Single-core cooperative flow control for KV scans, coprocessor paging, CDC
//! consumption and the executor above them.
//!
//! Every primitive is built on `hio`: concurrency accounting uses
//! [`hio::sync::Semaphore`], cancellation uses [`hio::sync::AbortToken`], and
//! deadlines use [`hio::time::timeout_at`]. This crate adds the domain policy
//! on top: an AIMD window damped by TiKV `HealthFeedback` and platform-agnostic
//! retry classification with budget-aware timeout and cancellation.

mod error;
mod retry;
mod stream;
mod window;

pub use error::FlowError;
pub use retry::{RetryBackoff, RetryCfg, RetryClass, RetryFailure, run_with_retry};
pub use window::{AdaptiveWindow, WindowCfg};

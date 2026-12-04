//! Single-core cooperative flow control for KV scans, coprocessor paging, CDC
//! consumption and the executor above them.
//!
//! Every primitive is built on `hio`: ordered handoff uses
//! [`hio::sync::mpsc`] and [`hio::sync::oneshot`], concurrency accounting uses
//! [`hio::sync::Semaphore`], cancellation uses [`hio::sync::AbortToken`],
//! orderly drain uses [`hio::sync::Gate`], and deadlines use
//! [`hio::time::timeout_at`]. This crate adds the domain policy on top: an
//! AIMD window damped by TiKV `HealthFeedback`, platform-agnostic retry
//! classification, and deadline-aware stream wrappers.

mod error;
mod retry;
mod stream;
mod window;

pub use error::FlowError;
pub use retry::{RetryBackoff, RetryCfg, RetryClass, RetryFailure, run_with_retry};
pub use stream::{FlowRx, FlowTx, Oneshot, bounded_fanout, flow_channel, oneshot_pair};
pub use window::{AdaptiveWindow, HealthSignal, WindowCfg};

//! Static-dispatch protocol module and event emission SPI contracts.
//!
//! All traits stay per-core `!Send` with explicit `impl Future` returns and
//! compile-time module chaining without `dyn` dispatch.

#![forbid(unsafe_code)]

mod error;
mod event;
mod module;

pub use error::{ProtoErr, ProtoResult};
pub use event::{EventEmitSpi, EventStageReq, EventTxnSink};
pub use module::{EmptyModule, ModuleChain, ServerModule, ServerModuleDesc, ServerModuleSet};

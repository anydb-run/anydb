//! Static-dispatch protocol module, lifecycle destroy, and event emission SPI contracts.
//!
//! All traits stay per-core `!Send` with explicit `impl Future` returns and
//! compile-time module chaining without `dyn` dispatch.

#![forbid(unsafe_code)]

mod destroy;
mod error;
mod event;
mod module;

pub use destroy::DestroyHost;
pub use error::{ProtoErr, ProtoResult};
pub use event::{
  EventEmitSpi, EventStageReq, EventTxnSink, ProtoEvent, ProtoEventEmitter,
};
pub use module::{EmptyModule, ModuleChain, ServerModule, ServerModuleDesc, ServerModuleSet};

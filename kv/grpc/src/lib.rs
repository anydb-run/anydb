//! Single-core gRPC over h2c for TiKV, PD and TiCDC.
//!
//! Every connection is one `hio` reader task and one writer task on the
//! current core. HTTP/2 multiplexing, HTTP field grammar, compression, buffers
//! and channels come from `hio_h2`, `hio_http_base`, `hio_compress`, `hio_buf`
//! and `hio::sync`; no `tokio`, `tonic`, `hyper` or `ring` is involved.

mod batch_mux;
mod error;
mod grpc;
mod h2;
pub mod sched;

pub use batch_mux::BatchCmdMux;
pub use error::{
  GrpcError, GrpcStatus, STATUS_CANCELLED, STATUS_DEADLINE_EXCEEDED, STATUS_OK, STATUS_UNAVAILABLE,
};
pub use grpc::{GrpcChannel, GrpcCompression, GrpcCompressionCfg};
pub use h2::{GrpcReceiver, GrpcSender, H2Cfg};

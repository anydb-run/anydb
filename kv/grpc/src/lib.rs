//! Single-core gRPC over h2c for TiKV, PD and TiCDC.
//!
//! Every connection is one `hio` reader task and one writer task on the
//! current core. HPACK, buffers and channels come from `hio_req`, `hio_buf`
//! and `hio::sync`; no `tokio`, `tonic`, `hyper` or `ring` is involved.

mod batch_mux;
mod error;
mod grpc;
mod h2;
pub mod sched;

pub use batch_mux::BatchCmdMux;
pub use error::{
  GrpcError, GrpcStatus, STATUS_CANCELLED, STATUS_DEADLINE_EXCEEDED, STATUS_OK, STATUS_UNAVAILABLE,
  STATUS_UNKNOWN,
};
pub use grpc::{
  DEFAULT_GZIP_LEVEL, DEFAULT_GZIP_MIN_BYTE_CNT, DEFAULT_MAX_DECODE_BYTE_CNT, GrpcCallOpt,
  GrpcChannel, GrpcCompression, GrpcCompressionCfg, WireEncoding,
};
pub use h2::{GrpcReceiver, GrpcSender, GrpcStream, H2Cfg, H2CoreConn};

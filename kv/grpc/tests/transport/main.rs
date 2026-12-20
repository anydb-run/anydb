//! HTTP/2 and gRPC behaviour against an in-memory mock transport.

mod batch;
mod batch_budget;
mod encoding;
mod gzip;
#[path = "../../../../dev/kv_mock/tests/support/mock_pair.rs"]
mod mock_io;
mod r22p4_batch_fast_path;
mod r23p5_mux_wake;
mod stream;
mod support;
mod unary;

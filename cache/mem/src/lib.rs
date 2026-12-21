//! Per-core `!Send` byte-bounded S3-FIFO memory cache resistant to scan pollution.

mod s3fifo;

pub use s3fifo::S3Fifo;

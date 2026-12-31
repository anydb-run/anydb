//! Shared HTTP byte grammar for every protocol layer.
//!
//! The tables and scanners in this crate are identical for HTTP/1.1, HTTP/2 and
//! HTTP/3, so they live here instead of in any one protocol crate. It builds on
//! `hio_buf` for reusable buffers, `hio_compress` for content-coding grammar and
//! `fearless_simd` for runtime-dispatched byte scanners.

pub mod field;
pub mod grammar;
pub mod huffman;
pub mod prefix_int;
pub mod range;
pub mod vocab;

mod simd;

pub use range::{
  RangeError, format_content_range, format_unsatisfied_content_range, parse_byte_range,
  parse_copy_source_range,
};

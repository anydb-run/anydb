//! Streaming PostgreSQL `COPY` binary, text, and CSV wire codec.
//!
//! Provides zero-runtime framing, escaping, and reusable-buffer decoding shared
//! across SQL execution, streaming `COPY`, and logical replication.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod binary;
mod csv;
mod error;
mod text;
mod write;

pub use binary::{BinaryField, BinaryHeader, BinaryReader, BinaryWriter};
pub use error::{Error, Result};
pub use text::{CopyField, TextCopyDecoder, TextCopyOpt, TextRowBuf};
pub use write::{write_copy_row, write_csv_field, write_text_field};

/// 11-byte signature opening every PostgreSQL binary `COPY` stream.
pub const PG_COPY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

/// Fixed length in bytes of the binary `COPY` header before any extension area.
pub const PG_COPY_HEADER_LEN: usize = 19;

/// Critical flag mask of the binary `COPY` header (`bits 16..=31`, rejecting unsupported flags including `WITH OIDS`).
pub const COPY_CRITICAL_FLAG_MASK: u32 = 0xFFFF_0000;

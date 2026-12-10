//! Compact binary codecs shared by schema and document rows.
//!
//! Reading reuses [`anydb_base::WireReader`] so every length-prefixed or
//! truncated field has exactly one bounds-checked implementation. Writing goes
//! through [`anydb_base::WireWriter`], whose length prefix rejects a value that
//! cannot be addressed by a `u32` instead of truncating the header.

pub(crate) use anydb_base::WireReader as Reader;
use anydb_base::{WireReader, strinc};

use crate::error::{Error, Result};

/// Page size shared by chunked batch gets and prefix scans.
pub(crate) const SCAN_PAGE: u32 = 1_024;

/// Returns the exclusive upper bound of one logical prefix.
pub(crate) fn prefix_end(prefix: &[u8]) -> Result<Vec<u8>> {
  strinc(prefix).ok_or_else(|| Error::Corrupt(Box::from("prefix upper bound overflow")))
}

/// Reads one length-prefixed UTF-8 string.
#[inline]
pub(crate) fn read_str(reader: &mut WireReader<'_>) -> Result<Box<str>> {
  Ok(Box::from(reader.str_ref()?))
}

/// Reads one length-prefixed key as boxed bytes.
#[inline]
pub(crate) fn read_key(reader: &mut WireReader<'_>) -> Result<Box<[u8]>> {
  Ok(Box::from(reader.raw()?))
}

/// Encodes a normalized finite number with `-0.0` collapsed to `+0.0`.
#[inline]
pub(crate) fn norm_float(value: f64) -> f64 {
  if value == 0.0 { 0.0 } else { value }
}

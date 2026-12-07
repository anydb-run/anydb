//! Valkey 9 RESP2/RESP3 wire framing.
//!
//! The crate owns the byte-level dialect only: it decodes a receive buffer into
//! borrowed [`RespFrame`] values and encodes replies into `hio_buf` buffers.
//! Command dispatch, inline handling and authentication live in
//! `anydb_valkey_server`.

#![cfg_attr(docsrs, feature(doc_cfg))]

use anydb_base::EngineKind;

mod error;
mod frame;

pub use error::{Error, Result};
pub use frame::{
  CRLF, MAX_DEPTH, RespArray, RespDecoder, RespFrame, RespMap, RespMapEntry, RespVersion, encode,
  encode_vec,
};

/// Default Valkey listener port (`6379`).
pub const DEFAULT_PORT: u16 = EngineKind::Valkey.default_port();

/// Maximum inline command length accepted by the server.
pub const INLINE_MAX_BYTES: usize = 64 * 1024;

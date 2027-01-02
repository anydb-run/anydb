//! Valkey 9 RESP2/RESP3 wire framing.
//!
//! The crate owns the byte-level dialect only: it decodes a receive buffer into
//! borrowed [`RespFrame`] values, encodes replies into `hio_buf` buffers,
//! splits inline command lines, recognizes the core connection commands,
//! carries the generated Valkey 9.2.2 command catalogue and the official
//! error replies. Command dispatch, storage and authentication live in
//! `anydb_valkey_engine`.

#![cfg_attr(docsrs, feature(doc_cfg))]

use anydb_spi_type::EngineId;

mod command;
mod command_table;
mod error;
mod frame;
mod frame_cmd;
mod inline;
pub mod reply;
mod scan;

pub use command::{AuthArg, AuthPair, CmdArgLi, HelloArg};
pub use command_table::{
  AclCatFlags, COMMAND_SPEC_TABLE, ChannelFlags, ChannelSpec, CmdFlags, CommandSpec, DbIdArgs,
  KeyBeginSearch, KeyFind, KeySpec, KeySpecFlags, command_spec, command_spec_const,
  command_spec_sub,
};
pub use error::{Error, Result};
pub use frame::{
  CRLF, MAX_AGGREGATE_LEN, MAX_BULK_LEN, MAX_DEPTH, RespArray, RespCmdCursor, RespDecoder,
  RespFrame, RespMap, RespMapEntry, RespVersion, encode, encode_vec, format_i64, format_u64,
};
pub use frame_cmd::CmdLimit;
pub use inline::{CmdArg, Request, RequestCursor, RequestDecoder, parse_inline};
pub use reply::{
  ErrReply, put_array_len, put_attribute_len, put_bignum, put_blob_error, put_bool, put_bulk,
  put_busy, put_busygroup, put_busykey, put_double, put_err_code, put_err_msg, put_err_reply,
  put_error, put_integer, put_loading, put_map_len, put_misconf, put_noauth, put_noperm,
  put_noproto, put_null, put_ok, put_pong, put_push_len, put_queued, put_reply_frame,
  put_reply_frame_limited, put_set_len, put_simple, put_verbatim, put_wrongtype,
};
pub use scan::{find_byte, find_cr_or_lf, find_crlf};

/// Default Valkey listener port (`6379`).
pub const DEFAULT_PORT: u16 = EngineId::VALKEY_DEFAULT_PORT;

/// Maximum inline command length accepted by the server.
pub const INLINE_MAX_BYTES: usize = 64 * 1024;

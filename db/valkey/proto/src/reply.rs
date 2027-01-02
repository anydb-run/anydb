//! Official Valkey error catalogue and RESP2/RESP3 reply writers.
//!
//! The writers mirror the `addReply*` family of Valkey: a RESP3-only shape is
//! downgraded when the session negotiated RESP2, unlike the strict
//! [`crate::encode`] path that rejects such a frame. Error bodies match the
//! shared replies created in `server.c` byte for byte.

use core::result::Result as CoreResult;

use hio_buf::LocalBufMut;
use zmij::Buffer as ZmijBuffer;

use crate::{
  error::{Error, Result},
  frame::{
    CRLF, MAX_DEPTH, RespFrame, RespMap, RespVersion, format_double_text, put_agg_len,
    put_bulk_len, put_double_text, put_i64, reject_crlf, validate_bignum, validate_verbatim,
  },
};

/// Fixed error bodies shared by the Valkey command implementations.
///
/// [`Self::body`] returns the wire text without the leading `-` and the
/// trailing CRLF, so `-<body>\r\n` is the complete reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrReply {
  /// Generic `-ERR`.
  Err,
  /// `-ERR no such key`.
  NoKey,
  /// `-ERR syntax error`.
  Syntax,
  /// `-ERR source and destination objects are the same`.
  SameObject,
  /// `-ERR index out of range`.
  OutOfRange,
  /// `-WRONGTYPE Operation against a key holding the wrong kind of value`.
  WrongType,
  /// `-NOSCRIPT No matching script.`.
  NoScript,
  /// `-MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.`.
  MasterDown,
  /// `-READONLY You can't write against a read only replica.`.
  ReadOnly,
  /// `-NOAUTH Authentication required.`.
  NoAuth,
  /// `-OOM command not allowed when used memory > 'maxmemory'.`.
  Oom,
  /// `-EXECABORT Transaction discarded because of previous errors.`.
  ExecAbort,
  /// `-NOREPLICAS Not enough good replicas to write.`.
  NoReplica,
  /// `-BUSYKEY Target key name already exists.`.
  BusyKey,
  /// `-NOPROTO unsupported protocol version`.
  NoProto,
  /// `-CROSSSLOT Keys in request don't hash to the same slot`.
  CrossSlot,
  /// `-TRYAGAIN Multiple keys request during rehashing of slot`.
  TryAgain,
  /// `-NOMASTERLINK Can't SYNC while not connected with my master`.
  NoMasterLink,
}

impl ErrReply {
  /// Error text without the leading `-` and the trailing CRLF.
  #[must_use]
  pub const fn body(self) -> &'static [u8] {
    match self {
      Self::Err => b"ERR",
      Self::NoKey => b"ERR no such key",
      Self::Syntax => b"ERR syntax error",
      Self::SameObject => b"ERR source and destination objects are the same",
      Self::OutOfRange => b"ERR index out of range",
      Self::WrongType => b"WRONGTYPE Operation against a key holding the wrong kind of value",
      Self::NoScript => b"NOSCRIPT No matching script.",
      Self::MasterDown => {
        b"MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'."
      }
      Self::ReadOnly => b"READONLY You can't write against a read only replica.",
      Self::NoAuth => b"NOAUTH Authentication required.",
      Self::Oom => b"OOM command not allowed when used memory > 'maxmemory'.",
      Self::ExecAbort => b"EXECABORT Transaction discarded because of previous errors.",
      Self::NoReplica => b"NOREPLICAS Not enough good replicas to write.",
      Self::BusyKey => b"BUSYKEY Target key name already exists.",
      Self::NoProto => b"NOPROTO unsupported protocol version",
      Self::CrossSlot => b"CROSSSLOT Keys in request don't hash to the same slot",
      Self::TryAgain => b"TRYAGAIN Multiple keys request during rehashing of slot",
      Self::NoMasterLink => b"NOMASTERLINK Can't SYNC while not connected with my master",
    }
  }
}

/// Writes one fixed error reply.
pub fn put_err_reply(out: &mut LocalBufMut, reply: ErrReply) -> Result<()> {
  out.put_u8(b'-');
  out.put_slice(reply.body());
  out.put_slice(CRLF);
  Ok(())
}

/// Writes `-<code> <msg>\r\n`; the space is omitted when `msg` is empty.
pub fn put_err_code(out: &mut LocalBufMut, code: &[u8], msg: &[u8]) -> Result<()> {
  reject_crlf(code)?;
  reject_crlf(msg)?;
  out.put_u8(b'-');
  out.put_slice(code);
  if !msg.is_empty() {
    out.put_u8(b' ');
    out.put_slice(msg);
  }
  out.put_slice(CRLF);
  Ok(())
}

/// Writes a generic `-ERR <msg>\r\n`.
pub fn put_err_msg(out: &mut LocalBufMut, msg: &[u8]) -> Result<()> {
  put_err_code(out, b"ERR", msg)
}

/// Writes `-WRONGTYPE Operation against a key holding the wrong kind of value`.
pub fn put_wrongtype(out: &mut LocalBufMut) -> Result<()> {
  put_err_reply(out, ErrReply::WrongType)
}

/// Writes `-NOAUTH Authentication required.`.
pub fn put_noauth(out: &mut LocalBufMut) -> Result<()> {
  put_err_reply(out, ErrReply::NoAuth)
}

/// Writes `-NOPERM <msg>`.
pub fn put_noperm(out: &mut LocalBufMut, msg: &[u8]) -> Result<()> {
  put_err_code(out, b"NOPERM", msg)
}

/// Writes `-BUSYKEY Target key name already exists.`.
pub fn put_busykey(out: &mut LocalBufMut) -> Result<()> {
  put_err_reply(out, ErrReply::BusyKey)
}

/// Writes `-NOPROTO unsupported protocol version`.
pub fn put_noproto(out: &mut LocalBufMut) -> Result<()> {
  put_err_reply(out, ErrReply::NoProto)
}

/// Writes `-BUSY <msg>`.
pub fn put_busy(out: &mut LocalBufMut, msg: &[u8]) -> Result<()> {
  put_err_code(out, b"BUSY", msg)
}

/// Writes `-BUSYGROUP <msg>`.
pub fn put_busygroup(out: &mut LocalBufMut, msg: &[u8]) -> Result<()> {
  put_err_code(out, b"BUSYGROUP", msg)
}

/// Writes `-MISCONF <msg>`.
pub fn put_misconf(out: &mut LocalBufMut, msg: &[u8]) -> Result<()> {
  put_err_code(out, b"MISCONF", msg)
}

/// Writes `-LOADING <name> is loading the dataset in memory`.
pub fn put_loading(out: &mut LocalBufMut, name: &[u8]) -> Result<()> {
  reject_crlf(name)?;
  out.put_slice(b"-LOADING ");
  out.put_slice(name);
  out.put_slice(b" is loading the dataset in memory");
  out.put_slice(CRLF);
  Ok(())
}

/// Writes a simple string frame.
pub fn put_simple(out: &mut LocalBufMut, raw: &[u8]) -> Result<()> {
  reject_crlf(raw)?;
  out.put_u8(b'+');
  out.put_slice(raw);
  out.put_slice(CRLF);
  Ok(())
}

/// Writes a simple error frame whose body is already complete.
pub fn put_error(out: &mut LocalBufMut, raw: &[u8]) -> Result<()> {
  reject_crlf(raw)?;
  out.put_u8(b'-');
  out.put_slice(raw);
  out.put_slice(CRLF);
  Ok(())
}

/// Writes a signed integer frame.
pub fn put_integer(out: &mut LocalBufMut, value: i64) -> Result<()> {
  out.put_u8(b':');
  put_i64(value, out);
  out.put_slice(CRLF);
  Ok(())
}

/// Writes a bulk string, or a null bulk string for `None`.
pub fn put_bulk(out: &mut LocalBufMut, value: Option<&[u8]>) -> Result<()> {
  match value {
    Some(raw) => {
      out.put_u8(b'$');
      put_bulk_len(raw.len(), out)?;
      out.put_slice(CRLF);
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    None => out.put_slice(b"$-1\r\n"),
  }
  Ok(())
}

/// Writes the dialect's null: `_\r\n` under RESP3, `$-1\r\n` under RESP2.
pub fn put_null(out: &mut LocalBufMut, version: RespVersion) -> Result<()> {
  match version {
    RespVersion::Resp3 => out.put_slice(b"_\r\n"),
    RespVersion::Resp2 => out.put_slice(b"$-1\r\n"),
  }
  Ok(())
}

/// Writes a boolean, downgrading to `:1` / `:0` under RESP2.
pub fn put_bool(out: &mut LocalBufMut, version: RespVersion, value: bool) -> Result<()> {
  match version {
    RespVersion::Resp3 => out.put_slice(if value { b"#t\r\n" } else { b"#f\r\n" }),
    RespVersion::Resp2 => put_integer(out, if value { 1 } else { 0 })?,
  }
  Ok(())
}

/// Writes a double, downgrading to a bulk string under RESP2.
pub fn put_double(out: &mut LocalBufMut, version: RespVersion, value: f64) -> Result<()> {
  match version {
    RespVersion::Resp3 => {
      out.put_u8(b',');
      put_double_text(value, out);
      out.put_slice(CRLF);
      Ok(())
    }
    RespVersion::Resp2 => {
      let mut buf = ZmijBuffer::new();
      put_bulk(out, Some(format_double_text(value, &mut buf)))
    }
  }
}

/// Writes a big number, downgrading to a bulk string under RESP2.
pub fn put_bignum(out: &mut LocalBufMut, version: RespVersion, raw: &[u8]) -> Result<()> {
  reject_crlf(raw)?;
  validate_bignum(raw)?;
  match version {
    RespVersion::Resp3 => {
      out.put_u8(b'(');
      out.put_slice(raw);
      out.put_slice(CRLF);
      Ok(())
    }
    RespVersion::Resp2 => put_bulk(out, Some(raw)),
  }
}

/// Writes a verbatim string, downgrading to a bulk string under RESP2.
///
/// The RESP2 fallback drops the `fmt:` prefix, matching Valkey's
/// `addReplyVerbatim`.
pub fn put_verbatim(out: &mut LocalBufMut, version: RespVersion, raw: &[u8]) -> Result<()> {
  validate_verbatim(raw)?;
  match version {
    RespVersion::Resp3 => {
      out.put_u8(b'=');
      put_bulk_len(raw.len(), out)?;
      out.put_slice(CRLF);
      out.put_slice(raw);
      out.put_slice(CRLF);
      Ok(())
    }
    // RESP2 has no verbatim type: Valkey's `addReplyVerbatim` drops the
    // three-byte format tag and its colon, keeping only the body.
    RespVersion::Resp2 => {
      let body = raw.get(4..).ok_or(Error::Length)?;
      put_bulk(out, Some(body))
    }
  }
}

/// Writes a blob error, downgrading to a simple error under RESP2.
///
/// The RESP2 fallback turns CR and LF into spaces because a simple error is
/// a single line.
pub fn put_blob_error(out: &mut LocalBufMut, version: RespVersion, raw: &[u8]) -> Result<()> {
  match version {
    RespVersion::Resp3 => {
      out.put_u8(b'!');
      put_bulk_len(raw.len(), out)?;
      out.put_slice(CRLF);
      out.put_slice(raw);
      out.put_slice(CRLF);
      Ok(())
    }
    // RESP2 errors are single-line, so CR and LF become spaces instead of
    // terminating the error early and injecting another frame.
    RespVersion::Resp2 => {
      out.put_u8(b'-');
      for &byte in raw {
        out.put_u8(if byte == b'\r' || byte == b'\n' {
          b' '
        } else {
          byte
        });
      }
      out.put_slice(CRLF);
      Ok(())
    }
  }
}

/// Writes an array header, or a null array for `None`.
pub fn put_array_len(out: &mut LocalBufMut, len: Option<usize>) -> Result<()> {
  match len {
    Some(cnt) => {
      out.put_u8(b'*');
      put_agg_len(cnt, out)?;
      out.put_slice(CRLF);
    }
    None => out.put_slice(b"*-1\r\n"),
  }
  Ok(())
}

/// Writes a map header, downgrading to a flat array under RESP2.
pub fn put_map_len(out: &mut LocalBufMut, version: RespVersion, len: Option<usize>) -> Result<()> {
  match (version, len) {
    (RespVersion::Resp3, Some(cnt)) => {
      out.put_u8(b'%');
      put_agg_len(cnt, out)?;
      out.put_slice(CRLF);
    }
    (RespVersion::Resp3, None) => out.put_slice(b"%-1\r\n"),
    (RespVersion::Resp2, Some(cnt)) => {
      let item_cnt = cnt.checked_mul(2).ok_or(Error::Length)?;
      out.put_u8(b'*');
      put_agg_len(item_cnt, out)?;
      out.put_slice(CRLF);
    }
    (RespVersion::Resp2, None) => out.put_slice(b"*-1\r\n"),
  }
  Ok(())
}

/// Writes a set header, downgrading to an array under RESP2.
pub fn put_set_len(out: &mut LocalBufMut, version: RespVersion, len: Option<usize>) -> Result<()> {
  match (version, len) {
    (RespVersion::Resp3, Some(cnt)) => {
      out.put_u8(b'~');
      put_agg_len(cnt, out)?;
      out.put_slice(CRLF);
    }
    (RespVersion::Resp3, None) => out.put_slice(b"~-1\r\n"),
    (RespVersion::Resp2, Some(cnt)) => {
      out.put_u8(b'*');
      put_agg_len(cnt, out)?;
      out.put_slice(CRLF);
    }
    (RespVersion::Resp2, None) => out.put_slice(b"*-1\r\n"),
  }
  Ok(())
}

/// Writes a push header, downgrading to an array under RESP2.
pub fn put_push_len(out: &mut LocalBufMut, version: RespVersion, len: usize) -> Result<()> {
  out.put_u8(match version {
    RespVersion::Resp3 => b'>',
    RespVersion::Resp2 => b'*',
  });
  put_agg_len(len, out)?;
  out.put_slice(CRLF);
  Ok(())
}

/// Writes an attribute header; RESP2 has no attributes and emits nothing.
pub fn put_attribute_len(out: &mut LocalBufMut, version: RespVersion, len: usize) -> Result<()> {
  if version == RespVersion::Resp3 {
    out.put_u8(b'|');
    put_agg_len(len, out)?;
    out.put_slice(CRLF);
  }
  Ok(())
}

/// Writes `+OK\r\n`.
pub fn put_ok(out: &mut LocalBufMut) -> Result<()> {
  put_simple(out, b"OK")
}

/// Writes `+PONG\r\n`.
pub fn put_pong(out: &mut LocalBufMut) -> Result<()> {
  put_simple(out, b"PONG")
}

/// Writes `+QUEUED\r\n`.
pub fn put_queued(out: &mut LocalBufMut) -> Result<()> {
  put_simple(out, b"QUEUED")
}

/// Writes one decoded/script reply frame, downgrading RESP3 variants under RESP2.
///
/// Nesting is capped at [`MAX_DEPTH`] like the decoder, so a hostile or
/// accidental deep frame returns [`Error::Depth`] instead of overflowing the
/// stack. Any error rolls the buffer back to the length it had on entry, so a
/// failed write never leaves a half-written frame in front of the caller's
/// earlier bytes.
pub fn put_reply_frame(
  out: &mut LocalBufMut,
  frame: &RespFrame<'_>,
  version: RespVersion,
) -> Result<()> {
  let _ = put_reply_frame_limited(out, frame, version, usize::MAX)?;
  Ok(())
}

/// Writes one reply frame in a single pass while enforcing `max_bytes`.
///
/// Returns `Ok(true)` when the complete frame fit within `max_bytes`, or
/// `Ok(false)` after truncating `out` back to its entry length when encoding
/// would exceed `max_bytes`. Protocol errors also roll back `out`.
pub fn put_reply_frame_limited(
  out: &mut LocalBufMut,
  frame: &RespFrame<'_>,
  version: RespVersion,
  max_bytes: usize,
) -> Result<bool> {
  let bound = WriteBound {
    start: out.len(),
    max_bytes,
  };
  match put_reply_frame_depth(out, frame, version, 0, bound) {
    Ok(()) => Ok(true),
    Err(LimitStop::Oversize) => {
      out.truncate(bound.start);
      Ok(false)
    }
    Err(LimitStop::Proto(err)) => {
      out.truncate(bound.start);
      Err(err)
    }
  }
}

#[derive(Clone, Copy)]
struct WriteBound {
  start: usize,
  max_bytes: usize,
}

impl WriteBound {
  #[inline]
  fn check_written(self, out: &LocalBufMut) -> CoreResult<(), LimitStop> {
    if out.len().saturating_sub(self.start) > self.max_bytes {
      Err(LimitStop::Oversize)
    } else {
      Ok(())
    }
  }

  #[inline]
  fn check_add(self, out: &LocalBufMut, add: usize) -> CoreResult<(), LimitStop> {
    if add > self.max_bytes
      || out.len().saturating_sub(self.start).saturating_add(add) > self.max_bytes
    {
      Err(LimitStop::Oversize)
    } else {
      Ok(())
    }
  }
}

enum LimitStop {
  Oversize,
  Proto(Error),
}

impl From<Error> for LimitStop {
  fn from(err: Error) -> Self {
    Self::Proto(err)
  }
}

fn put_reply_frame_depth(
  out: &mut LocalBufMut,
  frame: &RespFrame<'_>,
  version: RespVersion,
  depth: usize,
  bound: WriteBound,
) -> CoreResult<(), LimitStop> {
  if depth > MAX_DEPTH {
    return Err(LimitStop::Proto(Error::Depth));
  }
  match frame {
    RespFrame::Simple(raw) => {
      bound.check_add(out, raw.len().saturating_add(3))?;
      put_simple(out, raw)?;
    }
    RespFrame::Error(raw) => {
      bound.check_add(out, raw.len().saturating_add(3))?;
      put_error(out, raw)?;
    }
    RespFrame::Integer(val) => {
      put_integer(out, *val)?;
      bound.check_written(out)?;
    }
    RespFrame::Bulk(raw) => {
      if let Some(body) = raw {
        bound.check_add(out, body.len().saturating_add(6))?;
      } else {
        bound.check_add(out, 5)?;
      }
      put_bulk(out, *raw)?;
      bound.check_written(out)?;
    }
    RespFrame::Null => {
      put_null(out, version)?;
      bound.check_written(out)?;
    }
    RespFrame::Bool(val) => {
      put_bool(out, version, *val)?;
      bound.check_written(out)?;
    }
    RespFrame::Double(val) => {
      put_double(out, version, *val)?;
      bound.check_written(out)?;
    }
    RespFrame::BigNumber(raw) => {
      bound.check_add(out, raw.len().saturating_add(3))?;
      put_bignum(out, version, raw)?;
      bound.check_written(out)?;
    }
    RespFrame::Verbatim(raw) => {
      let body_len = if version == RespVersion::Resp3 {
        raw.len()
      } else {
        raw.len().saturating_sub(4)
      };
      bound.check_add(out, body_len.saturating_add(6))?;
      put_verbatim(out, version, raw)?;
      bound.check_written(out)?;
    }
    RespFrame::BlobError(raw) => {
      bound.check_add(out, raw.len().saturating_add(3))?;
      put_blob_error(out, version, raw)?;
      bound.check_written(out)?;
    }
    RespFrame::Array(None) => {
      put_array_len(out, None)?;
      bound.check_written(out)?;
    }
    RespFrame::Array(Some(item_li)) => {
      put_frame_seq(out, item_li, version, depth, bound)?;
    }
    RespFrame::Set(None) => {
      put_set_len(out, version, None)?;
      bound.check_written(out)?;
    }
    RespFrame::Set(Some(item_li)) => {
      put_set_len(out, version, Some(item_li.len()))?;
      bound.check_written(out)?;
      put_frame_item_li(out, item_li, version, depth, bound)?;
    }
    RespFrame::Map(None) => {
      put_map_len(out, version, None)?;
      bound.check_written(out)?;
    }
    RespFrame::Map(Some(pair_li)) => {
      put_map_len(out, version, Some(pair_li.len()))?;
      bound.check_written(out)?;
      put_frame_pair_li(out, pair_li, version, depth, bound)?;
    }
    RespFrame::Push(item_li) => {
      put_push_len(out, version, item_li.len())?;
      bound.check_written(out)?;
      put_frame_item_li(out, item_li, version, depth, bound)?;
    }
    RespFrame::Attribute(pair_li) => {
      put_attribute_len(out, version, pair_li.len())?;
      bound.check_written(out)?;
      if version == RespVersion::Resp3 {
        put_frame_pair_li(out, pair_li, version, depth, bound)?;
      }
    }
  }
  Ok(())
}

fn put_frame_seq(
  out: &mut LocalBufMut,
  item_li: &[RespFrame<'_>],
  version: RespVersion,
  depth: usize,
  bound: WriteBound,
) -> CoreResult<(), LimitStop> {
  put_array_len(out, Some(item_li.len()))?;
  bound.check_written(out)?;
  put_frame_item_li(out, item_li, version, depth, bound)
}

fn put_frame_item_li(
  out: &mut LocalBufMut,
  item_li: &[RespFrame<'_>],
  version: RespVersion,
  depth: usize,
  bound: WriteBound,
) -> CoreResult<(), LimitStop> {
  for item in item_li {
    put_reply_frame_depth(out, item, version, depth + 1, bound)?;
  }
  Ok(())
}

fn put_frame_pair_li(
  out: &mut LocalBufMut,
  pair_li: &RespMap<'_>,
  version: RespVersion,
  depth: usize,
  bound: WriteBound,
) -> CoreResult<(), LimitStop> {
  for (key, value) in pair_li {
    put_reply_frame_depth(out, key, version, depth + 1, bound)?;
    put_reply_frame_depth(out, value, version, depth + 1, bound)?;
  }
  Ok(())
}

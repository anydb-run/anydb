//! RESP2/RESP3 push frame representation, sizing, and wire encoding for Pub/Sub.

use std::rc::Rc;

use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{
  self as proto, RespVersion, put_bulk, put_integer, put_null, put_pong, put_push_len,
};
use hio_buf::LocalBufMut;
use proto::Error;

const KIND_SUBSCRIBE: &[u8] = b"subscribe";
const KIND_UNSUBSCRIBE: &[u8] = b"unsubscribe";
const KIND_PSUBSCRIBE: &[u8] = b"psubscribe";
const KIND_PUNSUBSCRIBE: &[u8] = b"punsubscribe";
const KIND_MESSAGE: &[u8] = b"message";
const KIND_PMESSAGE: &[u8] = b"pmessage";
const KIND_PONG: &[u8] = b"pong";

const PUBSUB_HELP_LINES: &[&[u8]] = &[
  b"PUBSUB <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
  b"CHANNELS [<pattern>]",
  b"    Return the currently active channels matching a <pattern> (default: '*').",
  b"NUMPAT",
  b"    Return number of subscriptions to patterns.",
  b"NUMSUB [<channel> ...]",
  b"    Return the number of subscribers for the specified channels, excluding",
  b"    pattern subscriptions(default: no channels).",
  b"HELP",
  b"    Prints this help.",
];

/// Owned Pub/Sub push frame shared cheaply across subscribers via `Rc<[u8]>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PubSubFrame {
  Subscribe {
    channel: Rc<[u8]>,
    count: usize,
  },
  Unsubscribe {
    channel: Option<Rc<[u8]>>,
    count: usize,
  },
  Psubscribe {
    pattern: Rc<[u8]>,
    count: usize,
  },
  Punsubscribe {
    pattern: Option<Rc<[u8]>>,
    count: usize,
  },
  Message {
    channel: Rc<[u8]>,
    payload: Rc<[u8]>,
  },
  Pmessage {
    pattern: Rc<[u8]>,
    channel: Rc<[u8]>,
    payload: Rc<[u8]>,
  },
}

fn digits_len(mut value: u64) -> usize {
  let mut digits = 1;
  while value >= 10 {
    value /= 10;
    digits += 1;
  }
  digits
}

fn header_len(count: usize) -> usize {
  1_usize
    .saturating_add(digits_len(count as u64))
    .saturating_add(2)
}

fn bulk_len(body: usize) -> usize {
  header_len(body).saturating_add(body).saturating_add(2)
}

fn null_len(version: RespVersion) -> usize {
  if version == RespVersion::Resp3 { 3 } else { 5 }
}

fn opt_bulk_len(raw: Option<&[u8]>, version: RespVersion) -> usize {
  raw.map_or_else(|| null_len(version), |bytes| bulk_len(bytes.len()))
}

fn int_len(value: usize) -> usize {
  1_usize
    .saturating_add(digits_len(value as u64))
    .saturating_add(2)
}

fn to_count_i64(count: usize) -> proto::Result<i64> {
  i64::try_from(count).map_err(|_| Error::Length)
}

fn put_opt_bulk(
  out: &mut LocalBufMut,
  raw: Option<&[u8]>,
  version: RespVersion,
) -> proto::Result<()> {
  match raw {
    Some(bytes) => put_bulk(out, Some(bytes)),
    None => put_null(out, version),
  }
}

impl PubSubFrame {
  /// Returns the exact encoded wire byte length under `version`.
  #[must_use]
  pub fn encoded_len(&self, version: RespVersion) -> usize {
    match self {
      Self::Subscribe { channel, count } => header_len(3)
        .saturating_add(bulk_len(KIND_SUBSCRIBE.len()))
        .saturating_add(bulk_len(channel.len()))
        .saturating_add(int_len(*count)),
      Self::Unsubscribe { channel, count } => header_len(3)
        .saturating_add(bulk_len(KIND_UNSUBSCRIBE.len()))
        .saturating_add(opt_bulk_len(channel.as_deref(), version))
        .saturating_add(int_len(*count)),
      Self::Psubscribe { pattern, count } => header_len(3)
        .saturating_add(bulk_len(KIND_PSUBSCRIBE.len()))
        .saturating_add(bulk_len(pattern.len()))
        .saturating_add(int_len(*count)),
      Self::Punsubscribe { pattern, count } => header_len(3)
        .saturating_add(bulk_len(KIND_PUNSUBSCRIBE.len()))
        .saturating_add(opt_bulk_len(pattern.as_deref(), version))
        .saturating_add(int_len(*count)),
      Self::Message { channel, payload } => header_len(3)
        .saturating_add(bulk_len(KIND_MESSAGE.len()))
        .saturating_add(bulk_len(channel.len()))
        .saturating_add(bulk_len(payload.len())),
      Self::Pmessage {
        pattern,
        channel,
        payload,
      } => header_len(4)
        .saturating_add(bulk_len(KIND_PMESSAGE.len()))
        .saturating_add(bulk_len(pattern.len()))
        .saturating_add(bulk_len(channel.len()))
        .saturating_add(bulk_len(payload.len())),
    }
  }

  /// Conservative protocol-independent byte budget used for subscriber queue limits.
  ///
  /// Uses RESP2 sizing because RESP2 null bulk (`$-1\r\n`) is never shorter than
  /// RESP3 null (`_\r\n`), and all other elements share identical wire lengths.
  #[must_use]
  pub fn budget_bytes(&self) -> usize {
    self.encoded_len(RespVersion::Resp2)
  }

  /// Encodes this frame as a RESP3 push (`>`) or RESP2 array (`*`).
  ///
  /// Rolls back `out` to its entry length on error so callers never observe a
  /// partial frame.
  pub fn encode_into(&self, out: &mut LocalBufMut, version: RespVersion) -> proto::Result<()> {
    let start = out.len();
    if let Err(err) = self.encode_inner(out, version) {
      out.truncate(start);
      return Err(err);
    }
    Ok(())
  }

  fn encode_inner(&self, out: &mut LocalBufMut, version: RespVersion) -> proto::Result<()> {
    match self {
      Self::Subscribe { channel, count } => {
        put_push_len(out, version, 3)?;
        put_bulk(out, Some(KIND_SUBSCRIBE))?;
        put_bulk(out, Some(channel))?;
        put_integer(out, to_count_i64(*count)?)
      }
      Self::Unsubscribe { channel, count } => {
        put_push_len(out, version, 3)?;
        put_bulk(out, Some(KIND_UNSUBSCRIBE))?;
        put_opt_bulk(out, channel.as_deref(), version)?;
        put_integer(out, to_count_i64(*count)?)
      }
      Self::Psubscribe { pattern, count } => {
        put_push_len(out, version, 3)?;
        put_bulk(out, Some(KIND_PSUBSCRIBE))?;
        put_bulk(out, Some(pattern))?;
        put_integer(out, to_count_i64(*count)?)
      }
      Self::Punsubscribe { pattern, count } => {
        put_push_len(out, version, 3)?;
        put_bulk(out, Some(KIND_PUNSUBSCRIBE))?;
        put_opt_bulk(out, pattern.as_deref(), version)?;
        put_integer(out, to_count_i64(*count)?)
      }
      Self::Message { channel, payload } => {
        put_push_len(out, version, 3)?;
        put_bulk(out, Some(KIND_MESSAGE))?;
        put_bulk(out, Some(channel))?;
        put_bulk(out, Some(payload))
      }
      Self::Pmessage {
        pattern,
        channel,
        payload,
      } => {
        put_push_len(out, version, 4)?;
        put_bulk(out, Some(KIND_PMESSAGE))?;
        put_bulk(out, Some(pattern))?;
        put_bulk(out, Some(channel))?;
        put_bulk(out, Some(payload))
      }
    }
  }
}

/// Encodes `PING [message]` for a client that currently holds subscriptions.
///
/// Under RESP2 Valkey responds with the 2-element array `["pong", message]`;
/// under RESP3 normal `+PONG` / bulk reply semantics apply.
pub fn encode_subscribed_ping(
  out: &mut LocalBufMut,
  version: RespVersion,
  arg: Option<&[u8]>,
) -> proto::Result<()> {
  let start = out.len();
  let res = if version == RespVersion::Resp2 {
    put_push_len(out, version, 2)
      .and_then(|()| put_bulk(out, Some(KIND_PONG)))
      .and_then(|()| put_bulk(out, Some(arg.unwrap_or_default())))
  } else {
    match arg {
      Some(msg) => put_bulk(out, Some(msg)),
      None => put_pong(out),
    }
  };
  if let Err(err) = res {
    out.truncate(start);
    return Err(err);
  }
  Ok(())
}

/// Returns the `PUBSUB HELP` reply describing the implemented subcommands.
#[must_use]
pub fn pubsub_help_reply() -> Reply {
  Reply::Array(
    PUBSUB_HELP_LINES
      .iter()
      .map(|line| Reply::Bulk((*line).to_vec()))
      .collect(),
  )
}

//! RESP2/RESP3 invalidation push frame representation and `TRACKINGINFO` reply.

use std::rc::Rc;

use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{
  self as proto, RespVersion, put_array_len, put_bulk, put_null, put_push_len,
};
use hio_buf::LocalBufMut;

const KIND_INVALIDATE: &[u8] = b"invalidate";

/// Owned invalidation push frame delivered to a tracking client or its redirect target.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrackingFrame {
  /// Specific keys invalidated (`["invalidate", [k1, k2, ...]]`).
  Keys(Vec<Rc<[u8]>>),
  /// Full cache invalidation (`["invalidate", null]`, `*-1` in RESP2, `_` in RESP3).
  All,
}

/// Snapshot returned by `CLIENT TRACKINGINFO`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrackingInfo {
  pub enabled: bool,
  pub bcast: bool,
  pub optin: bool,
  pub optout: bool,
  pub caching_override: Option<bool>,
  pub noloop: bool,
  pub broken_redirect: bool,
  pub redirect_id: i64,
  pub prefixes: Vec<Vec<u8>>,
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

fn null_array_len(version: RespVersion) -> usize {
  if version == RespVersion::Resp3 { 3 } else { 5 }
}

impl TrackingFrame {
  /// Returns `true` when this frame invalidates the entire client cache.
  #[inline]
  #[must_use]
  pub const fn is_all(&self) -> bool {
    matches!(self, Self::All)
  }

  /// Returns the exact encoded wire byte length under `version`.
  #[must_use]
  pub fn encoded_len(&self, version: RespVersion) -> usize {
    let base = header_len(2).saturating_add(bulk_len(KIND_INVALIDATE.len()));
    match self {
      Self::All => base.saturating_add(null_array_len(version)),
      Self::Keys(keys) => {
        let mut total = base.saturating_add(header_len(keys.len()));
        for key in keys {
          total = total.saturating_add(bulk_len(key.len()));
        }
        total
      }
    }
  }

  /// Conservative protocol-independent byte budget used for bounded queues.
  ///
  /// Uses RESP2 sizing because RESP2 null array (`*-1\r\n`) is longer than
  /// RESP3 null (`_\r\n`), and all other elements share identical lengths.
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
    put_push_len(out, version, 2)?;
    put_bulk(out, Some(KIND_INVALIDATE))?;
    match self {
      Self::All => match version {
        RespVersion::Resp3 => put_null(out, version),
        RespVersion::Resp2 => put_array_len(out, None),
      },
      Self::Keys(keys) => {
        put_array_len(out, Some(keys.len()))?;
        for key in keys {
          put_bulk(out, Some(key))?;
        }
        Ok(())
      }
    }
  }
}

/// Builds the Valkey 9.2.2 `CLIENT TRACKINGINFO` reply.
///
/// Encodes as a 3-entry map in RESP3 (`%3`) and a flat 6-element array in RESP2
/// (`*6`), with `flags` as a RESP3 set (RESP2 array), `redirect` as an integer,
/// and `prefixes` as an array of bulk strings.
#[must_use]
pub fn tracking_info_reply(info: &TrackingInfo) -> Reply {
  let mut flags = Vec::with_capacity(4);
  if info.enabled {
    flags.push(Reply::Bulk(b"on".to_vec()));
  } else {
    flags.push(Reply::Bulk(b"off".to_vec()));
  }
  if info.bcast {
    flags.push(Reply::Bulk(b"bcast".to_vec()));
  }
  if info.optin {
    flags.push(Reply::Bulk(b"optin".to_vec()));
  }
  if info.optout {
    flags.push(Reply::Bulk(b"optout".to_vec()));
  }
  if info.optin && info.caching_override == Some(true) {
    flags.push(Reply::Bulk(b"caching-yes".to_vec()));
  }
  if info.optout && info.caching_override == Some(false) {
    flags.push(Reply::Bulk(b"caching-no".to_vec()));
  }
  if info.noloop {
    flags.push(Reply::Bulk(b"noloop".to_vec()));
  }
  if info.broken_redirect {
    flags.push(Reply::Bulk(b"broken_redirect".to_vec()));
  }
  let prefixes = info
    .prefixes
    .iter()
    .map(|prefix| Reply::Bulk(prefix.clone()))
    .collect();
  Reply::Map(vec![
    (Reply::Bulk(b"flags".to_vec()), Reply::Set(flags)),
    (
      Reply::Bulk(b"redirect".to_vec()),
      Reply::Integer(info.redirect_id),
    ),
    (Reply::Bulk(b"prefixes".to_vec()), Reply::Array(prefixes)),
  ])
}

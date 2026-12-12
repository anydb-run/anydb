//! `SLOWLOG GET|LEN|RESET` over one per-core ring buffer.
//!
//! The active loop measures every command and records the ones that exceed
//! [`SLOWLOG_THRESHOLD_US`]. The ring has a fixed capacity, so a hot key can
//! never grow this core's memory, and no entry ever crosses a core or node
//! boundary.

use core::str::from_utf8;
use std::{
  collections::VecDeque,
  net::SocketAddr,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_valkey_proto::{CmdArg, put_array_len, put_bulk, put_err_msg, put_integer, put_ok};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;

use crate::{
  command::SessionControl, error::Result, login_reply::clamp_i64, server::ValkeyServer,
  session::ValkeySession,
};

/// Default ring capacity of one worker core.
pub const SLOWLOG_CAP: usize = 128;
/// Default execution time that marks one command as slow, in microseconds.
pub const SLOWLOG_THRESHOLD_US: u64 = 10_000;
/// Largest argument count retained by one entry.
pub const SLOWLOG_ARG_MAX_CNT: usize = 32;
/// Largest argument payload retained by one entry.
pub const SLOWLOG_ARG_MAX_BYTE: usize = 128;
/// Default number of entries returned by `SLOWLOG GET`.
pub const SLOWLOG_GET_DEFAULT_CNT: usize = 10;

/// One recorded slow command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlowEntry {
  /// Monotonic entry identifier.
  pub id: u64,
  /// Unix time at which the command finished, in seconds.
  pub timestamp_sec: u64,
  /// Unix sub-second part at which the command finished, in microseconds.
  pub timestamp_usec: u32,
  /// Measured execution time in microseconds.
  pub duration_us: u64,
  /// Command name and trimmed arguments.
  pub arg_li: Vec<Vec<u8>>,
  /// Peer address of the issuing connection.
  pub client_addr: Option<SocketAddr>,
  /// Client name of the issuing connection.
  pub client_name: String,
}

/// Fixed-capacity ring of slow commands of one worker core.
#[derive(Debug)]
pub(crate) struct SlowLog {
  entry_li: VecDeque<SlowEntry>,
  next_id: u64,
}

impl SlowLog {
  /// Builds an empty ring.
  pub(crate) fn new() -> Self {
    Self {
      entry_li: VecDeque::with_capacity(SLOWLOG_CAP),
      next_id: 0,
    }
  }

  /// Records one command that exceeded the threshold.
  pub(crate) fn record(
    &mut self,
    session: &ValkeySession,
    arg_li: &[CmdArg<'_>],
    duration_us: u64,
  ) {
    let Some(entry) = slow_entry(self.next_id, session, arg_li, duration_us) else {
      return;
    };
    self.next_id = self.next_id.saturating_add(1);
    if self.entry_li.len() == SLOWLOG_CAP {
      self.entry_li.pop_front();
    }
    self.entry_li.push_back(entry);
  }

  /// Number of recorded entries.
  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.entry_li.len()
  }

  /// Newest entries first, limited to `cnt`.
  pub(crate) fn get(&self, cnt: usize) -> impl Iterator<Item = &SlowEntry> {
    self.entry_li.iter().rev().take(cnt)
  }

  /// Drops every recorded entry.
  pub(crate) fn reset(&mut self) {
    self.entry_li.clear();
  }
}

/// Builds one entry from the command that just finished.
fn slow_entry(
  id: u64,
  session: &ValkeySession,
  arg_li: &[CmdArg<'_>],
  duration_us: u64,
) -> Option<SlowEntry> {
  let elapsed = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
  let mut kept = Vec::with_capacity(arg_li.len().min(SLOWLOG_ARG_MAX_CNT));
  for arg in arg_li.iter().take(SLOWLOG_ARG_MAX_CNT) {
    let raw = arg.as_bytes();
    let end = raw.len().min(SLOWLOG_ARG_MAX_BYTE);
    kept.push(raw[..end].to_vec());
  }
  Some(SlowEntry {
    id,
    timestamp_sec: elapsed.as_secs(),
    timestamp_usec: elapsed.subsec_micros(),
    duration_us,
    arg_li: kept,
    client_addr: session.peer,
    client_name: session
      .client_name
      .as_ref()
      .map_or_else(String::new, |name| name.as_str().to_owned()),
  })
}

impl<B: anydb_kv::KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Records one command in the per-core slow-log ring.
  pub fn slowlog_record(&self, session: &ValkeySession, arg_li: &[CmdArg<'_>], duration_us: u64) {
    if duration_us < SLOWLOG_THRESHOLD_US {
      return;
    }
    if arg_li.first().is_some_and(|name| {
      name.as_bytes().eq_ignore_ascii_case(b"AUTH")
        || name.as_bytes().eq_ignore_ascii_case(b"HELLO")
    }) {
      return;
    }
    self
      .slowlog
      .borrow_mut()
      .record(session, arg_li, duration_us);
  }

  /// Serves `SLOWLOG GET|LEN|RESET`.
  pub(crate) fn cmd_slowlog(
    &self,
    arg_li: &[CmdArg<'_>],
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let Some(sub) = arg_li.first().map(CmdArg::as_bytes) else {
      put_err_msg(out, b"wrong number of arguments for 'slowlog' command")?;
      return Ok(SessionControl::Continue);
    };
    if sub.eq_ignore_ascii_case(b"LEN") {
      if arg_li.len() != 1 {
        put_err_msg(out, b"wrong number of arguments for 'slowlog|len' command")?;
        return Ok(SessionControl::Continue);
      }
      let len = self.slowlog.borrow().len();
      put_integer(out, i64::try_from(len).unwrap_or(i64::MAX))?;
      return Ok(SessionControl::Continue);
    }
    if sub.eq_ignore_ascii_case(b"RESET") {
      if arg_li.len() != 1 {
        put_err_msg(
          out,
          b"wrong number of arguments for 'slowlog|reset' command",
        )?;
        return Ok(SessionControl::Continue);
      }
      self.slowlog.borrow_mut().reset();
      put_ok(out)?;
      return Ok(SessionControl::Continue);
    }
    if !sub.eq_ignore_ascii_case(b"GET") {
      put_err_msg(
        out,
        b"unknown subcommand or wrong number of arguments for 'slowlog'",
      )?;
      return Ok(SessionControl::Continue);
    }
    let cnt = match arg_li.get(1).map(CmdArg::as_bytes) {
      None => SLOWLOG_GET_DEFAULT_CNT,
      Some(raw) => match parse_get_cnt(raw) {
        Some(cnt) => cnt,
        None => {
          put_err_msg(out, b"value is not an integer or out of range")?;
          return Ok(SessionControl::Continue);
        }
      },
    };
    let log = self.slowlog.borrow();
    put_array_len(out, Some(cnt.min(log.len())))?;
    for entry in log.get(cnt) {
      put_array_len(out, Some(6))?;
      put_integer(out, clamp_i64(entry.id))?;
      put_integer(out, clamp_i64(entry.timestamp_sec))?;
      put_integer(out, clamp_i64(entry.duration_us))?;
      put_array_len(out, Some(entry.arg_li.len()))?;
      for arg in &entry.arg_li {
        put_bulk(out, Some(arg))?;
      }
      match entry.client_addr {
        Some(addr) => put_bulk(out, Some(addr.to_string().as_bytes()))?,
        None => put_bulk(out, Some(b""))?,
      }
      put_bulk(out, Some(entry.client_name.as_bytes()))?;
    }
    Ok(SessionControl::Continue)
  }
}

/// Parses one `SLOWLOG GET` count; `-1` means every entry.
fn parse_get_cnt(raw: &[u8]) -> Option<usize> {
  let text = from_utf8(raw).ok()?;
  let value = text.parse::<i64>().ok()?;
  if value < -1 {
    return None;
  }
  if value == -1 {
    return Some(SLOWLOG_CAP);
  }
  usize::try_from(value).ok()
}

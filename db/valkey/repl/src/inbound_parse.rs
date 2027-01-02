//! Low-level line, handshake, and command-frame parsing helpers for inbound replication.

use core::str::from_utf8;

use anydb_valkey_proto::{RespFrame, find_byte, find_crlf};

use crate::{
  error::{Error, Result},
  inbound::MAX_REPLICA_LINE_BYTES,
  source::{REPL_ID_LEN, is_repl_id},
};

/// Splits one propagated command frame into owned arguments.
pub(crate) fn command_arg_li(frame: &RespFrame<'_>) -> Result<Vec<Vec<u8>>> {
  let RespFrame::Array(Some(item_li)) = frame else {
    return Err(Error::Corrupt);
  };
  if item_li.is_empty() {
    return Err(Error::Corrupt);
  }
  let mut arg_li = Vec::with_capacity(item_li.len());
  for item in item_li {
    match item {
      RespFrame::Bulk(Some(raw)) => arg_li.push(raw.to_vec()),
      _ => return Err(Error::Corrupt),
    }
  }
  Ok(arg_li)
}

/// Drops bare newline keepalives at the front of the buffer.
pub(super) fn skip_heartbeat(input: &mut Vec<u8>) {
  let cnt = input.iter().take_while(|byte| **byte == b'\n').count();
  if cnt > 0 {
    input.drain(..cnt);
  }
}

/// Removes and returns one CRLF-terminated line.
pub(super) fn take_line(input: &mut Vec<u8>) -> Result<Option<Vec<u8>>> {
  let limit = input.len().min(MAX_REPLICA_LINE_BYTES + 2);
  let Some(pos) = find_crlf(&input[..limit]) else {
    if input.len() > MAX_REPLICA_LINE_BYTES {
      return Err(Error::Corrupt);
    }
    return Ok(None);
  };
  if pos > MAX_REPLICA_LINE_BYTES {
    return Err(Error::Corrupt);
  }
  let line = input[..pos].to_vec();
  input.drain(..pos + 2);
  Ok(Some(line))
}

/// Parses `+FULLRESYNC <id> <offset>`.
pub(super) fn parse_full_resync(rest: &[u8]) -> Result<([u8; REPL_ID_LEN], u64)> {
  let mut part_li = rest.split(|byte| *byte == b' ');
  let repl_id = part_li.next().ok_or(Error::Corrupt)?;
  let offset = part_li.next().ok_or(Error::Corrupt)?;
  if part_li.next().is_some() {
    return Err(Error::Corrupt);
  }
  let repl_id: [u8; REPL_ID_LEN] = repl_id.try_into().map_err(|_| Error::Corrupt)?;
  if !is_repl_id(&repl_id) {
    return Err(Error::Corrupt);
  }
  Ok((repl_id, parse_decimal(offset)?))
}

/// Parses one canonical decimal `u64`, rejecting leading zeros.
pub(super) fn parse_decimal(raw: &[u8]) -> Result<u64> {
  if raw.is_empty() || (raw.len() > 1 && raw[0] == b'0') || !raw.iter().all(u8::is_ascii_digit) {
    return Err(Error::Corrupt);
  }
  from_utf8(raw)
    .map_err(|_| Error::Corrupt)?
    .parse::<u64>()
    .map_err(|_| Error::Corrupt)
}

/// Finds the first occurrence of `marker`.
pub(super) fn find_marker(raw: &[u8], marker: &[u8]) -> Option<usize> {
  let (&first, rest) = marker.split_first()?;
  if raw.len() < marker.len() {
    return None;
  }
  let mut pos = 0_usize;
  let last_start = raw.len() - marker.len();
  while pos <= last_start {
    let rel = find_byte(&raw[pos..=last_start], first)?;
    let start = pos + rel;
    if raw[start + 1..start + marker.len()] == *rest {
      return Some(start);
    }
    pos = start + 1;
  }
  None
}

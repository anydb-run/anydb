//! Variable-length binlog payloads other than row images.

use core::str::from_utf8;

use super::ChecksumAlg;
use crate::{
  buf::{Reader, write_u16_le, write_u32_le, write_u64_le},
  error::{Error, Result},
};

/// Server version field length of a format description event.
const SERVER_VERSION_LEN: usize = 50;
/// Minimal fixed body length before the per-event header lengths.
const FORMAT_FIXED_LEN: usize = 2 + SERVER_VERSION_LEN + 4 + 1;

/// `FORMAT_DESCRIPTION_EVENT` payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormatDescriptionEvent {
  /// Binlog format version, always 4 for MariaDB 13.
  pub binlog_version: u16,
  /// Server version string, truncated to fifty bytes on the wire.
  pub server_version: String,
  /// Seconds since the Unix epoch when the binlog was created.
  pub create_timestamp: u32,
  /// Length of the common header this format uses.
  pub header_len: u8,
  /// Per-event-type post-header lengths in event-type order.
  pub event_header_len_li: Vec<u8>,
  /// Checksum algorithm used by the following events.
  pub checksum_alg: ChecksumAlg,
}

impl FormatDescriptionEvent {
  /// Decodes one format description payload.
  pub fn decode(payload: &[u8]) -> Result<Self> {
    if payload.len() < FORMAT_FIXED_LEN + 1 {
      return Err(Error::Eof {
        need: FORMAT_FIXED_LEN + 1,
        got: payload.len(),
      });
    }
    let mut r = Reader::new(payload);
    let binlog_version = r.u16_le()?;
    let version_raw = r.take(SERVER_VERSION_LEN)?;
    let version_end = version_raw
      .iter()
      .position(|&byte| byte == 0)
      .unwrap_or(SERVER_VERSION_LEN);
    let server_version = from_utf8(&version_raw[..version_end])?.to_owned();
    let create_timestamp = r.u32_le()?;
    let header_len = r.u8()?;
    let rest = r.take(r.remaining())?;
    let (alg_byte, event_header_len_li) = rest
      .split_last()
      .ok_or(Error::BadValue("format description checksum algorithm"))?;
    Ok(Self {
      binlog_version,
      server_version,
      create_timestamp,
      header_len,
      event_header_len_li: event_header_len_li.to_vec(),
      checksum_alg: ChecksumAlg::from_code(*alg_byte)?,
    })
  }

  /// Encodes the payload, including the declared checksum algorithm byte.
  pub fn encode(&self, out: &mut Vec<u8>) {
    write_u16_le(out, self.binlog_version);
    let mut version = [0_u8; SERVER_VERSION_LEN];
    let raw = self.server_version.as_bytes();
    let len = raw.len().min(SERVER_VERSION_LEN);
    version[..len].copy_from_slice(&raw[..len]);
    out.extend_from_slice(&version);
    write_u32_le(out, self.create_timestamp);
    out.push(self.header_len);
    out.extend_from_slice(&self.event_header_len_li);
    out.push(self.checksum_alg.code());
  }
}

/// `ROTATE_EVENT` payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RotateEvent {
  /// Position in the new binlog file.
  pub position: u64,
  /// Name of the file to continue reading.
  pub new_log_name: String,
}

impl RotateEvent {
  /// Decodes one rotate payload.
  pub fn decode(payload: &[u8]) -> Result<Self> {
    let mut r = Reader::new(payload);
    let position = r.u64_le()?;
    let new_log_name = from_utf8(r.take(r.remaining())?)?.to_owned();
    Ok(Self {
      position,
      new_log_name,
    })
  }

  /// Encodes the payload; the file name is not NUL terminated.
  pub fn encode(&self, out: &mut Vec<u8>) {
    write_u64_le(out, self.position);
    out.extend_from_slice(self.new_log_name.as_bytes());
  }
}

/// One `(domain, server, sequence)` GTID position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GtidItem {
  /// Replication domain.
  pub domain_id: u32,
  /// Server that produced the transaction.
  pub server_id: u32,
  /// Last sequence number in the domain.
  pub seq_no: u64,
}

/// `GTID_LIST_EVENT` payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GtidListEvent {
  /// Event flags, including the until-reached bit.
  pub flags: u32,
  /// Positions in source order.
  pub item_li: Vec<GtidItem>,
}

impl GtidListEvent {
  /// Decodes one GTID list payload.
  pub fn decode(payload: &[u8]) -> Result<Self> {
    let mut r = Reader::new(payload);
    let flags = r.u32_le()?;
    let count = r.u32_le()?;
    let mut item_li = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
    for _ in 0..count {
      item_li.push(GtidItem {
        domain_id: r.u32_le()?,
        server_id: r.u32_le()?,
        seq_no: r.u64_le()?,
      });
    }
    r.finish()?;
    Ok(Self { flags, item_li })
  }

  /// Encodes the payload.
  ///
  /// # Errors
  ///
  /// Returns an error when the entry count does not fit `u32`.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    write_u32_le(out, self.flags);
    write_u32_le(
      out,
      u32::try_from(self.item_li.len()).map_err(|_| Error::BadValue("GTID list length"))?,
    );
    for item in &self.item_li {
      write_u32_le(out, item.domain_id);
      write_u32_le(out, item.server_id);
      write_u64_le(out, item.seq_no);
    }
    Ok(())
  }
}

/// MariaDB `GTID_EVENT` payload.
///
/// MariaDB pads the post-header to nineteen bytes so it can replace a
/// `BEGIN` query event on old subscribers; the six reserved bytes are kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GtidEvent {
  /// Sequence number inside the domain.
  pub seq_no: u64,
  /// Replication domain.
  pub domain_id: u32,
  /// `FL_STANDALONE`, `FL_GROUP_COMMIT_ID` and the other GTID flags.
  pub flags: u8,
  /// Reserved bytes, including `flags2` and any group commit prefix.
  pub reserved: [u8; 6],
}

/// Fixed GTID post-header length.
const GTID_POST_HEADER_LEN: usize = 19;

impl GtidEvent {
  /// Decodes one GTID payload.
  pub fn decode(payload: &[u8]) -> Result<Self> {
    if payload.len() < GTID_POST_HEADER_LEN {
      return Err(Error::Eof {
        need: GTID_POST_HEADER_LEN,
        got: payload.len(),
      });
    }
    let mut r = Reader::new(payload);
    let seq_no = r.u64_le()?;
    let domain_id = r.u32_le()?;
    let flags = r.u8()?;
    let mut reserved = [0_u8; 6];
    reserved.copy_from_slice(r.take(6)?);
    // Trailing group-commit data may follow the fixed post-header.
    r.take(r.remaining())?;
    Ok(Self {
      seq_no,
      domain_id,
      flags,
      reserved,
    })
  }

  /// Encodes the fixed nineteen-byte payload.
  pub fn encode(&self, out: &mut Vec<u8>) {
    write_u64_le(out, self.seq_no);
    write_u32_le(out, self.domain_id);
    out.push(self.flags);
    out.extend_from_slice(&self.reserved);
  }
}

/// `HEARTBEAT_LOG_EVENT` payload.
///
/// MariaDB prepends an eight-byte position when the common header carries no
/// `log_pos`, so the decoder accepts both layouts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartbeatEvent {
  /// Position in the current binlog file.
  pub log_pos: u64,
  /// Binlog file name the heartbeat refers to.
  pub log_file: String,
}

impl HeartbeatEvent {
  /// Decodes one heartbeat payload given the common header position.
  pub fn decode(payload: &[u8], header_log_pos: u32) -> Result<Self> {
    let (log_pos, name) = if header_log_pos == 0 && payload.len() >= 8 {
      let mut r = Reader::new(payload);
      (r.u64_le()?, r.take(r.remaining())?)
    } else {
      (u64::from(header_log_pos), payload)
    };
    Ok(Self {
      log_pos,
      log_file: from_utf8(name)?.to_owned(),
    })
  }

  /// Encodes the position and file name without a sub-header.
  pub fn encode(&self, out: &mut Vec<u8>) {
    write_u64_le(out, self.log_pos);
    out.extend_from_slice(self.log_file.as_bytes());
  }
}

/// `HEARTBEAT_LOG_EVENT_V2` payload.
///
/// MariaDB treats this MySQL 8.0 type as ignorable, so the payload is kept
/// verbatim and never interpreted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartbeatV2Event {
  /// Raw payload bytes.
  pub payload: Vec<u8>,
}

impl HeartbeatV2Event {
  /// Keeps the payload for round trips.
  pub fn decode(payload: &[u8]) -> Self {
    Self {
      payload: payload.to_vec(),
    }
  }
}

/// `QUERY_EVENT` payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryEvent {
  /// Thread that executed the statement.
  pub thread_id: u32,
  /// Execution time in seconds.
  pub exec_time: u32,
  /// Default database, empty when none.
  pub db_name: String,
  /// Error code of the statement.
  pub error_code: u16,
  /// Opaque status variable block.
  pub status_var_li: Vec<u8>,
  /// Statement text.
  pub sql: String,
}

impl QueryEvent {
  /// Decodes one query payload.
  pub fn decode(payload: &[u8]) -> Result<Self> {
    let mut r = Reader::new(payload);
    let thread_id = r.u32_le()?;
    let exec_time = r.u32_le()?;
    let db_len = usize::from(r.u8()?);
    let error_code = r.u16_le()?;
    let status_len = usize::from(r.u16_le()?);
    let db_name = from_utf8(r.take(db_len)?)?.to_owned();
    let status_var_li = r.take(status_len)?.to_vec();
    let sql = from_utf8(r.take(r.remaining())?)?.to_owned();
    Ok(Self {
      thread_id,
      exec_time,
      db_name,
      error_code,
      status_var_li,
      sql,
    })
  }

  /// Encodes the payload.
  ///
  /// # Errors
  ///
  /// Returns an error when a string exceeds its one- or two-byte length field.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    write_u32_le(out, self.thread_id);
    write_u32_le(out, self.exec_time);
    out.push(
      u8::try_from(self.db_name.len()).map_err(|_| Error::BadValue("QUERY_EVENT database name"))?,
    );
    write_u16_le(out, self.error_code);
    write_u16_le(
      out,
      u16::try_from(self.status_var_li.len())
        .map_err(|_| Error::BadValue("QUERY_EVENT status variables"))?,
    );
    out.extend_from_slice(self.db_name.as_bytes());
    out.extend_from_slice(&self.status_var_li);
    out.extend_from_slice(self.sql.as_bytes());
    Ok(())
  }
}

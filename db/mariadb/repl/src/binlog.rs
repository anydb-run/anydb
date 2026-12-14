//! Synthetic binlog files and GTID positions projected from commit timestamps.
//!
//! A file number is the high thirty-two bits of a commit timestamp and a file
//! position its low thirty-two bits, so `(file_no << 32) | pos` restores the
//! exact timestamp without a persisted position table. Every file opens with a
//! rotate, a format description and a GTID list event.

use anydb_mariadb_proto::{
  BinlogEvent, ChecksumAlg, EventBody, EventHeader, FORMAT_DESCRIPTION_EVENT,
  FormatDescriptionEvent, GtidItem, GtidListEvent, ROTATE_EVENT, RotateEvent,
};

use crate::{Error, Result};

/// File name prefix of every synthetic binlog.
pub const FILE_PREFIX: &str = "anydb-bin.";
/// Position of the first event payload byte in a new file.
pub const FILE_HEAD_POS: u32 = 4;
/// Server version reported by the format description event.
pub const BINLOG_SERVER_VERSION: &str = "13.2.1-MariaDB-anydb";
/// Length of every per-event post-header entry in the format description.
const POST_HEADER_LEN: u8 = 0;
/// Number of post-header entries written by the format description event.
const POST_HEADER_CNT: usize = 8;

/// One point in the synthetic binlog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinlogPosition {
  /// High thirty-two bits of the commit timestamp.
  pub file_no: u32,
  /// Low thirty-two bits of the commit timestamp.
  pub pos: u32,
}

impl BinlogPosition {
  /// Projects one commit timestamp onto its binlog point.
  #[must_use]
  pub fn from_commit_ts(commit_ts: u64) -> Self {
    Self {
      file_no: u32::try_from(commit_ts >> 32).unwrap_or(u32::MAX),
      pos: commit_ts as u32,
    }
  }

  /// Restores the commit timestamp of this point.
  #[must_use]
  pub const fn commit_ts(self) -> u64 {
    (self.file_no as u64) << 32 | self.pos as u64
  }

  /// Name of the file holding this point.
  #[must_use]
  pub fn file_name(self) -> String {
    file_name(self.file_no)
  }
}

/// Name of the synthetic file with number `file_no`.
#[must_use]
pub fn file_name(file_no: u32) -> String {
  format!("{FILE_PREFIX}{file_no}")
}

/// Parses a synthetic file name into its number.
#[must_use]
pub fn parse_file_no(name: &str) -> Option<u32> {
  name.strip_prefix(FILE_PREFIX)?.parse().ok()
}

/// Builds the common header of one synthetic event.
const fn header(server_id: u32) -> EventHeader {
  EventHeader {
    timestamp: 0,
    type_code: 0,
    server_id,
    event_size: 0,
    log_pos: 0,
    flags: 0,
  }
}

/// Builds the format description event declared by every new file.
#[must_use]
pub fn format_description(server_id: u32) -> BinlogEvent {
  BinlogEvent::new(
    header(server_id),
    EventBody::FormatDescription(FormatDescriptionEvent {
      binlog_version: 4,
      server_version: BINLOG_SERVER_VERSION.to_owned(),
      create_timestamp: 0,
      header_len: 19,
      event_header_len_li: vec![POST_HEADER_LEN; POST_HEADER_CNT],
      checksum_alg: ChecksumAlg::Crc32,
    }),
  )
}

/// Builds the rotate event that opens one file.
#[must_use]
pub fn rotate(server_id: u32, file_no: u32) -> BinlogEvent {
  BinlogEvent::new(
    header(server_id),
    EventBody::Rotate(RotateEvent {
      position: u64::from(FILE_HEAD_POS),
      new_log_name: file_name(file_no),
    }),
  )
}

/// Builds the GTID list event that opens one file.
#[must_use]
pub fn gtid_list(server_id: u32, domain_id: u32, seq_no: u64) -> BinlogEvent {
  BinlogEvent::new(
    header(server_id),
    EventBody::GtidList(GtidListEvent {
      flags: 0,
      item_li: vec![GtidItem {
        domain_id,
        server_id,
        seq_no,
      }],
    }),
  )
}

/// Encodes the three events every synthetic file starts with.
///
/// # Errors
///
/// Forwards a payload range error from the event encoder.
pub fn head_event_li(
  server_id: u32,
  domain_id: u32,
  seq_no: u64,
  file_no: u32,
) -> Result<Vec<BinlogEvent>> {
  let event_li = vec![
    rotate(server_id, file_no),
    format_description(server_id),
    gtid_list(server_id, domain_id, seq_no),
  ];
  for event in &event_li {
    let _ = event.encode(ChecksumAlg::Crc32)?;
  }
  Ok(event_li)
}

/// Encodes one event list with the CRC32 trailer.
///
/// # Errors
///
/// Forwards a payload range error from the event encoder.
pub fn encode_event_li(event_li: &[BinlogEvent]) -> Result<Vec<Vec<u8>>> {
  event_li
    .iter()
    .map(|event| event.encode(ChecksumAlg::Crc32).map_err(Error::from))
    .collect()
}

/// Returns the wire form of the three head events.
///
/// # Errors
///
/// Forwards a payload range error from the event encoder.
pub fn encode_head(
  server_id: u32,
  domain_id: u32,
  seq_no: u64,
  file_no: u32,
) -> Result<Vec<Vec<u8>>> {
  encode_event_li(&head_event_li(server_id, domain_id, seq_no, file_no)?)
}

/// MariaDB event type name shown by `SHOW BINLOG EVENTS`.
#[must_use]
pub const fn event_type_name(code: u8) -> &'static str {
  match code {
    0 => "Unknown",
    2 => "Query",
    4 => "Rotate",
    15 => "Format_desc",
    16 => "Xid",
    19 => "Table_map",
    30 => "Write_rows_v2",
    31 => "Update_rows_v2",
    32 => "Delete_rows_v2",
    162 => "Gtid",
    163 => "Gtid_list",
    _ if code == FORMAT_DESCRIPTION_EVENT => "Format_desc",
    _ if code == ROTATE_EVENT => "Rotate",
    _ => "Unknown",
  }
}

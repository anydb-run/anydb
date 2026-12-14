//! MariaDB binlog event framing, checksums and typed payloads.
//!
//! Every event starts with the 19-byte common header and, when the format
//! description event selected `CRC32`, ends with a four-byte checksum. The
//! decoder keeps the current format and table-map state so row events can
//! resolve column value widths without replaying earlier events.

mod body;
mod rows;
mod table_map;

use core::mem::size_of;

pub use body::{
  FormatDescriptionEvent, GtidEvent, GtidItem, GtidListEvent, HeartbeatEvent, HeartbeatV2Event,
  QueryEvent, RotateEvent,
};
pub use rows::{RowChange, RowImage, RowValue, RowsEvent, RowsKind};
pub use table_map::{ColumnMeta, TableMapEvent};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

use crate::{
  buf::{Reader, write_u32_le, write_u64_le},
  error::{Error, Result},
};

/// Size of the common event header.
pub const EVENT_HEADER_LEN: usize = 19;
/// Fixed post-header length of a `ROTATE_EVENT`.
pub const ROTATE_HEADER_LEN: u64 = 8;
/// Length of the CRC32 trailer.
pub const CHECKSUM_LEN: usize = 4;

/// `UNKNOWN_EVENT`.
pub const UNKNOWN_EVENT: u8 = 0;
/// `QUERY_EVENT`.
pub const QUERY_EVENT: u8 = 2;
/// `HEARTBEAT_LOG_EVENT`.
pub const HEARTBEAT_LOG_EVENT: u8 = 27;
/// `HEARTBEAT_LOG_EVENT_V2` (MySQL 8.0, ignorable in MariaDB).
pub const HEARTBEAT_LOG_EVENT_V2: u8 = 41;
/// `ROTATE_EVENT`.
pub const ROTATE_EVENT: u8 = 4;
/// `FORMAT_DESCRIPTION_EVENT`.
pub const FORMAT_DESCRIPTION_EVENT: u8 = 15;
/// `XID_EVENT`.
pub const XID_EVENT: u8 = 16;
/// `TABLE_MAP_EVENT`.
pub const TABLE_MAP_EVENT: u8 = 19;
/// `WRITE_ROWS_EVENT` (v2).
pub const WRITE_ROWS_EVENT_V2: u8 = 30;
/// `UPDATE_ROWS_EVENT` (v2).
pub const UPDATE_ROWS_EVENT_V2: u8 = 31;
/// `DELETE_ROWS_EVENT` (v2).
pub const DELETE_ROWS_EVENT_V2: u8 = 32;
/// MariaDB `GTID_EVENT`.
pub const GTID_EVENT: u8 = 162;
/// MariaDB `GTID_LIST_EVENT`.
pub const GTID_LIST_EVENT: u8 = 163;

/// Checksum algorithm declared by the format description event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChecksumAlg {
  /// No checksum trailer.
  Off,
  /// Four-byte CRC32 over the event without its trailer.
  #[default]
  Crc32,
  /// Algorithm not yet declared; decoded bytes carry no trailer.
  Undefined,
}

impl ChecksumAlg {
  /// Decodes the one-byte format code.
  pub fn from_code(code: u8) -> Result<Self> {
    match code {
      0 => Ok(Self::Off),
      1 => Ok(Self::Crc32),
      255 => Ok(Self::Undefined),
      other => Err(Error::BadChecksumAlgorithm(other)),
    }
  }

  /// Wire code of this algorithm.
  pub const fn code(self) -> u8 {
    match self {
      Self::Off => 0,
      Self::Crc32 => 1,
      Self::Undefined => 255,
    }
  }

  /// Whether an event ends with a CRC32 trailer.
  pub const fn has_crc32(self) -> bool {
    matches!(self, Self::Crc32)
  }
}

/// Fixed little-endian wire layout of [`EventHeader`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct EventHeaderWire {
  timestamp: [u8; 4],
  type_code: u8,
  server_id: [u8; 4],
  event_size: [u8; 4],
  log_pos: [u8; 4],
  flags: [u8; 2],
}

const _: () = assert!(size_of::<EventHeaderWire>() == EVENT_HEADER_LEN);

/// Decoded common event header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventHeader {
  /// Seconds since the Unix epoch when the event was written.
  pub timestamp: u32,
  /// Event type code.
  pub type_code: u8,
  /// Server id that wrote the event.
  pub server_id: u32,
  /// Total event length including header and checksum.
  pub event_size: u32,
  /// End position of the event in its binlog file.
  pub log_pos: u32,
  /// Event flags.
  pub flags: u16,
}

impl EventHeader {
  /// Decodes the header at the start of `buf`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BinlogHeaderTooShort`] when fewer than nineteen bytes
  /// are available.
  pub fn decode(buf: &[u8]) -> Result<Self> {
    let (wire, _) =
      EventHeaderWire::ref_from_prefix(buf).map_err(|_| Error::BinlogHeaderTooShort(buf.len()))?;
    Ok(Self {
      timestamp: u32::from_le_bytes(wire.timestamp),
      type_code: wire.type_code,
      server_id: u32::from_le_bytes(wire.server_id),
      event_size: u32::from_le_bytes(wire.event_size),
      log_pos: u32::from_le_bytes(wire.log_pos),
      flags: u16::from_le_bytes(wire.flags),
    })
  }

  /// Appends the 19 wire bytes to `out`.
  pub fn encode(&self, out: &mut Vec<u8>) {
    let wire = EventHeaderWire {
      timestamp: self.timestamp.to_le_bytes(),
      type_code: self.type_code,
      server_id: self.server_id.to_le_bytes(),
      event_size: self.event_size.to_le_bytes(),
      log_pos: self.log_pos.to_le_bytes(),
      flags: self.flags.to_le_bytes(),
    };
    let raw: &[u8] = wire.as_bytes();
    out.extend_from_slice(raw);
  }
}

/// Payload of one supported binlog event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventBody {
  /// Format description event, declaring header and checksum layout.
  FormatDescription(FormatDescriptionEvent),
  /// Binlog rotation to a new file.
  Rotate(RotateEvent),
  /// MariaDB GTID list at the head of a binlog.
  GtidList(GtidListEvent),
  /// MariaDB per-transaction GTID marker.
  Gtid(GtidEvent),
  /// Table structure snapshot consumed by the following row events.
  TableMap(TableMapEvent),
  /// Row-based write, update or delete.
  Rows(RowsEvent),
  /// Transaction commit identifier.
  Xid(u64),
  /// Statement-based query event.
  Query(QueryEvent),
  /// Replication heartbeat naming the current position.
  Heartbeat(HeartbeatEvent),
  /// MySQL 8.0 heartbeat v2; MariaDB ignores its payload.
  HeartbeatV2(HeartbeatV2Event),
  /// Event type without a typed payload; kept so the stream cannot desync.
  Unknown(UnknownEvent),
}

/// One untyped binlog event body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownEvent {
  /// Wire event type code.
  pub type_code: u8,
  /// Raw payload excluding the common header and checksum trailer.
  pub payload: Vec<u8>,
}

impl EventBody {
  /// Event type code of this payload.
  pub const fn type_code(&self) -> u8 {
    match self {
      Self::FormatDescription(_) => FORMAT_DESCRIPTION_EVENT,
      Self::Rotate(_) => ROTATE_EVENT,
      Self::GtidList(_) => GTID_LIST_EVENT,
      Self::Gtid(_) => GTID_EVENT,
      Self::TableMap(_) => TABLE_MAP_EVENT,
      Self::Rows(rows) => rows.kind.type_code(),
      Self::Xid(_) => XID_EVENT,
      Self::Query(_) => QUERY_EVENT,
      Self::Heartbeat(_) => HEARTBEAT_LOG_EVENT,
      Self::HeartbeatV2(_) => HEARTBEAT_LOG_EVENT_V2,
      Self::Unknown(event) => event.type_code,
    }
  }

  fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    match self {
      Self::FormatDescription(event) => event.encode(out),
      Self::Rotate(event) => event.encode(out),
      Self::GtidList(event) => event.encode(out)?,
      Self::Gtid(event) => event.encode(out),
      Self::TableMap(event) => event.encode(out)?,
      Self::Rows(event) => event.encode(out)?,
      Self::Xid(xid) => write_u64_le(out, *xid),
      Self::Query(event) => event.encode(out)?,
      Self::Heartbeat(event) => event.encode(out),
      Self::HeartbeatV2(event) => out.extend_from_slice(&event.payload),
      Self::Unknown(event) => out.extend_from_slice(&event.payload),
    }
    Ok(())
  }

  fn decode(
    type_code: u8,
    payload: &[u8],
    table_map: Option<&TableMapEvent>,
    header: EventHeader,
  ) -> Result<Self> {
    match type_code {
      FORMAT_DESCRIPTION_EVENT => Ok(Self::FormatDescription(FormatDescriptionEvent::decode(
        payload,
      )?)),
      ROTATE_EVENT => Ok(Self::Rotate(RotateEvent::decode(payload)?)),
      GTID_LIST_EVENT => Ok(Self::GtidList(GtidListEvent::decode(payload)?)),
      GTID_EVENT => Ok(Self::Gtid(GtidEvent::decode(payload)?)),
      TABLE_MAP_EVENT => Ok(Self::TableMap(TableMapEvent::decode(payload)?)),
      WRITE_ROWS_EVENT_V2 | UPDATE_ROWS_EVENT_V2 | DELETE_ROWS_EVENT_V2 => {
        let map = table_map.ok_or(Error::MissingTableMap)?;
        Ok(Self::Rows(RowsEvent::decode(type_code, payload, map)?))
      }
      XID_EVENT => {
        let mut r = Reader::new(payload);
        let xid = r.u64_le()?;
        r.finish()?;
        Ok(Self::Xid(xid))
      }
      QUERY_EVENT => Ok(Self::Query(QueryEvent::decode(payload)?)),
      HEARTBEAT_LOG_EVENT => Ok(Self::Heartbeat(HeartbeatEvent::decode(
        payload,
        header.log_pos,
      )?)),
      HEARTBEAT_LOG_EVENT_V2 => Ok(Self::HeartbeatV2(HeartbeatV2Event::decode(payload))),
      other => Ok(Self::Unknown(UnknownEvent {
        type_code: other,
        payload: payload.to_vec(),
      })),
    }
  }
}

/// One complete event with its common header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinlogEvent {
  /// Common event header.
  pub header: EventHeader,
  /// Typed payload.
  pub body: EventBody,
}

impl BinlogEvent {
  /// Builds an event, filling the header type code and size.
  pub fn new(mut header: EventHeader, body: EventBody) -> Self {
    header.type_code = body.type_code();
    Self { header, body }
  }

  /// Encodes the event with the selected checksum algorithm.
  ///
  /// # Errors
  ///
  /// Returns an error when a payload value is out of range.
  pub fn encode(&self, alg: ChecksumAlg) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(64);
    self.body.encode(&mut out)?;
    let event_size = EVENT_HEADER_LEN
      .checked_add(out.len())
      .and_then(|size| size.checked_add(usize::from(alg.has_crc32()) * CHECKSUM_LEN))
      .ok_or(Error::BadValue("binlog event size overflow"))?;
    let mut header = self.header;
    header.type_code = self.body.type_code();
    header.event_size =
      u32::try_from(event_size).map_err(|_| Error::BadValue("binlog event too large"))?;
    let mut wire = Vec::with_capacity(event_size);
    header.encode(&mut wire);
    wire.extend_from_slice(&out);
    if alg.has_crc32() {
      let crc = crc32fast::hash(&wire);
      write_u32_le(&mut wire, crc);
    }
    Ok(wire)
  }
}

/// Decoder carrying the binlog format and table-map state.
#[derive(Debug, Clone)]
pub struct BinlogDecoder {
  checksum: ChecksumAlg,
  table_map: Option<TableMapEvent>,
}

impl BinlogDecoder {
  /// Creates a decoder for a stream using `checksum` until a format
  /// description event overrides it.
  pub const fn new(checksum: ChecksumAlg) -> Self {
    Self {
      checksum,
      table_map: None,
    }
  }

  /// Checksum algorithm currently in force.
  pub const fn checksum(&self) -> ChecksumAlg {
    self.checksum
  }

  /// Most recent table map, if any.
  pub fn table_map(&self) -> Option<&TableMapEvent> {
    self.table_map.as_ref()
  }

  /// Decodes one complete event and updates the decoder state.
  ///
  /// # Errors
  ///
  /// Returns an error for a truncated header, a size mismatch, a checksum
  /// mismatch, an unknown event type or a row event without a preceding table
  /// map.
  pub fn decode(&mut self, bytes: &[u8]) -> Result<BinlogEvent> {
    if bytes.len() < EVENT_HEADER_LEN {
      return Err(Error::BinlogHeaderTooShort(bytes.len()));
    }
    let header = EventHeader::decode(bytes)?;
    let expected =
      usize::try_from(header.event_size).map_err(|_| Error::BadValue("binlog event size"))?;
    if expected != bytes.len() {
      return Err(Error::BinlogSizeMismatch {
        declared: expected,
        got: bytes.len(),
      });
    }
    let checksum = if header.type_code == FORMAT_DESCRIPTION_EVENT {
      detect_fde_checksum(bytes)
    } else {
      self.checksum
    };
    let payload_end = if checksum.has_crc32() {
      if bytes.len() < EVENT_HEADER_LEN + CHECKSUM_LEN {
        return Err(Error::BinlogHeaderTooShort(bytes.len()));
      }
      let split = bytes.len() - CHECKSUM_LEN;
      let expected_crc = u32::from_le_bytes(
        bytes[split..]
          .try_into()
          .map_err(|_| Error::BadValue("binlog CRC32 trailer"))?,
      );
      let actual_crc = crc32fast::hash(&bytes[..split]);
      if actual_crc != expected_crc {
        return Err(Error::ChecksumMismatch {
          expected: expected_crc,
          got: actual_crc,
        });
      }
      split
    } else {
      bytes.len()
    };
    let body = EventBody::decode(
      header.type_code,
      &bytes[EVENT_HEADER_LEN..payload_end],
      self.table_map.as_ref(),
      header,
    )?;
    match &body {
      EventBody::FormatDescription(event) => self.checksum = event.checksum_alg,
      EventBody::TableMap(event) => self.table_map = Some(event.clone()),
      _ => {}
    }
    Ok(BinlogEvent { header, body })
  }
}

/// Detects the checksum of a format description event from its trailer.
///
/// The algorithm byte sits before the optional CRC32 trailer, so a decoder
/// that has not seen the format yet can still validate the event.
fn detect_fde_checksum(bytes: &[u8]) -> ChecksumAlg {
  if bytes.len() < CHECKSUM_LEN + 1 {
    return ChecksumAlg::Off;
  }
  let split = bytes.len() - CHECKSUM_LEN;
  if bytes[split - 1] != ChecksumAlg::Crc32.code() {
    return ChecksumAlg::Off;
  }
  let Ok(trailer) = <[u8; 4]>::try_from(&bytes[split..]) else {
    return ChecksumAlg::Off;
  };
  if crc32fast::hash(&bytes[..split]) == u32::from_le_bytes(trailer) {
    ChecksumAlg::Crc32
  } else {
    ChecksumAlg::Off
  }
}

/// Reads one MySQL length-encoded integer.
///
/// # Errors
///
/// Returns [`Error::Eof`] for a truncated value and [`Error::BadLength`] for
/// an illegal prefix.
pub(crate) fn read_lenenc(r: &mut Reader<'_>) -> Result<u64> {
  let prefix = r.u8()?;
  match prefix {
    0x00..=0xfa => Ok(u64::from(prefix)),
    0xfc => Ok(u64::from(r.u16_le()?)),
    0xfd => {
      let raw = r.take(3)?;
      Ok(u64::from(raw[0]) | (u64::from(raw[1]) << 8) | (u64::from(raw[2]) << 16))
    }
    0xfe => r.u64_le(),
    other => Err(Error::BadLength(other)),
  }
}

/// Writes one canonical MySQL length-encoded integer.
pub(crate) fn write_lenenc(out: &mut Vec<u8>, value: u64) {
  if value < 0xfb {
    out.push(value as u8);
  } else if value <= u64::from(u16::MAX) {
    out.push(0xfc);
    out.extend_from_slice(&(value as u16).to_le_bytes());
  } else if value <= 0x00ff_ffff {
    out.push(0xfd);
    let raw = (value as u32).to_le_bytes();
    out.extend_from_slice(&raw[..3]);
  } else {
    out.push(0xfe);
    out.extend_from_slice(&value.to_le_bytes());
  }
}

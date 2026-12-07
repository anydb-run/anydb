//! Valkey RDB v10/v11 binary encoder.

use core::mem::take;

use crate::{
  error::{Error, Result},
  rdb::{
    crc64::Crc64,
    model::{
      HashField, SnapshotEntry, SnapshotValue, StreamConsumer, StreamGroup, StreamId,
      StreamPending, StreamRecord,
    },
  },
};

/// AUX field opcode.
pub const RDB_OPCODE_AUX: u8 = 0xFA;
/// Hash table resize hint opcode.
pub const RDB_OPCODE_RESIZEDB: u8 = 0xFB;
/// Millisecond expiry opcode.
pub const RDB_OPCODE_EXPIRETIME_MS: u8 = 0xFC;
/// Legacy second expiry opcode.
pub const RDB_OPCODE_EXPIRETIME: u8 = 0xFD;
/// Database selector opcode.
pub const RDB_OPCODE_SELECTDB: u8 = 0xFE;
/// End-of-file opcode.
pub const RDB_OPCODE_EOF: u8 = 0xFF;

/// String container type.
pub const RDB_TYPE_STRING: u8 = 0;
/// Plain list container type.
pub const RDB_TYPE_LIST: u8 = 1;
/// Plain set container type.
pub const RDB_TYPE_SET: u8 = 2;
/// Plain hash container type.
pub const RDB_TYPE_HASH: u8 = 4;
/// Sorted set with binary doubles.
pub const RDB_TYPE_ZSET_2: u8 = 5;
/// Stream listpacks introduced with RDB 10.
pub const RDB_TYPE_STREAM_LISTPACKS_2: u8 = 19;
/// Stream listpacks introduced with RDB 11.
pub const RDB_TYPE_STREAM_LISTPACKS_3: u8 = 21;
/// Hash with per-field deadlines.
pub const RDB_TYPE_HASH_2: u8 = 22;

/// Magic header width.
pub const RDB_MAGIC_LEN: usize = 9;
/// Trailer checksum width.
pub const RDB_CHECKSUM_LEN: usize = 8;

/// Sentinel deadline of a persistent hash field, stored as `-1` milliseconds.
pub const EXPIRY_NONE: u64 = u64::MAX;

/// RDB dialect written for a PSYNC2 snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RdbVersion {
  /// RDB 10, used by Valkey 7.0 peers.
  V10,
  /// RDB 11, used by Valkey 7.2 and 9 peers.
  V11,
}

impl RdbVersion {
  /// Nine-byte magic header.
  #[inline]
  #[must_use]
  pub const fn magic(self) -> &'static [u8; RDB_MAGIC_LEN] {
    match self {
      Self::V10 => b"REDIS0010",
      Self::V11 => b"REDIS0011",
    }
  }

  /// Stream object type of this dialect.
  #[inline]
  #[must_use]
  pub const fn stream_type(self) -> u8 {
    match self {
      Self::V10 => RDB_TYPE_STREAM_LISTPACKS_2,
      Self::V11 => RDB_TYPE_STREAM_LISTPACKS_3,
    }
  }

  /// Whether per-field hash deadlines are representable.
  #[inline]
  #[must_use]
  pub const fn supports_field_ttl(self) -> bool {
    matches!(self, Self::V11)
  }

  /// Resolves the dialect declared by a nine-byte magic header.
  #[must_use]
  pub fn from_magic(magic: &[u8]) -> Option<Self> {
    if magic == Self::V10.magic().as_slice() {
      Some(Self::V10)
    } else if magic == Self::V11.magic().as_slice() {
      Some(Self::V11)
    } else {
      None
    }
  }
}

/// Incremental RDB byte writer with a running CRC-64 trailer state.
#[derive(Debug, Clone)]
pub struct RdbWriter {
  buf: Vec<u8>,
  crc: Crc64,
  version: RdbVersion,
  finished: bool,
}

impl RdbWriter {
  /// Starts a new RDB stream with its magic header.
  #[must_use]
  pub fn new(version: RdbVersion) -> Self {
    let mut this = Self {
      buf: Vec::with_capacity(1024),
      crc: Crc64::new(),
      version,
      finished: false,
    };
    this.emit(version.magic());
    this
  }

  /// Dialect being written.
  #[inline]
  #[must_use]
  pub const fn version(&self) -> RdbVersion {
    self.version
  }

  /// Bytes buffered since the last [`Self::take_chunk`].
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.buf.len()
  }

  /// Whether no byte is buffered.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.buf.is_empty()
  }

  /// Moves the buffered bytes out and leaves an empty buffer behind.
  #[must_use]
  pub fn take_chunk(&mut self) -> Vec<u8> {
    take(&mut self.buf)
  }

  /// Writes one AUX key/value pair.
  pub fn aux(&mut self, key: &[u8], value: &[u8]) {
    self.emit(&[RDB_OPCODE_AUX]);
    self.raw_string(key);
    self.raw_string(value);
  }

  /// Selects the database of the following keys.
  pub fn select_db(&mut self, db_id: u64) {
    self.emit(&[RDB_OPCODE_SELECTDB]);
    self.encoded_len(db_id);
  }

  /// Writes the key and expiry counts of the selected database.
  pub fn resize_db(&mut self, db_size: u64, expires_size: u64) {
    self.emit(&[RDB_OPCODE_RESIZEDB]);
    self.encoded_len(db_size);
    self.encoded_len(expires_size);
  }

  /// Writes one absolute millisecond deadline.
  pub fn expire_ms(&mut self, expire_at_ms: u64) {
    self.emit(&[RDB_OPCODE_EXPIRETIME_MS]);
    self.emit(&expire_at_ms.to_le_bytes());
  }

  /// Writes one complete key record.
  ///
  /// # Errors
  ///
  /// Rejects a record after [`Self::finish`] and a hash with per-field
  /// deadlines in a dialect that cannot represent them.
  pub fn entry(&mut self, entry: &SnapshotEntry) -> Result<()> {
    if self.finished {
      return Err(Error::Rdb("writer already finished"));
    }
    // Reject an unrepresentable record before emitting its expiry opcode, so
    // a failed entry never leaves a dangling prefix in the stream.
    if let SnapshotValue::Hash(field_li) = &entry.value
      && field_li.iter().any(|field| field.expire_at_ms.is_some())
      && !self.version.supports_field_ttl()
    {
      return Err(Error::Rdb("RDB 10 cannot store hash field deadlines"));
    }
    if let Some(expire_at_ms) = entry.expire_at_ms {
      self.expire_ms(expire_at_ms);
    }
    match &entry.value {
      SnapshotValue::String(value) => {
        self.header(RDB_TYPE_STRING, &entry.key);
        self.raw_string(value);
      }
      SnapshotValue::Hash(field_li) => {
        self.hash(&entry.key, field_li)?;
      }
      SnapshotValue::Set(member_li) => {
        self.header(RDB_TYPE_SET, &entry.key);
        self.encoded_len(member_li.len() as u64);
        for member in member_li {
          self.raw_string(member);
        }
      }
      SnapshotValue::ZSet(item_li) => {
        self.header(RDB_TYPE_ZSET_2, &entry.key);
        self.encoded_len(item_li.len() as u64);
        for item in item_li {
          self.raw_string(&item.member);
          self.emit(&item.score.to_bits().to_le_bytes());
        }
      }
      SnapshotValue::List(element_li) => {
        self.header(RDB_TYPE_LIST, &entry.key);
        self.encoded_len(element_li.len() as u64);
        for element in element_li {
          self.raw_string(element);
        }
      }
      SnapshotValue::Stream(record) => {
        self.header(self.version.stream_type(), &entry.key);
        self.stream(record);
      }
    }
    Ok(())
  }

  /// Appends the EOF opcode and the CRC-64 trailer.
  pub fn finish(&mut self) {
    if self.finished {
      return;
    }
    self.emit(&[RDB_OPCODE_EOF]);
    let checksum = self.crc.digest().to_le_bytes();
    self.buf.extend_from_slice(&checksum);
    self.finished = true;
  }

  /// Writes a type byte followed by the user key.
  fn header(&mut self, value_type: u8, key: &[u8]) {
    self.emit(&[value_type]);
    self.raw_string(key);
  }

  /// Writes one hash record.
  fn hash(&mut self, key: &[u8], field_li: &[HashField]) -> Result<()> {
    let field_ttl = field_li.iter().any(|field| field.expire_at_ms.is_some());
    if field_ttl && !self.version.supports_field_ttl() {
      return Err(Error::Rdb("RDB 10 cannot store hash field deadlines"));
    }
    let value_type = if field_ttl {
      RDB_TYPE_HASH_2
    } else {
      RDB_TYPE_HASH
    };
    self.header(value_type, key);
    self.encoded_len(field_li.len() as u64);
    for field in field_li {
      self.raw_string(&field.field);
      self.raw_string(&field.value);
      if field_ttl {
        // Valkey 9 reads a field deadline of -1 as persistent; an epoch-zero
        // deadline would expire the field as soon as the replica loads it.
        let expire_at_ms = match field.expire_at_ms {
          Some(expire_at_ms) => expire_at_ms,
          None => EXPIRY_NONE,
        };
        self.emit(&expire_at_ms.to_le_bytes());
      }
    }
    Ok(())
  }

  /// Writes one stream record and its consumer groups.
  fn stream(&mut self, record: &StreamRecord) {
    self.encoded_len(record.listpack_li.len() as u64);
    for listpack in &record.listpack_li {
      self.raw_string(&listpack.id);
      self.raw_string(&listpack.body);
    }
    self.encoded_len(record.length);
    self.stream_id(record.last_id);
    self.stream_id(record.first_id);
    self.stream_id(record.max_deleted_id);
    self.encoded_len(record.entries_added);
    self.encoded_len(record.group_li.len() as u64);
    for group in &record.group_li {
      self.group(group);
    }
  }

  /// Writes one consumer group.
  fn group(&mut self, group: &StreamGroup) {
    self.raw_string(&group.name);
    self.stream_id(group.last_id);
    self.encoded_len(group.entries_read);
    self.pending(&group.pending_li);
    self.encoded_len(group.consumer_li.len() as u64);
    for consumer in &group.consumer_li {
      self.consumer(consumer);
    }
  }

  /// Writes one consumer with its acknowledged identifier list.
  fn consumer(&mut self, consumer: &StreamConsumer) {
    self.raw_string(&consumer.name);
    self.emit(&consumer.seen_time_ms.to_le_bytes());
    if self.version == RdbVersion::V11 {
      self.emit(&consumer.active_time_ms.to_le_bytes());
    }
    self.encoded_len(consumer.pel_id_li.len() as u64);
    for id in &consumer.pel_id_li {
      self.emit(&id.to_wire());
    }
  }

  /// Writes a group pending-entry list including delivery metadata.
  fn pending(&mut self, pending_li: &[StreamPending]) {
    self.encoded_len(pending_li.len() as u64);
    for pending in pending_li {
      self.emit(&pending.id.to_wire());
      self.emit(&pending.delivery_time_ms.to_le_bytes());
      self.encoded_len(pending.delivery_count);
    }
  }

  /// Writes one 128-bit stream identifier.
  fn stream_id(&mut self, id: StreamId) {
    self.encoded_len(id.ms);
    self.encoded_len(id.seq);
  }

  /// Writes a raw length-prefixed byte string without integer or LZF coding.
  fn raw_string(&mut self, value: &[u8]) {
    self.encoded_len(value.len() as u64);
    self.emit(value);
  }

  /// Writes one RDB length using the canonical 6/14/32/64-bit encoding.
  fn encoded_len(&mut self, len: u64) {
    if len < (1 << 6) {
      self.emit(&[len as u8]);
    } else if len < (1 << 14) {
      let high = ((len >> 8) as u8) | 0x40;
      self.emit(&[high, len as u8]);
    } else if len <= u64::from(u32::MAX) {
      self.emit(&[0x80]);
      self.emit(&(len as u32).to_be_bytes());
    } else {
      self.emit(&[0x81]);
      self.emit(&len.to_be_bytes());
    }
  }

  /// Appends bytes and feeds them into the running checksum.
  fn emit(&mut self, data: &[u8]) {
    self.buf.extend_from_slice(data);
    self.crc.update(data);
  }
}

/// Encodes a complete snapshot with one database selection.
///
/// # Errors
///
/// Forwards a record encoding failure.
pub fn encode_snapshot(
  entry_li: &[SnapshotEntry],
  version: RdbVersion,
  db_size: u64,
  expires_size: u64,
) -> Result<Vec<u8>> {
  let mut writer = RdbWriter::new(version);
  writer.aux(b"redis-ver", b"9.0.0");
  writer.aux(b"redis-bits", b"64");
  let mut current_db = None;
  for entry in entry_li {
    if current_db != Some(entry.db_id) {
      writer.select_db(entry.db_id);
      writer.resize_db(db_size, expires_size);
      current_db = Some(entry.db_id);
    }
    writer.entry(entry)?;
  }
  writer.finish();
  Ok(writer.take_chunk())
}

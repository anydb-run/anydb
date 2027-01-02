//! Streaming RDB v10/v11 and Valkey 9 (80/81) decoder mirroring the encoder.
//!
//! [`RdbParser`] consumes arbitrary byte chunks and yields one complete
//! top-level item at a time, while [`RdbDecoder`] folds the database selector,
//! the expiry opcodes, the entry records and the RDB 81 inline commands into
//! [`RdbEntry`] values. The parser validates the magic header, the version, the
//! trailing CRC-64 and every declared length before allocating, so a malformed,
//! truncated or oversized frame fails with [`Error::Corrupt`] instead of growing
//! memory.

use anydb_valkey_proto::{Error as ProtoError, RespDecoder};
use zerocopy::{FromBytes, byteorder::little_endian::I32 as LeI32Wire};

use crate::{
  error::{Error, Result},
  inbound::command_arg_li,
  rdb::{
    body::read_body,
    crc64::Crc64,
    model::{SnapshotEntry, SnapshotValue},
    str_codec::{Attempt, DecodeBudget, plain_len, read_string},
    write::{
      RDB_CHECKSUM_LEN, RDB_MAGIC_LEN, RDB_MODULE_OPCODE_UINT, RDB_OPCODE_AUX, RDB_OPCODE_EOF,
      RDB_OPCODE_EXPIRETIME, RDB_OPCODE_EXPIRETIME_MS, RDB_OPCODE_FREQ, RDB_OPCODE_FUNCTION2,
      RDB_OPCODE_IDLE, RDB_OPCODE_MODULE_AUX, RDB_OPCODE_RESIZEDB, RDB_OPCODE_SELECTDB,
      RDB_OPCODE_SLOT_INFO, RDB_OPCODE_UPDATE, RdbMagic, RdbVersion, read_le_u64,
    },
  },
};

/// Default cap of one undecoded record.
pub const DEFAULT_RDB_BUFFER_BYTES: usize = 128 * 1024 * 1024;
/// Default cap of one key, string, listpack or aux value.
pub const DEFAULT_RDB_STRING_BYTES: usize = 64 * 1024 * 1024;
/// Default cap of one container element count.
pub const DEFAULT_RDB_ELEMENT_CNT: u64 = 1 << 24;
/// Idle buffer capacity ceiling before shrinking after a large record drains.
const RDB_IDLE_CAP: usize = 64 * 1024;

/// Cluster slot ceiling enforced on `RDB_OPCODE_SLOT_INFO`.
const CLUSTER_SLOTS: u64 = 16_384;

/// Element slots preallocated before the payload proves its count.
pub(super) const PREALLOC_CAP: usize = 64;

/// Allocation and frame bounds of one decoder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RdbLimit {
  /// Largest single record the parser may buffer before rejecting it.
  pub buffer_bytes: usize,
  /// Largest key, string, listpack or aux value accepted.
  pub string_bytes: usize,
  /// Largest element count one container may declare.
  pub element_cnt: u64,
  /// Maximum decoded/decompressed bytes permitted inside one record.
  pub decompressed_bytes: usize,
  /// Whether an all-zero trailing CRC-64 disables checksum verification.
  pub allow_zero_checksum: bool,
}

impl Default for RdbLimit {
  #[inline]
  fn default() -> Self {
    Self {
      buffer_bytes: DEFAULT_RDB_BUFFER_BYTES,
      string_bytes: DEFAULT_RDB_STRING_BYTES,
      element_cnt: DEFAULT_RDB_ELEMENT_CNT,
      decompressed_bytes: DEFAULT_RDB_BUFFER_BYTES,
      allow_zero_checksum: false,
    }
  }
}

/// One AUX metadata pair carried by a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RdbAux {
  /// Metadata key.
  pub key: Vec<u8>,
  /// Metadata value.
  pub value: Vec<u8>,
}

/// One `RESIZEDB` hint carried by a snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RdbResize {
  /// Advertised key count of the selected database.
  pub db_size: u64,
  /// Advertised expiring key count of the selected database.
  pub expires_size: u64,
}

/// One decoded top-level item of an RDB stream.
#[derive(Debug, Clone, PartialEq)]
pub enum RdbItem {
  /// Auxiliary metadata pair.
  Aux(RdbAux),
  /// Database selector.
  SelectDb(u64),
  /// Hash table resize hint.
  ResizeDb(RdbResize),
  /// Millisecond expiry of the next key.
  ExpireAtMs(u64),
  /// Legacy second expiry of the next key.
  ExpireAtSec(u64),
  /// One key record.
  Entry {
    /// User key bytes.
    key: Vec<u8>,
    /// Decoded container body.
    value: SnapshotValue,
  },
  /// One inline replication command carried by RDB 81.
  Update(Vec<Vec<u8>>),
  /// End of the stream, with the validated CRC-64 when it was written.
  Eof {
    /// Computed checksum, or `None` when the writer disabled it.
    checksum: Option<u64>,
  },
}

/// One decoded RDB stream record.
#[derive(Debug, Clone, PartialEq)]
pub enum RdbEntry {
  /// One snapshot key.
  Entry(SnapshotEntry),
  /// One inline replication command of RDB 81.
  Update(Vec<Vec<u8>>),
}

/// Outcome of one parsing attempt.
pub(super) enum Decoded<T> {
  /// A complete value and the absolute position after it.
  Done(T, usize),
  /// More input is required before the value can be decoded.
  Incomplete,
}

/// Incremental RDB item parser.
#[derive(Debug, Clone)]
pub struct RdbParser {
  buf: Vec<u8>,
  pos: usize,
  crc: Crc64,
  limit: RdbLimit,
  version: Option<RdbVersion>,
  header_done: bool,
  pending_evict: bool,
  eof: bool,
  eof_done: bool,
}

impl Default for RdbParser {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl RdbParser {
  /// Builds a parser with the default bounds.
  #[must_use]
  pub fn new() -> Self {
    Self::with_limit(RdbLimit::default())
  }

  /// Builds a parser with explicit bounds.
  #[must_use]
  pub fn with_limit(limit: RdbLimit) -> Self {
    Self {
      buf: Vec::with_capacity(1024),
      pos: 0,
      crc: Crc64::new(),
      limit,
      version: None,
      header_done: false,
      pending_evict: false,
      eof: false,
      eof_done: false,
    }
  }

  /// Dialect declared by the magic header, once decoded.
  #[inline]
  #[must_use]
  pub const fn version(&self) -> Option<RdbVersion> {
    self.version
  }

  /// Whether the EOF trailer was fully consumed.
  #[inline]
  #[must_use]
  pub const fn is_finished(&self) -> bool {
    self.eof_done
  }

  /// Bytes buffered after the last committed item.
  #[inline]
  #[must_use]
  pub const fn buffered_byte(&self) -> usize {
    self.buf.len() - self.pos
  }

  /// Appends one received chunk while enforcing the configured buffer bound.
  ///
  /// Compacts the internal ring lazily only when empty or when tail spare
  /// capacity cannot absorb `chunk` and at least half of the buffer was
  /// already consumed, avoiding repeated `O(N)` `drain` shifts across chunks.
  ///
  /// # Errors
  ///
  /// Rejects chunks that would grow unconsumed buffered bytes past
  /// `RdbLimit::buffer_bytes`.
  pub fn feed(&mut self, chunk: &[u8]) -> Result<()> {
    let avail = self.available();
    if avail.saturating_add(chunk.len()) > self.limit.buffer_bytes {
      return Err(Error::Corrupt);
    }
    if avail == 0 {
      self.buf.clear();
      self.pos = 0;
      if self.buf.capacity() > RDB_IDLE_CAP && chunk.len() <= RDB_IDLE_CAP {
        self.buf.shrink_to(RDB_IDLE_CAP);
      }
    } else if self.pos > 0 && self.buf.len() + chunk.len() > self.buf.capacity() {
      let half_dead = self.pos >= self.buf.len() / 2;
      let fits_after_compact = avail.saturating_add(chunk.len()) <= self.buf.capacity();
      if half_dead || fits_after_compact {
        self.buf.copy_within(self.pos.., 0);
        self.buf.truncate(avail);
        self.pos = 0;
      }
    }
    self.buf.extend_from_slice(chunk);
    Ok(())
  }

  /// Returns the next complete item, or `None` when more input is required.
  ///
  /// # Errors
  ///
  /// Rejects a bad magic header, an unsupported version, a malformed length, a
  /// record above the configured bound and a mismatching CRC-64.
  pub fn next_item(&mut self) -> Result<Option<RdbItem>> {
    loop {
      if self.eof_done {
        return Ok(None);
      }
      if !self.header_done {
        if self.available() < RDB_MAGIC_LEN {
          return self.stall();
        }
        let start = self.pos;
        let (magic, _) =
          RdbMagic::ref_from_prefix(&self.buf[start..]).map_err(|_| Error::Corrupt)?;
        let version = RdbVersion::from_magic(&magic.bytes).ok_or(Error::Corrupt)?;
        self.version = Some(version);
        self.commit(RDB_MAGIC_LEN);
        self.header_done = true;
      }
      if self.eof {
        if self.available() < RDB_CHECKSUM_LEN {
          return self.stall();
        }
        let start = self.pos;
        let (stored, width) =
          read_le_u64(&self.buf[start..start + RDB_CHECKSUM_LEN]).ok_or(Error::Corrupt)?;
        self.pos += width;
        self.eof_done = true;
        let computed = self.crc.digest();
        if stored == 0 {
          if !self.limit.allow_zero_checksum {
            return Err(Error::Corrupt);
          }
        } else if stored != computed {
          return Err(Error::Corrupt);
        }
        return Ok(Some(RdbItem::Eof {
          checksum: (stored != 0).then_some(computed),
        }));
      }
      if self.available() == 0 {
        return self.stall();
      }
      let start = self.pos;
      let opcode = self.buf[start];
      if opcode == RDB_OPCODE_EOF {
        if self.pending_evict {
          return Err(Error::Corrupt);
        }
        self.commit(1);
        self.eof = true;
        continue;
      }
      let raw = &self.buf[start + 1..];
      // Opcodes that annotate the next record or carry out-of-band state are
      // consumed here and never surface as snapshot items.
      match opcode {
        RDB_OPCODE_IDLE => {
          let Decoded::Done((_, next), _) = plain_len(raw, 0)? else {
            return self.stall();
          };
          self.pending_evict = true;
          self.commit(1 + next);
          continue;
        }
        RDB_OPCODE_FREQ => {
          if raw.is_empty() {
            return self.stall();
          }
          self.pending_evict = true;
          self.commit(2);
          continue;
        }
        RDB_OPCODE_SLOT_INFO => {
          let Decoded::Done((_, next), _) = slot_info_len(raw)? else {
            return self.stall();
          };
          self.commit(1 + next);
          continue;
        }
        RDB_OPCODE_UPDATE => {
          // Inline replication commands are only defined from version 81 on.
          if self.version.is_none_or(|version| version.number() < 81) {
            return Err(Error::Corrupt);
          }
          let Decoded::Done(arg_li, next) = parse_resp_command(raw, &self.limit)? else {
            return self.stall();
          };
          self.commit(1 + next);
          return Ok(Some(RdbItem::Update(arg_li)));
        }
        _ => {}
      }
      let version = self.version.ok_or(Error::Corrupt)?;
      let item = match opcode {
        RDB_OPCODE_AUX => {
          if self.pending_evict {
            return Err(Error::Corrupt);
          }
          aux_item(raw, &self.limit)
        }
        RDB_OPCODE_SELECTDB => {
          if self.pending_evict {
            return Err(Error::Corrupt);
          }
          match plain_len(raw, 0)? {
            Decoded::Done((db_id, next), _) => Ok(Decoded::Done(RdbItem::SelectDb(db_id), next)),
            Decoded::Incomplete => Ok(Decoded::Incomplete),
          }
        }
        RDB_OPCODE_RESIZEDB => {
          if self.pending_evict {
            return Err(Error::Corrupt);
          }
          resize_item(raw)
        }
        RDB_OPCODE_EXPIRETIME_MS => expire_item(raw, true),
        RDB_OPCODE_EXPIRETIME => expire_item(raw, false),
        RDB_OPCODE_FUNCTION2 => {
          return Err(Error::Link("replicated functions are not supported"));
        }
        RDB_OPCODE_MODULE_AUX => {
          let Decoded::Done((), _) = module_aux_header(raw)? else {
            return self.stall();
          };
          return Err(Error::Link("module aux data is not supported"));
        }
        value_type => entry_item(raw, value_type, version, &self.limit),
      }?;
      let Decoded::Done(item, next) = item else {
        return self.stall();
      };
      if matches!(item, RdbItem::Entry { .. }) {
        self.pending_evict = false;
      }
      self.commit(1 + next);
      return Ok(Some(item));
    }
  }

  /// Bytes buffered but not yet committed.
  #[inline]
  fn available(&self) -> usize {
    self.buf.len() - self.pos
  }

  /// Reports a truncated record, rejecting one that exceeds the buffer bound.
  fn stall(&self) -> Result<Option<RdbItem>> {
    if self.available() > self.limit.buffer_bytes {
      return Err(Error::Corrupt);
    }
    Ok(None)
  }

  /// Feeds `cnt` committed bytes into the running checksum.
  fn commit(&mut self, cnt: usize) {
    self.crc.update(&self.buf[self.pos..self.pos + cnt]);
    self.pos += cnt;
  }
}

/// Incremental decoder folding RDB items into consistent snapshot entries.
#[derive(Debug, Clone)]
pub struct RdbDecoder {
  parser: RdbParser,
  db_id: u64,
  expire_at_ms: Option<u64>,
  aux_li: Vec<RdbAux>,
  resize_li: Vec<RdbResize>,
  checksum: Option<u64>,
  finished: bool,
}

impl Default for RdbDecoder {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl RdbDecoder {
  /// Builds a decoder with the default bounds.
  #[must_use]
  pub fn new() -> Self {
    Self::with_limit(RdbLimit::default())
  }

  /// Builds a decoder with explicit bounds.
  #[must_use]
  pub fn with_limit(limit: RdbLimit) -> Self {
    Self {
      parser: RdbParser::with_limit(limit),
      db_id: 0,
      expire_at_ms: None,
      aux_li: Vec::new(),
      resize_li: Vec::new(),
      checksum: None,
      finished: false,
    }
  }

  /// Appends one received chunk while enforcing `RdbLimit::buffer_bytes`.
  pub fn feed(&mut self, chunk: &[u8]) -> Result<()> {
    self.parser.feed(chunk)
  }

  /// Dialect declared by the magic header, once decoded.
  #[inline]
  #[must_use]
  pub const fn version(&self) -> Option<RdbVersion> {
    self.parser.version()
  }

  /// Whether the EOF trailer was already decoded.
  #[inline]
  #[must_use]
  pub const fn is_finished(&self) -> bool {
    self.finished
  }

  /// Bytes buffered after the last decoded entry.
  #[inline]
  #[must_use]
  pub const fn buffered_byte(&self) -> usize {
    self.parser.buffered_byte()
  }

  /// Trailing CRC-64, or `None` when the writer disabled it.
  #[inline]
  #[must_use]
  pub const fn checksum(&self) -> Option<u64> {
    self.checksum
  }

  /// AUX pairs decoded so far.
  #[inline]
  #[must_use]
  pub fn aux_li(&self) -> &[RdbAux] {
    &self.aux_li
  }

  /// `RESIZEDB` hints decoded so far.
  #[inline]
  #[must_use]
  pub fn resize_li(&self) -> &[RdbResize] {
    &self.resize_li
  }

  /// Returns the next decoded snapshot entry or inline update command.
  ///
  /// # Errors
  ///
  /// Forwards every parser rejection, plus a second expiry opcode without an
  /// intervening key.
  pub fn next_entry(&mut self) -> Result<Option<RdbEntry>> {
    loop {
      let Some(item) = self.parser.next_item()? else {
        return Ok(None);
      };
      match item {
        RdbItem::Aux(aux) => {
          if self.expire_at_ms.is_some() {
            return Err(Error::Corrupt);
          }
          self.aux_li.push(aux);
        }
        RdbItem::SelectDb(db_id) => {
          if self.expire_at_ms.is_some() {
            return Err(Error::Corrupt);
          }
          self.db_id = db_id;
        }
        RdbItem::ResizeDb(resize) => {
          if self.expire_at_ms.is_some() {
            return Err(Error::Corrupt);
          }
          self.resize_li.push(resize);
        }
        RdbItem::ExpireAtMs(expire_at_ms) | RdbItem::ExpireAtSec(expire_at_ms) => {
          if self.expire_at_ms.replace(expire_at_ms).is_some() {
            return Err(Error::Corrupt);
          }
        }
        RdbItem::Entry { key, value } => {
          return Ok(Some(RdbEntry::Entry(SnapshotEntry {
            db_id: self.db_id,
            key,
            expire_at_ms: self.expire_at_ms.take(),
            value,
          })));
        }
        // An inline command never interrupts the key that follows it, so the
        // pending expiry stays armed across the update.
        RdbItem::Update(arg_li) => return Ok(Some(RdbEntry::Update(arg_li))),
        RdbItem::Eof { checksum } => {
          // An expiry opcode must be followed by the key it belongs to, so a
          // dangling one right before `EOF` marks a truncated snapshot.
          if self.expire_at_ms.is_some() {
            return Err(Error::Corrupt);
          }
          self.checksum = checksum;
          self.finished = true;
          return Ok(None);
        }
      }
    }
  }

  /// Drains every pending entry and validates the EOF trailer.
  ///
  /// # Errors
  ///
  /// Rejects a stream that ends before its EOF trailer or that carries a
  /// malformed record.
  pub fn finish(&mut self) -> Result<()> {
    while self.next_entry()?.is_some() {}
    if self.finished {
      Ok(())
    } else {
      Err(Error::Corrupt)
    }
  }
}

/// Decodes one complete snapshot byte string.
///
/// # Errors
///
/// Forwards every decoder rejection.
pub fn decode_snapshot(raw: &[u8]) -> Result<Vec<SnapshotEntry>> {
  let mut decoder = RdbDecoder::new();
  let mut entry_li = Vec::new();
  for chunk in raw.chunks(DEFAULT_RDB_BUFFER_BYTES.max(1)) {
    decoder.feed(chunk)?;
    while let Some(entry) = decoder.next_entry()? {
      // Inline updates are not key snapshot entries; callers that replicate
      // them drive `RdbDecoder::next_entry` directly.
      if let RdbEntry::Entry(entry) = entry {
        entry_li.push(entry);
      }
    }
  }
  decoder.finish()?;
  if decoder.buffered_byte() != 0 {
    return Err(Error::Corrupt);
  }
  Ok(entry_li)
}

/// Borrows `len` bytes at `at`.
pub(super) fn slice_at(raw: &[u8], at: usize, len: usize) -> Option<&[u8]> {
  at.checked_add(len).and_then(|end| raw.get(at..end))
}

/// Validates the framing header of `RDB_OPCODE_MODULE_AUX`.
fn module_aux_header(raw: &[u8]) -> Attempt<()> {
  let Decoded::Done((_, after_id), _) = plain_len(raw, 0)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((when_opcode, after_op), _) = plain_len(raw, after_id)? else {
    return Ok(Decoded::Incomplete);
  };
  if when_opcode != u64::from(RDB_MODULE_OPCODE_UINT) {
    return Err(Error::Corrupt);
  }
  let Decoded::Done((_, after_when), _) = plain_len(raw, after_op)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done((), after_when))
}

/// Decodes one AUX pair.
fn aux_item(raw: &[u8], limit: &RdbLimit) -> Attempt<RdbItem> {
  let mut budget = DecodeBudget::new(limit.decompressed_bytes);
  let Decoded::Done(key, key_next) = read_string(raw, 0, limit, &mut budget)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done(value, value_next) = read_string(raw, key_next, limit, &mut budget)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done(
    RdbItem::Aux(RdbAux { key, value }),
    value_next,
  ))
}

/// Decodes one `RESIZEDB` hint.
fn resize_item(raw: &[u8]) -> Attempt<RdbItem> {
  let Decoded::Done((db_size, db_next), _) = plain_len(raw, 0)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((expires_size, expires_next), _) = plain_len(raw, db_next)? else {
    return Ok(Decoded::Incomplete);
  };
  if expires_size > db_size {
    return Err(Error::Corrupt);
  }
  Ok(Decoded::Done(
    RdbItem::ResizeDb(RdbResize {
      db_size,
      expires_size,
    }),
    expires_next,
  ))
}

/// Consumes the slot id, key count and expiring count of a `SLOT_INFO` record.
fn slot_info_len(raw: &[u8]) -> Attempt<(u64, usize)> {
  let Decoded::Done((slot_id, first), _) = plain_len(raw, 0)? else {
    return Ok(Decoded::Incomplete);
  };
  if slot_id >= CLUSTER_SLOTS {
    return Err(Error::Corrupt);
  }
  let Decoded::Done((slot_size, second), _) = plain_len(raw, first)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((expires_slot_size, third), _) = plain_len(raw, second)? else {
    return Ok(Decoded::Incomplete);
  };
  if expires_slot_size > slot_size {
    return Err(Error::Corrupt);
  }
  Ok(Decoded::Done((slot_id, third), third))
}

/// Parses one complete RESP command embedded by the `UPDATE` opcode.
fn parse_resp_command(raw: &[u8], limit: &RdbLimit) -> Attempt<Vec<Vec<u8>>> {
  let mut decoder = RespDecoder::new(raw);
  let frame = match decoder.next_frame() {
    Ok(Some(frame)) => frame,
    Ok(None) | Err(ProtoError::Incomplete) => return Ok(Decoded::Incomplete),
    Err(_) => return Err(Error::Corrupt),
  };
  let used = decoder.position();
  if used == 0 || used > limit.buffer_bytes {
    return Err(Error::Corrupt);
  }
  Ok(Decoded::Done(command_arg_li(&frame)?, used))
}

/// Decodes one millisecond or legacy second expiry.
fn expire_item(raw: &[u8], millisecond: bool) -> Attempt<RdbItem> {
  if millisecond {
    let Some((value, used)) = read_le_u64(raw) else {
      return Ok(Decoded::Incomplete);
    };
    if value > i64::MAX as u64 {
      return Err(Error::Corrupt);
    }
    Ok(Decoded::Done(RdbItem::ExpireAtMs(value), used))
  } else {
    let Some(bytes) = slice_at(raw, 0, 4) else {
      return Ok(Decoded::Incomplete);
    };
    let (sec, _) = LeI32Wire::ref_from_prefix(bytes).map_err(|_| Error::Corrupt)?;
    let sec_i64 = i64::from(sec.get());
    if sec_i64 < 0 {
      return Err(Error::Corrupt);
    }
    let value = (sec_i64 as u64).checked_mul(1000).ok_or(Error::Corrupt)?;
    Ok(Decoded::Done(RdbItem::ExpireAtSec(value), 4))
  }
}

/// Decodes one key record of the given RDB type.
fn entry_item(
  raw: &[u8],
  value_type: u8,
  version: RdbVersion,
  limit: &RdbLimit,
) -> Attempt<RdbItem> {
  let mut budget = DecodeBudget::new(limit.decompressed_bytes);
  let Decoded::Done(key, key_next) = read_string(raw, 0, limit, &mut budget)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done(value, body_next) =
    read_body(raw, key_next, value_type, version, limit, &mut budget)?
  else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done(RdbItem::Entry { key, value }, body_next))
}

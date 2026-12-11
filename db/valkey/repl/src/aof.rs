//! Streaming RESP AOF export and incremental replay.
//!
//! [`AofWriter`] renders snapshot rows as canonical RESP commands and
//! [`AofReader`] replays them into [`AofEntry`] values. Both honor an
//! [`AbortToken`], a [`TimeoutBudget`] and [`MAX_AOF_FRAME_BYTES`].

use core::str;
use std::{mem::take, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_valkey_proto::{RespDecoder, RespFrame};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{Error, Result},
  rdb::{HashField, StreamId, ZSetItem},
  score::score_text,
};

/// Largest single AOF command accepted or emitted.
pub const MAX_AOF_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Largest pending output buffer [`AofWriter`] may accumulate before `take`.
pub const MAX_AOF_BUFFER_BYTES: usize = 64 * 1024 * 1024;

/// Command names emitted by the writer and understood by the reader.
const CMD_SELECT: &[u8] = b"SELECT";
const CMD_DEL: &[u8] = b"DEL";
const CMD_SET: &[u8] = b"SET";
const CMD_PEXPIREAT: &[u8] = b"PEXPIREAT";
const CMD_HSET: &[u8] = b"HSET";
const CMD_HMSET: &[u8] = b"HMSET";
const CMD_HPEXPIREAT: &[u8] = b"HPEXPIREAT";
const CMD_RPUSH: &[u8] = b"RPUSH";
const CMD_SADD: &[u8] = b"SADD";
const CMD_ZADD: &[u8] = b"ZADD";
const CMD_XADD: &[u8] = b"XADD";
const TOKEN_FIELDS: &[u8] = b"FIELDS";

/// One field/value pair of an exported stream entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AofStreamField {
  /// Field name bytes.
  pub field: Vec<u8>,
  /// Field value bytes.
  pub value: Vec<u8>,
}

/// One exported stream entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AofStreamEntry {
  /// Entry identifier.
  pub id: StreamId,
  /// Field/value pairs in wire order.
  pub field_li: Vec<AofStreamField>,
}

/// Container body of one exported key.
#[derive(Debug, Clone, PartialEq)]
pub enum AofValue {
  /// String value.
  String(Vec<u8>),
  /// Hash fields with their optional deadlines.
  Hash(Vec<HashField>),
  /// List elements in list order.
  List(Vec<Vec<u8>>),
  /// Set members.
  Set(Vec<Vec<u8>>),
  /// Sorted-set members.
  ZSet(Vec<ZSetItem>),
  /// Stream entries ordered by identifier.
  Stream(Vec<AofStreamEntry>),
}

/// One replayed AOF record.
#[derive(Debug, Clone, PartialEq)]
pub enum AofEntry {
  /// Whole-key deletion.
  Delete {
    /// Valkey database number.
    db_id: u64,
    /// User key bytes.
    key: Vec<u8>,
  },
  /// Key body and optional absolute deadline.
  Put {
    /// Valkey database number.
    db_id: u64,
    /// User key bytes.
    key: Vec<u8>,
    /// Absolute Unix-millisecond deadline; `None` means persistent.
    expire_at_ms: Option<u64>,
    /// Container body.
    value: AofValue,
  },
}

impl AofEntry {
  /// Database the record belongs to.
  #[inline]
  #[must_use]
  pub const fn db_id(&self) -> u64 {
    match self {
      Self::Delete { db_id, .. } | Self::Put { db_id, .. } => *db_id,
    }
  }

  /// User key bytes.
  #[inline]
  #[must_use]
  pub fn key(&self) -> &[u8] {
    match self {
      Self::Delete { key, .. } | Self::Put { key, .. } => key,
    }
  }
}

/// Streaming RESP command writer.
#[derive(Debug, Clone)]
pub struct AofWriter {
  buf: Vec<u8>,
  db_id: Option<u64>,
}

impl Default for AofWriter {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl AofWriter {
  /// Builds a RESP2 writer.
  #[must_use]
  pub fn new() -> Self {
    Self {
      buf: Vec::with_capacity(1024),
      db_id: None,
    }
  }

  /// Bytes buffered since the last [`Self::take`].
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

  /// Moves the buffered commands out.
  #[must_use]
  pub fn take(&mut self) -> Vec<u8> {
    take(&mut self.buf)
  }

  /// Appends the commands of one record.
  ///
  /// # Errors
  ///
  /// Rejects a cancelled or timed-out call, a NaN sorted-set score, a command
  /// above [`MAX_AOF_FRAME_BYTES`] and a buffer above [`MAX_AOF_BUFFER_BYTES`].
  pub fn write(
    &mut self,
    entry: &AofEntry,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    let db_id = entry.db_id();
    self.select(db_id, budget, abort)?;
    match entry {
      AofEntry::Delete { key, .. } => self.command(&[CMD_DEL, key], budget, abort),
      AofEntry::Put {
        key,
        expire_at_ms,
        value,
        ..
      } => {
        let written = self.write_body(key, value, budget, abort)?;
        match expire_at_ms {
          Some(expire_at_ms) if written => {
            let mut expire_text = itoa::Buffer::new();
            let text = expire_text.format(*expire_at_ms);
            self.command(&[CMD_PEXPIREAT, key, text.as_bytes()], budget, abort)
          }
          _ => Ok(()),
        }
      }
    }
  }

  fn select(&mut self, db_id: u64, budget: TimeoutBudget, abort: &AbortToken) -> Result<()> {
    if self.db_id == Some(db_id) {
      return Ok(());
    }
    let mut db_text = itoa::Buffer::new();
    self.command(
      &[CMD_SELECT, db_text.format(db_id).as_bytes()],
      budget,
      abort,
    )?;
    self.db_id = Some(db_id);
    Ok(())
  }

  /// Emits the body commands of one key and reports whether any was written.
  fn write_body(
    &mut self,
    key: &[u8],
    value: &AofValue,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<bool> {
    match value {
      AofValue::String(value) => {
        self.command(&[CMD_SET, key, value], budget, abort)?;
        Ok(true)
      }
      AofValue::Hash(field_li) => self.write_hash(key, field_li, budget, abort),
      AofValue::List(element_li) => {
        if element_li.is_empty() {
          return Ok(false);
        }
        let mut arg_li = Vec::with_capacity(2 + element_li.len());
        arg_li.push(CMD_RPUSH);
        arg_li.push(key);
        for element in element_li {
          arg_li.push(element.as_slice());
        }
        self.command(&arg_li, budget, abort)?;
        Ok(true)
      }
      AofValue::Set(member_li) => {
        if member_li.is_empty() {
          return Ok(false);
        }
        let mut arg_li = Vec::with_capacity(2 + member_li.len());
        arg_li.push(CMD_SADD);
        arg_li.push(key);
        for member in member_li {
          arg_li.push(member.as_slice());
        }
        self.command(&arg_li, budget, abort)?;
        Ok(true)
      }
      AofValue::ZSet(item_li) => {
        if item_li.is_empty() {
          return Ok(false);
        }
        // `NaN` has no textual form the reader accepts, so writing it would
        // emit a `ZADD` that replays as `Error::Corrupt` instead of a score.
        if item_li.iter().any(|item| item.score.is_nan()) {
          return Err(Error::Aof("NaN sorted-set score"));
        }
        let score_li: Vec<String> = item_li.iter().map(|item| score_text(item.score)).collect();
        let mut arg_li = Vec::with_capacity(2 + item_li.len() * 2);
        arg_li.push(CMD_ZADD);
        arg_li.push(key);
        for (item, score) in item_li.iter().zip(score_li.iter()) {
          arg_li.push(score.as_bytes());
          arg_li.push(item.member.as_slice());
        }
        self.command(&arg_li, budget, abort)?;
        Ok(true)
      }
      AofValue::Stream(entry_li) => {
        let mut written = false;
        for entry in entry_li {
          let mut id_text = Vec::with_capacity(21);
          let mut ms_text = itoa::Buffer::new();
          id_text.extend_from_slice(ms_text.format(entry.id.ms).as_bytes());
          id_text.push(b'-');
          let mut seq_text = itoa::Buffer::new();
          id_text.extend_from_slice(seq_text.format(entry.id.seq).as_bytes());
          let mut arg_li = Vec::with_capacity(3 + entry.field_li.len() * 2);
          arg_li.push(CMD_XADD);
          arg_li.push(key);
          arg_li.push(id_text.as_slice());
          for field in &entry.field_li {
            arg_li.push(field.field.as_slice());
            arg_li.push(field.value.as_slice());
          }
          self.command(&arg_li, budget, abort)?;
          written = true;
        }
        Ok(written)
      }
    }
  }

  /// Emits one hash body plus the field deadlines that are set.
  fn write_hash(
    &mut self,
    key: &[u8],
    field_li: &[HashField],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<bool> {
    if field_li.is_empty() {
      return Ok(false);
    }
    let mut arg_li = Vec::with_capacity(2 + field_li.len() * 2);
    arg_li.push(CMD_HSET);
    arg_li.push(key);
    for field in field_li {
      arg_li.push(field.field.as_slice());
      arg_li.push(field.value.as_slice());
    }
    self.command(&arg_li, budget, abort)?;
    for field in field_li {
      if let Some(expire_at_ms) = field.expire_at_ms {
        let mut expire_text = itoa::Buffer::new();
        let text = expire_text.format(expire_at_ms);
        self.command(
          &[
            CMD_HPEXPIREAT,
            key,
            text.as_bytes(),
            TOKEN_FIELDS,
            b"1",
            &field.field,
          ],
          budget,
          abort,
        )?;
      }
    }
    Ok(true)
  }

  /// Appends one RESP2 command frame straight into the output buffer.
  ///
  /// The frame is rendered in place instead of through an intermediate
  /// [`RespFrame`] tree, so emitting a command never allocates a second copy of
  /// its arguments.
  fn command(&mut self, arg_li: &[&[u8]], budget: TimeoutBudget, abort: &AbortToken) -> Result<()> {
    checkpoint(budget, abort)?;
    let frame_len = arg_li.iter().fold(
      1 + decimal_digit_cnt(arg_li.len() as u64) + 2,
      |acc, arg| acc + 1 + decimal_digit_cnt(arg.len() as u64) + 2 + arg.len() + 2,
    );
    if frame_len > MAX_AOF_FRAME_BYTES {
      return Err(Error::Corrupt);
    }
    if self.buf.len().saturating_add(frame_len) > MAX_AOF_BUFFER_BYTES {
      return Err(Error::Aof("AOF output buffer exceeded its bound"));
    }
    let mut num = itoa::Buffer::new();
    self.buf.push(b'*');
    self
      .buf
      .extend_from_slice(num.format(arg_li.len()).as_bytes());
    self.buf.extend_from_slice(b"\r\n");
    for arg in arg_li {
      self.buf.push(b'$');
      self.buf.extend_from_slice(num.format(arg.len()).as_bytes());
      self.buf.extend_from_slice(b"\r\n");
      self.buf.extend_from_slice(arg);
      self.buf.extend_from_slice(b"\r\n");
    }
    Ok(())
  }
}

/// Streaming RESP command reader.
#[derive(Debug)]
pub struct AofReader<'a> {
  raw: &'a [u8],
  pos: usize,
  db_id: u64,
  pending: Option<AofEntry>,
}

impl<'a> AofReader<'a> {
  /// Wraps one complete AOF byte string.
  #[inline]
  #[must_use]
  pub const fn new(raw: &'a [u8]) -> Self {
    Self {
      raw,
      pos: 0,
      db_id: 0,
      pending: None,
    }
  }

  /// Database selected after the records decoded so far.
  #[inline]
  #[must_use]
  pub const fn db_id(&self) -> u64 {
    self.db_id
  }

  /// Returns the next complete record, or `None` at the end of the payload.
  ///
  /// # Errors
  ///
  /// Rejects a cancelled or timed-out call, a truncated frame, an oversized
  /// frame and any command outside the AOF rewrite subset.
  pub fn next_entry(
    &mut self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<AofEntry>> {
    loop {
      checkpoint(budget, abort)?;
      if self.pos == self.raw.len() {
        return Ok(self.pending.take());
      }
      let mut decoder = RespDecoder::new(&self.raw[self.pos..]);
      let frame = match decoder.next_frame() {
        Ok(Some(frame)) => frame,
        // Trailing bytes that do not form a complete frame are a truncated
        // payload, never a clean end of stream.
        Ok(None) => return Err(Error::Corrupt),
        Err(_) => return Err(Error::Corrupt),
      };
      let used = decoder.position();
      if used == 0 || used > MAX_AOF_FRAME_BYTES {
        return Err(Error::Corrupt);
      }
      self.pos = self.pos.checked_add(used).ok_or(Error::Corrupt)?;
      let arg_li = frame_arg_li(&frame)?;
      if let Some(entry) = self.apply(&arg_li)? {
        return Ok(Some(entry));
      }
    }
  }

  /// Merges one command into the pending record.
  fn apply(&mut self, arg_li: &[Vec<u8>]) -> Result<Option<AofEntry>> {
    let Some((name, rest)) = arg_li.split_first() else {
      return Err(Error::Corrupt);
    };
    if name.eq_ignore_ascii_case(CMD_SELECT) {
      let [db] = rest else {
        return Err(Error::Corrupt);
      };
      self.db_id = parse_u64(db)?;
      return Ok(self.pending.take());
    }
    if name.eq_ignore_ascii_case(CMD_DEL) {
      let [key] = rest else {
        return Err(Error::Corrupt);
      };
      let entry = AofEntry::Delete {
        db_id: self.db_id,
        key: key.clone(),
      };
      return Ok(self.pending.replace(entry));
    }
    if name.eq_ignore_ascii_case(CMD_SET) {
      let [key, value] = rest else {
        return Err(Error::Corrupt);
      };
      return Ok(self.replace_put(key, AofValue::String(value.clone())));
    }
    if name.eq_ignore_ascii_case(CMD_PEXPIREAT) {
      let [key, expire] = rest else {
        return Err(Error::Corrupt);
      };
      let expire_at_ms = parse_u64(expire)?;
      let Some(AofEntry::Put {
        key: pending_key,
        expire_at_ms: pending_expire,
        ..
      }) = self.pending.as_mut()
      else {
        return Err(Error::Corrupt);
      };
      if pending_key != key {
        return Err(Error::Corrupt);
      }
      *pending_expire = Some(expire_at_ms);
      return Ok(None);
    }
    if name.eq_ignore_ascii_case(CMD_HSET) || name.eq_ignore_ascii_case(CMD_HMSET) {
      let Some((key, pair_li)) = rest.split_first() else {
        return Err(Error::Corrupt);
      };
      if pair_li.is_empty() || !pair_li.len().is_multiple_of(2) {
        return Err(Error::Corrupt);
      }
      let field_li = pair_li
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| HashField {
          field: pair[0].clone(),
          value: pair[1].clone(),
          expire_at_ms: None,
        })
        .collect();
      return self.merge_hash(key, field_li);
    }
    if name.eq_ignore_ascii_case(CMD_HPEXPIREAT) {
      let Some((key, tail)) = rest.split_first() else {
        return Err(Error::Corrupt);
      };
      let [expire, token, cnt, field_li @ ..] = tail else {
        return Err(Error::Corrupt);
      };
      if !token.eq_ignore_ascii_case(TOKEN_FIELDS) {
        return Err(Error::Corrupt);
      }
      let expire_at_ms = parse_u64(expire)?;
      let cnt = parse_u64(cnt)?;
      if usize::try_from(cnt).ok() != Some(field_li.len()) {
        return Err(Error::Corrupt);
      }
      let Some(AofEntry::Put {
        key: pending_key,
        value: AofValue::Hash(hash_li),
        ..
      }) = self.pending.as_mut()
      else {
        return Err(Error::Corrupt);
      };
      if pending_key != key {
        return Err(Error::Corrupt);
      }
      let mut index_map: HashMap<Vec<u8>, usize> = HashMap::with_capacity(hash_li.len());
      for (index, entry) in hash_li.iter().enumerate() {
        index_map.insert(entry.field.clone(), index);
      }
      for field in field_li {
        let Some(&index) = index_map.get(field) else {
          return Err(Error::Corrupt);
        };
        hash_li[index].expire_at_ms = Some(expire_at_ms);
      }
      return Ok(None);
    }
    if name.eq_ignore_ascii_case(CMD_RPUSH) {
      let Some((key, element_li)) = rest.split_first() else {
        return Err(Error::Corrupt);
      };
      if element_li.is_empty() {
        return Err(Error::Corrupt);
      }
      return self.merge_list(key, element_li);
    }
    if name.eq_ignore_ascii_case(CMD_SADD) {
      let Some((key, member_li)) = rest.split_first() else {
        return Err(Error::Corrupt);
      };
      if member_li.is_empty() {
        return Err(Error::Corrupt);
      }
      return self.merge_set(key, member_li);
    }
    if name.eq_ignore_ascii_case(CMD_ZADD) {
      let Some((key, pair_li)) = rest.split_first() else {
        return Err(Error::Corrupt);
      };
      if pair_li.is_empty() || !pair_li.len().is_multiple_of(2) {
        return Err(Error::Corrupt);
      }
      let mut item_li = Vec::with_capacity(pair_li.len() / 2);
      for pair in pair_li.as_chunks::<2>().0 {
        let score = parse_score(&pair[0])?;
        item_li.push(ZSetItem {
          member: pair[1].clone(),
          score,
        });
      }
      return self.merge_zset(key, item_li);
    }
    if name.eq_ignore_ascii_case(CMD_XADD) {
      let Some((key, tail)) = rest.split_first() else {
        return Err(Error::Corrupt);
      };
      let Some((id, field_value_li)) = tail.split_first() else {
        return Err(Error::Corrupt);
      };
      if field_value_li.is_empty() || !field_value_li.len().is_multiple_of(2) {
        return Err(Error::Corrupt);
      }
      let field_li = field_value_li
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| AofStreamField {
          field: pair[0].clone(),
          value: pair[1].clone(),
        })
        .collect();
      let entry = AofStreamEntry {
        id: parse_stream_id(id)?,
        field_li,
      };
      return self.merge_stream(key, entry);
    }
    Err(Error::Corrupt)
  }

  /// Starts one new record, returning the record it replaced.
  fn replace_put(&mut self, key: &[u8], value: AofValue) -> Option<AofEntry> {
    self.pending.replace(AofEntry::Put {
      db_id: self.db_id,
      key: key.to_vec(),
      expire_at_ms: None,
      value,
    })
  }

  /// Extends a same-key hash body or starts a new one.
  fn merge_hash(&mut self, key: &[u8], new_li: Vec<HashField>) -> Result<Option<AofEntry>> {
    if self.pending_value(key).is_none() {
      return Ok(self.replace_put(key, AofValue::Hash(new_li)));
    }
    let Some(AofEntry::Put {
      value: AofValue::Hash(field_li),
      ..
    }) = self.pending.as_mut()
    else {
      return Err(Error::Corrupt);
    };
    let mut index_map: HashMap<Vec<u8>, usize> = HashMap::with_capacity(field_li.len());
    for (index, entry) in field_li.iter().enumerate() {
      index_map.insert(entry.field.clone(), index);
    }
    for field in new_li {
      if let Some(&index) = index_map.get(&field.field) {
        let target = &mut field_li[index];
        target.value = field.value;
        if field.expire_at_ms.is_some() {
          target.expire_at_ms = field.expire_at_ms;
        }
      } else {
        index_map.insert(field.field.clone(), field_li.len());
        field_li.push(field);
      }
    }
    Ok(None)
  }

  /// Appends list elements or starts a new list.
  fn merge_list(&mut self, key: &[u8], new_li: &[Vec<u8>]) -> Result<Option<AofEntry>> {
    if self.pending_value(key).is_none() {
      return Ok(self.replace_put(key, AofValue::List(new_li.to_vec())));
    }
    let Some(AofEntry::Put {
      value: AofValue::List(element_li),
      ..
    }) = self.pending.as_mut()
    else {
      return Err(Error::Corrupt);
    };
    element_li.extend_from_slice(new_li);
    Ok(None)
  }

  /// Adds set members or starts a new set.
  fn merge_set(&mut self, key: &[u8], new_li: &[Vec<u8>]) -> Result<Option<AofEntry>> {
    if self.pending_value(key).is_none() {
      return Ok(self.replace_put(key, AofValue::Set(new_li.to_vec())));
    }
    let Some(AofEntry::Put {
      value: AofValue::Set(member_li),
      ..
    }) = self.pending.as_mut()
    else {
      return Err(Error::Corrupt);
    };
    let mut index_map: HashMap<Vec<u8>, usize> = HashMap::with_capacity(member_li.len());
    for (index, member) in member_li.iter().enumerate() {
      index_map.insert(member.clone(), index);
    }
    for member in new_li {
      if index_map.contains_key(member) {
        continue;
      }
      index_map.insert(member.clone(), member_li.len());
      member_li.push(member.clone());
    }
    Ok(None)
  }

  /// Adds sorted-set members or starts a new sorted set.
  fn merge_zset(&mut self, key: &[u8], new_li: Vec<ZSetItem>) -> Result<Option<AofEntry>> {
    if self.pending_value(key).is_none() {
      return Ok(self.replace_put(key, AofValue::ZSet(new_li)));
    }
    let Some(AofEntry::Put {
      value: AofValue::ZSet(item_li),
      ..
    }) = self.pending.as_mut()
    else {
      return Err(Error::Corrupt);
    };
    let mut index_map: HashMap<Vec<u8>, usize> = HashMap::with_capacity(item_li.len());
    for (index, item) in item_li.iter().enumerate() {
      index_map.insert(item.member.clone(), index);
    }
    for item in new_li {
      if let Some(&index) = index_map.get(&item.member) {
        item_li[index].score = item.score;
      } else {
        index_map.insert(item.member.clone(), item_li.len());
        item_li.push(item);
      }
    }
    Ok(None)
  }

  /// Appends stream entries or starts a new stream.
  fn merge_stream(&mut self, key: &[u8], entry: AofStreamEntry) -> Result<Option<AofEntry>> {
    if self.pending_value(key).is_none() {
      return Ok(self.replace_put(key, AofValue::Stream(vec![entry])));
    }
    let Some(AofEntry::Put {
      value: AofValue::Stream(entry_li),
      ..
    }) = self.pending.as_mut()
    else {
      return Err(Error::Corrupt);
    };
    entry_li.push(entry);
    Ok(None)
  }

  /// Body of the pending record when it belongs to `key` in the selected database.
  fn pending_value(&self, key: &[u8]) -> Option<&AofValue> {
    match self.pending.as_ref() {
      Some(AofEntry::Put {
        db_id,
        key: pending_key,
        value,
        ..
      }) if *db_id == self.db_id && pending_key == key => Some(value),
      _ => None,
    }
  }
}

/// Splits one command frame into owned arguments.
fn frame_arg_li(frame: &RespFrame<'_>) -> Result<Vec<Vec<u8>>> {
  let RespFrame::Array(Some(item_li)) = frame else {
    return Err(Error::Corrupt);
  };
  if item_li.is_empty() {
    return Err(Error::Corrupt);
  }
  let mut arg_li = Vec::with_capacity(item_li.len());
  for item in item_li {
    match item {
      RespFrame::Bulk(Some(raw)) | RespFrame::Simple(raw) => arg_li.push(raw.to_vec()),
      _ => return Err(Error::Corrupt),
    }
  }
  Ok(arg_li)
}

fn checkpoint(budget: TimeoutBudget, abort: &AbortToken) -> Result<()> {
  abort.check().map_err(|_| Error::Canceled)?;
  if budget.expired_kind(Instant::now()).is_some() {
    return Err(Error::Timeout);
  }
  Ok(())
}

/// Number of decimal digits of one unsigned value.
fn decimal_digit_cnt(value: u64) -> usize {
  let mut text = itoa::Buffer::new();
  text.format(value).len()
}

fn parse_u64(raw: &[u8]) -> Result<u64> {
  let text = str::from_utf8(raw).map_err(|_| Error::Corrupt)?;
  if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return Err(Error::Corrupt);
  }
  text.parse::<u64>().map_err(|_| Error::Corrupt)
}

/// Parses one finite sorted-set score.
fn parse_score(raw: &[u8]) -> Result<f64> {
  let text = str::from_utf8(raw).map_err(|_| Error::Corrupt)?;
  let score = text.parse::<f64>().map_err(|_| Error::Corrupt)?;
  if score.is_nan() {
    return Err(Error::Corrupt);
  }
  Ok(score)
}

fn parse_stream_id(raw: &[u8]) -> Result<StreamId> {
  let text = str::from_utf8(raw).map_err(|_| Error::Corrupt)?;
  let (ms, seq) = text.split_once('-').ok_or(Error::Corrupt)?;
  Ok(StreamId::new(
    ms.parse::<u64>().map_err(|_| Error::Corrupt)?,
    seq.parse::<u64>().map_err(|_| Error::Corrupt)?,
  ))
}

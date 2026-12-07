//! Canonical RESP write frames projected from ordered `anydb_cdc` batches.

use std::collections::BTreeMap;

use anydb_base::{DatabaseId, EngineKind, TenantId};
use anydb_engine_spi::{ChangeOp, LogicalBatch, LogicalMutation};
use anydb_valkey_proto::{RespFrame, RespVersion, encode_vec};
use anydb_valkey_store::{KEY_HASH_LEN, SubTag, ValkeyMeta, ValkeyType, db_prefix, decode_meta};

use crate::{
  error::{Error, Result},
  score::score_text,
  sink::RespFrameBytes,
};

/// Width of the `v{tid}{did}` database prefix.
const DB_PREFIX_LEN: usize = 17;
/// Metadata row tag.
const META_TAG: u8 = b'M';
/// Versioned sub-row tag.
const VERSION_TAG: u8 = b'V';
/// Width of the version inside a sub-row key.
const VERSION_LEN: usize = 8;
/// Offset of the user key inside a metadata row.
const META_KEY_OFF: usize = DB_PREFIX_LEN + 1 + KEY_HASH_LEN;
/// Offset of the version inside a versioned sub-row key.
const VERSION_OFF: usize = DB_PREFIX_LEN + 1;
/// Offset of the sub-row family tag.
const SUB_TAG_OFF: usize = VERSION_OFF + VERSION_LEN;
/// Offset of the sub-row payload.
const SUB_PAYLOAD_OFF: usize = SUB_TAG_OFF + 1;
/// Encoding tag shared by every inline container.
const INLINE_ENCODING: u8 = 0;
/// Largest inline field or member count accepted before preallocation.
const INLINE_PREALLOC_MAX: usize = 64;
/// Width of the absolute deadline prefix of one external hash field row.
const HASH_TTL_LEN: usize = 8;

/// Wire command names.
const CMD_SELECT: &[u8] = b"SELECT";
const CMD_DEL: &[u8] = b"DEL";
const CMD_SET: &[u8] = b"SET";
const CMD_APPEND: &[u8] = b"APPEND";
const CMD_PEXPIREAT: &[u8] = b"PEXPIREAT";
const CMD_PERSIST: &[u8] = b"PERSIST";
const CMD_HSET: &[u8] = b"HSET";
const CMD_HPEXPIREAT: &[u8] = b"HPEXPIREAT";
const CMD_HDEL: &[u8] = b"HDEL";
const CMD_SADD: &[u8] = b"SADD";
const CMD_SREM: &[u8] = b"SREM";
const CMD_ZADD: &[u8] = b"ZADD";
const CMD_ZREM: &[u8] = b"ZREM";
const CMD_RPUSH: &[u8] = b"RPUSH";
const CMD_XADD: &[u8] = b"XADD";
const FIELD_TOKEN: &[u8] = b"FIELDS";
const ONE_TOKEN: &[u8] = b"1";
const STAR_TOKEN: &[u8] = b"*";

/// Configuration of one outbound CDC projector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboundCfg {
  /// Tenant exported by the stream.
  pub tenant_id: TenantId,
  /// Database exported by the stream.
  pub db_id: DatabaseId,
  /// RESP dialect of the emitted frames.
  pub version: RespVersion,
}

impl OutboundCfg {
  /// Builds one projector configuration.
  #[inline]
  #[must_use]
  pub const fn new(tenant_id: TenantId, db_id: DatabaseId, version: RespVersion) -> Self {
    Self {
      tenant_id,
      db_id,
      version,
    }
  }
}

/// One container learned from a metadata row.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Container {
  key: Vec<u8>,
  kind: ValkeyType,
}

/// One deferred key deadline command.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ExpireOp {
  key: Vec<u8>,
  expire_at_ms: u64,
}

/// Projects ordered CDC rows into canonical Valkey write commands.
///
/// Metadata rows become `DEL` plus the inline body of the container; versioned
/// sub-rows resolve their user key through metadata seen earlier in this
/// stream or in the current batch. Rows from another tenant, another database,
/// another engine or a replica origin are dropped before they reach the wire.
#[derive(Debug)]
pub struct ValkeyCdcEncoder {
  cfg: OutboundCfg,
  scope: Vec<u8>,
  selected: bool,
  offset: u64,
  container_map: BTreeMap<u64, Container>,
  version_by_key: BTreeMap<Vec<u8>, u64>,
}

impl ValkeyCdcEncoder {
  /// Builds a projector bound to one tenant and database.
  #[must_use]
  pub fn new(cfg: OutboundCfg) -> Self {
    Self {
      cfg,
      scope: db_prefix(cfg.tenant_id, cfg.db_id),
      selected: false,
      offset: 0,
      container_map: BTreeMap::new(),
      version_by_key: BTreeMap::new(),
    }
  }

  /// Emitted replication byte offset.
  #[inline]
  #[must_use]
  pub const fn offset(&self) -> u64 {
    self.offset
  }

  /// Whether `SELECT` was already emitted on this stream.
  #[inline]
  #[must_use]
  pub const fn is_selected(&self) -> bool {
    self.selected
  }

  /// Projects one ordered batch.
  ///
  /// Returns `None` when the batch belongs to another engine or contributes no
  /// command after tenant filtering.
  ///
  /// # Errors
  ///
  /// Rejects a malformed row key, a corrupt metadata frame and a corrupt
  /// inline container.
  pub fn encode_batch(&mut self, batch: &LogicalBatch<'_>) -> Result<Option<RespFrameBytes>> {
    if batch.engine != EngineKind::Valkey {
      return Ok(None);
    }
    self.collect_container(batch)?;
    let mut frame_li = Vec::new();
    let mut expire_li = Vec::new();
    let mut mutation_cnt = 0_usize;
    // Container resets go first so a sub-row of the same transaction can never
    // be deleted by a metadata row that happens to sort after it.
    for mutation in batch.mutation_li {
      if mutation.key.get(DB_PREFIX_LEN) == Some(&META_TAG) {
        mutation_cnt += self.project(mutation, &mut frame_li, &mut expire_li)?;
      }
    }
    for mutation in batch.mutation_li {
      if mutation.key.get(DB_PREFIX_LEN) != Some(&META_TAG) {
        mutation_cnt += self.project(mutation, &mut frame_li, &mut expire_li)?;
      }
    }
    mutation_cnt += self.flush_expire(&expire_li, &mut frame_li)?;
    if frame_li.is_empty() {
      return Ok(None);
    }
    if !self.selected {
      let db_text = self.cfg.db_id.get().to_string();
      push_command(
        &mut frame_li,
        &[CMD_SELECT, db_text.as_bytes()],
        self.cfg.version,
      )?;
      if let Some(select) = frame_li.pop() {
        frame_li.insert(0, select);
      }
      self.selected = true;
    }
    let byte_cnt = frame_li.iter().map(Vec::len).sum();
    let mut bytes = Vec::with_capacity(byte_cnt);
    for frame in frame_li {
      bytes.extend_from_slice(&frame);
    }
    self.offset = self
      .offset
      .checked_add(bytes.len() as u64)
      .ok_or(Error::OffsetOverflow)?;
    Ok(Some(RespFrameBytes {
      bytes,
      mutation_cnt,
    }))
  }

  /// Learns every metadata row of the batch before sub-rows are projected.
  ///
  /// Replica-origin rows are skipped here as well as in [`Self::project`], so a
  /// tagged inbound write can neither reach the wire nor teach the projector a
  /// container that a later local sub-row could resolve through.
  fn collect_container(&mut self, batch: &LogicalBatch<'_>) -> Result<()> {
    for mutation in batch.mutation_li {
      if mutation.op != ChangeOp::Put
        || mutation.origin.is_replica()
        || !self.in_scope(mutation.key)
      {
        continue;
      }
      if mutation.key.get(DB_PREFIX_LEN) != Some(&META_TAG) {
        continue;
      }
      let Some(raw) = mutation.value else {
        continue;
      };
      let key = mutation
        .key
        .get(META_KEY_OFF..)
        .ok_or(Error::Protocol("truncated valkey metadata key"))?;
      let meta = decode_meta(raw)?;
      self.remember(key, meta.version, meta.kind);
    }
    Ok(())
  }

  /// Projects one mutation and returns its command count.
  fn project(
    &mut self,
    mutation: &LogicalMutation<'_>,
    frame_li: &mut Vec<Vec<u8>>,
    expire_li: &mut Vec<ExpireOp>,
  ) -> Result<usize> {
    if mutation.origin.is_replica() || !self.in_scope(mutation.key) {
      return Ok(0);
    }
    match mutation.key.get(DB_PREFIX_LEN) {
      Some(&META_TAG) => self.project_meta(mutation, frame_li, expire_li),
      Some(&VERSION_TAG) => self.project_version(mutation, frame_li),
      _ => Ok(0),
    }
  }

  /// Projects one metadata row.
  fn project_meta(
    &mut self,
    mutation: &LogicalMutation<'_>,
    frame_li: &mut Vec<Vec<u8>>,
    expire_li: &mut Vec<ExpireOp>,
  ) -> Result<usize> {
    let key = mutation
      .key
      .get(META_KEY_OFF..)
      .ok_or(Error::Protocol("truncated valkey metadata key"))?;
    if mutation.op == ChangeOp::Delete {
      push_command(frame_li, &[CMD_DEL, key], self.cfg.version)?;
      self.forget(key);
      return Ok(1);
    }
    let Some(raw) = mutation.value else {
      return Ok(0);
    };
    let meta = decode_meta(raw)?;
    let old_meta = mutation.old_value.map(decode_meta).transpose()?;
    let rebuild =
      old_meta.as_ref().map(|old| old.version) != Some(meta.version) || is_inline(&meta);
    let mut cnt = 0_usize;
    if rebuild {
      push_command(frame_li, &[CMD_DEL, key], self.cfg.version)?;
      cnt += 1;
      cnt += self.project_inline(key, &meta, frame_li)?;
    }
    let old_expire = old_meta.as_ref().map_or(0, |old| old.expire_at_ms);
    if meta.expire_at_ms > 0 || old_expire > 0 {
      expire_li.push(ExpireOp {
        key: key.to_vec(),
        expire_at_ms: meta.expire_at_ms,
      });
    }
    Ok(cnt)
  }

  /// Projects the inline body of one metadata row.
  fn project_inline(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    if meta.encoding_tag() != INLINE_ENCODING {
      return Ok(0);
    }
    match meta.kind {
      ValkeyType::String => {
        push_command(
          frame_li,
          &[CMD_SET, key, meta.ext_header.as_slice()],
          self.cfg.version,
        )?;
        Ok(1)
      }
      ValkeyType::Hash if !meta.ext_header.is_empty() => {
        let field_li = decode_inline_hash(&meta.ext_header)?;
        if field_li.is_empty() {
          return Ok(0);
        }
        let mut arg_li = Vec::with_capacity(2 + field_li.len() * 2);
        arg_li.push(CMD_HSET);
        arg_li.push(key);
        for field in &field_li {
          arg_li.push(field.field.as_slice());
          arg_li.push(field.value.as_slice());
        }
        push_command(frame_li, &arg_li, self.cfg.version)?;
        let mut cnt = 1_usize;
        for field in &field_li {
          if field.expire_at_ms > 0 {
            let expire_text = field.expire_at_ms.to_string();
            push_command(
              frame_li,
              &[
                CMD_HPEXPIREAT,
                key,
                expire_text.as_bytes(),
                FIELD_TOKEN,
                ONE_TOKEN,
                field.field.as_slice(),
              ],
              self.cfg.version,
            )?;
            cnt += 1;
          }
        }
        Ok(cnt)
      }
      ValkeyType::List if !meta.ext_header.is_empty() => {
        let item_li = decode_inline_list(&meta.ext_header)?;
        if item_li.is_empty() {
          return Ok(0);
        }
        let mut arg_li = Vec::with_capacity(2 + item_li.len());
        arg_li.push(CMD_RPUSH);
        arg_li.push(key);
        for item in &item_li {
          arg_li.push(item.as_slice());
        }
        push_command(frame_li, &arg_li, self.cfg.version)?;
        Ok(1)
      }
      ValkeyType::Set if !meta.ext_header.is_empty() => {
        let member_li = decode_inline_set(&meta.ext_header)?;
        if member_li.is_empty() {
          return Ok(0);
        }
        let mut arg_li = Vec::with_capacity(2 + member_li.len());
        arg_li.push(CMD_SADD);
        arg_li.push(key);
        for member in &member_li {
          arg_li.push(member.as_slice());
        }
        push_command(frame_li, &arg_li, self.cfg.version)?;
        Ok(1)
      }
      ValkeyType::ZSet if !meta.ext_header.is_empty() => {
        let item_li = decode_inline_zset(&meta.ext_header)?;
        if item_li.is_empty() {
          return Ok(0);
        }
        let score_text_li: Vec<String> = item_li.iter().map(|item| score_text(item.0)).collect();
        let mut arg_li = Vec::with_capacity(2 + item_li.len() * 2);
        arg_li.push(CMD_ZADD);
        arg_li.push(key);
        for (index, (_, member)) in item_li.iter().enumerate() {
          arg_li.push(score_text_li[index].as_bytes());
          arg_li.push(member);
        }
        push_command(frame_li, &arg_li, self.cfg.version)?;
        Ok(1)
      }
      _ => Ok(0),
    }
  }

  /// Projects one versioned sub-row through its learned container.
  fn project_version(
    &self,
    mutation: &LogicalMutation<'_>,
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    let version = read_be_u64(
      mutation
        .key
        .get(VERSION_OFF..SUB_TAG_OFF)
        .ok_or(Error::Protocol("truncated valkey version key"))?,
    )?;
    let Some(container) = self.container_map.get(&version) else {
      return Ok(0);
    };
    if mutation.key.get(SUB_TAG_OFF).copied() != Some(SubTag::Data.tag()) {
      return Ok(0);
    }
    let payload = mutation
      .key
      .get(SUB_PAYLOAD_OFF..)
      .ok_or(Error::Protocol("truncated valkey sub-row key"))?;
    match mutation.op {
      ChangeOp::Delete => self.project_delete(&container.key, container.kind, payload, frame_li),
      ChangeOp::Put => {
        let Some(value) = mutation.value else {
          return Ok(0);
        };
        self.project_put(&container.key, container.kind, payload, value, frame_li)
      }
    }
  }

  /// Projects one external sub-row insert.
  ///
  /// List and stream payloads are forwarded as the plain element and entry
  /// bytes carried by the row; their queue-specific framing is owned by the
  /// layer that produces those rows.
  fn project_put(
    &self,
    key: &[u8],
    kind: ValkeyType,
    payload: &[u8],
    value: &[u8],
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    match kind {
      ValkeyType::String => {
        let index = read_be_u32(payload)?;
        if index == 0 {
          push_command(frame_li, &[CMD_SET, key, value], self.cfg.version)?;
        } else {
          push_command(frame_li, &[CMD_APPEND, key, value], self.cfg.version)?;
        }
        Ok(1)
      }
      ValkeyType::Hash => {
        let expire = value
          .get(..HASH_TTL_LEN)
          .ok_or(Error::Protocol("truncated valkey hash row"))?;
        let field_value = value
          .get(HASH_TTL_LEN..)
          .ok_or(Error::Protocol("truncated valkey hash row"))?;
        push_command(
          frame_li,
          &[CMD_HSET, key, payload, field_value],
          self.cfg.version,
        )?;
        let expire = read_be_u64(expire)?;
        if expire > 0 {
          let expire_text = expire.to_string();
          push_command(
            frame_li,
            &[
              CMD_HPEXPIREAT,
              key,
              expire_text.as_bytes(),
              FIELD_TOKEN,
              ONE_TOKEN,
              payload,
            ],
            self.cfg.version,
          )?;
          return Ok(2);
        }
        Ok(1)
      }
      ValkeyType::Set => {
        push_command(frame_li, &[CMD_SADD, key, payload], self.cfg.version)?;
        Ok(1)
      }
      ValkeyType::ZSet => {
        let score = read_le_f64(value)?;
        let score_raw = score_text(score);
        push_command(
          frame_li,
          &[CMD_ZADD, key, score_raw.as_bytes(), payload],
          self.cfg.version,
        )?;
        Ok(1)
      }
      ValkeyType::List => {
        push_command(frame_li, &[CMD_RPUSH, key, value], self.cfg.version)?;
        Ok(1)
      }
      ValkeyType::Stream => {
        push_command(
          frame_li,
          &[CMD_XADD, key, STAR_TOKEN, payload, value],
          self.cfg.version,
        )?;
        Ok(1)
      }
      _ => Ok(0),
    }
  }

  /// Projects one external sub-row delete.
  fn project_delete(
    &self,
    key: &[u8],
    kind: ValkeyType,
    payload: &[u8],
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    let command = match kind {
      ValkeyType::Hash => CMD_HDEL,
      ValkeyType::Set => CMD_SREM,
      ValkeyType::ZSet => CMD_ZREM,
      _ => return Ok(0),
    };
    push_command(frame_li, &[command, key, payload], self.cfg.version)?;
    Ok(1)
  }

  /// Remembers the live version of one user key and drops its predecessor.
  fn remember(&mut self, key: &[u8], version: u64, kind: ValkeyType) {
    if let Some(previous) = self.version_by_key.insert(key.to_vec(), version)
      && previous != version
    {
      self.container_map.remove(&previous);
    }
    self.container_map.insert(
      version,
      Container {
        key: key.to_vec(),
        kind,
      },
    );
  }

  /// Forgets one user key after its metadata row disappeared.
  fn forget(&mut self, key: &[u8]) {
    if let Some(previous) = self.version_by_key.remove(key) {
      self.container_map.remove(&previous);
    }
  }

  /// Emits the deferred key deadline commands after every body command.
  fn flush_expire(&self, expire_li: &[ExpireOp], frame_li: &mut Vec<Vec<u8>>) -> Result<usize> {
    for op in expire_li {
      if op.expire_at_ms > 0 {
        let expire_text = op.expire_at_ms.to_string();
        push_command(
          frame_li,
          &[CMD_PEXPIREAT, &op.key, expire_text.as_bytes()],
          self.cfg.version,
        )?;
      } else {
        push_command(frame_li, &[CMD_PERSIST, &op.key], self.cfg.version)?;
      }
    }
    Ok(expire_li.len())
  }

  /// Whether `key` belongs to the exported tenant and database.
  fn in_scope(&self, key: &[u8]) -> bool {
    key.starts_with(self.scope.as_slice())
  }
}

/// Whether a metadata row carries its whole body inline.
fn is_inline(meta: &ValkeyMeta) -> bool {
  match meta.kind {
    ValkeyType::String
    | ValkeyType::Hash
    | ValkeyType::List
    | ValkeyType::Set
    | ValkeyType::ZSet => meta.encoding_tag() == INLINE_ENCODING,
    _ => false,
  }
}

/// Decodes the inline hash body carried inside a metadata row.
fn decode_inline_hash(raw: &[u8]) -> Result<Vec<InlineHashField>> {
  let mut cursor = Cursor::new(raw);
  let cnt = usize::from(cursor.u16()?);
  let mut field_li = Vec::with_capacity(cnt.min(INLINE_PREALLOC_MAX));
  for _ in 0..cnt {
    let expire_at_ms = cursor.u64()?;
    let field_len = usize::from(cursor.u16()?);
    let field = cursor.take(field_len)?.to_vec();
    let value_len = usize::from(cursor.u16()?);
    let value = cursor.take(value_len)?.to_vec();
    field_li.push(InlineHashField {
      expire_at_ms,
      field,
      value,
    });
  }
  cursor.finish()?;
  Ok(field_li)
}

/// Decodes the inline list body carried inside a metadata row.
fn decode_inline_list(raw: &[u8]) -> Result<Vec<Vec<u8>>> {
  let mut cursor = Cursor::new(raw);
  let cnt = usize::try_from(cursor.u32()?).map_err(|_| Error::Corrupt)?;
  let mut item_li = Vec::with_capacity(cnt.min(INLINE_PREALLOC_MAX));
  for _ in 0..cnt {
    let len = usize::try_from(cursor.u32()?).map_err(|_| Error::Corrupt)?;
    item_li.push(cursor.take(len)?.to_vec());
  }
  cursor.finish()?;
  Ok(item_li)
}

/// Decodes the inline set body carried inside a metadata row.
fn decode_inline_set(raw: &[u8]) -> Result<Vec<Vec<u8>>> {
  let mut cursor = Cursor::new(raw);
  let cnt = usize::from(cursor.u16()?);
  let mut member_li = Vec::with_capacity(cnt.min(INLINE_PREALLOC_MAX));
  for _ in 0..cnt {
    let len = usize::from(cursor.u16()?);
    member_li.push(cursor.take(len)?.to_vec());
  }
  cursor.finish()?;
  Ok(member_li)
}

/// Decodes the inline sorted-set body carried inside a metadata row.
fn decode_inline_zset(raw: &[u8]) -> Result<Vec<InlineZSetItem>> {
  let mut cursor = Cursor::new(raw);
  let cnt = usize::try_from(cursor.u32()?).map_err(|_| Error::Corrupt)?;
  let mut item_li = Vec::with_capacity(cnt.min(INLINE_PREALLOC_MAX));
  for _ in 0..cnt {
    let len = usize::try_from(cursor.u32()?).map_err(|_| Error::Corrupt)?;
    let member = cursor.take(len)?.to_vec();
    let score = normalize_score(f64::from_bits(cursor.u64()?))?;
    item_li.push((score, member));
  }
  cursor.finish()?;
  Ok(item_li)
}

/// Rejects a NaN score and folds negative zero into positive zero.
fn normalize_score(score: f64) -> Result<f64> {
  if score.is_nan() {
    return Err(Error::Protocol("NaN sorted-set score"));
  }
  Ok(if score == 0.0 { 0.0 } else { score })
}

/// Encodes one command and appends it to the outbound frame list.
fn push_command(frame_li: &mut Vec<Vec<u8>>, arg_li: &[&[u8]], version: RespVersion) -> Result<()> {
  let element_li = arg_li
    .iter()
    .map(|arg| RespFrame::Bulk(Some(*arg)))
    .collect();
  let frame = RespFrame::Array(Some(element_li));
  frame_li.push(encode_vec(&frame, version)?);
  Ok(())
}

/// Reads one big-endian 64-bit integer.
fn read_be_u64(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw
    .try_into()
    .map_err(|_| Error::Protocol("truncated 64-bit row field"))?;
  Ok(u64::from_be_bytes(bytes))
}

/// Reads one big-endian 32-bit integer.
fn read_be_u32(raw: &[u8]) -> Result<u32> {
  let bytes: [u8; 4] = raw
    .try_into()
    .map_err(|_| Error::Protocol("truncated 32-bit row field"))?;
  Ok(u32::from_be_bytes(bytes))
}

/// Reads one little-endian IEEE-754 score.
fn read_le_f64(raw: &[u8]) -> Result<f64> {
  let bytes: [u8; 8] = raw
    .try_into()
    .map_err(|_| Error::Protocol("truncated sorted-set score"))?;
  normalize_score(f64::from_bits(u64::from_le_bytes(bytes)))
}

/// One inline hash field decoded from metadata.
struct InlineHashField {
  /// Absolute field deadline in milliseconds; zero means persistent.
  expire_at_ms: u64,
  /// Field name bytes.
  field: Vec<u8>,
  /// Field value bytes.
  value: Vec<u8>,
}

/// One inline sorted-set item decoded from metadata.
type InlineZSetItem = (f64, Vec<u8>);

/// Bounds-checked reader over one inline container body.
struct Cursor<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> Cursor<'a> {
  /// Wraps one byte slice.
  #[inline]
  const fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  /// Reads one big-endian 16-bit integer.
  fn u16(&mut self) -> Result<u16> {
    let bytes: [u8; 2] = self.take(2)?.try_into().map_err(|_| Error::Corrupt)?;
    Ok(u16::from_be_bytes(bytes))
  }

  /// Reads one big-endian 32-bit integer.
  fn u32(&mut self) -> Result<u32> {
    let bytes: [u8; 4] = self.take(4)?.try_into().map_err(|_| Error::Corrupt)?;
    Ok(u32::from_be_bytes(bytes))
  }

  /// Reads one big-endian 64-bit integer.
  fn u64(&mut self) -> Result<u64> {
    let bytes: [u8; 8] = self.take(8)?.try_into().map_err(|_| Error::Corrupt)?;
    Ok(u64::from_be_bytes(bytes))
  }

  /// Borrows the next `len` bytes.
  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self.pos.checked_add(len).ok_or(Error::Corrupt)?;
    let slice = self.raw.get(self.pos..end).ok_or(Error::Corrupt)?;
    self.pos = end;
    Ok(slice)
  }

  /// Rejects trailing bytes.
  fn finish(&self) -> Result<()> {
    if self.pos == self.raw.len() {
      Ok(())
    } else {
      Err(Error::Corrupt)
    }
  }
}

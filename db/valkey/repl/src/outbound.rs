//! Canonical RESP write frames projected from ordered `anydb_cdc` batches.

use core::mem::size_of;
use std::collections::{BTreeMap, BTreeSet};

use anydb_base::{DatabaseId, EngineKind, TenantId};
use anydb_engine_spi::{ChangeOp, LogicalBatch, LogicalMutation};
use anydb_valkey_proto::{RespFrame, RespVersion, encode_vec};
use anydb_valkey_queue::{decode_chunk, decode_inline_item_li, decode_list_chunk};
use anydb_valkey_store::{
  JSON_ENC_CHUNKED, JSON_ENC_INLINE, KEY_HASH_LEN, STRING_ENC_INT64, SubTag, ValkeyMeta,
  ValkeyType, db_prefix, decode_meta, hash_inline_decode, hash_row_decode, int64_value,
  set_inline_decode, zset_inline_decode, zset_score_decode,
};
use itoa::Buffer;

use crate::{
  error::{Error, Result},
  score::score_text,
  sink::RespFrameBytes,
};

/// Metadata row tag.
const META_TAG: u8 = b'M';
/// Versioned sub-row tag.
const VERSION_TAG: u8 = b'V';
/// Width of the version inside a sub-row key.
const VERSION_LEN: usize = size_of::<u64>();
/// Bitmap and plain string inline encoding.
const INLINE_ENCODING: u8 = 0;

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
const CMD_XDEL: &[u8] = b"XDEL";
const CMD_JSON_SET: &[u8] = b"JSON.SET";
const JSON_ROOT: &[u8] = b"$";
const FIELD_TOKEN: &[u8] = b"FIELDS";
const ONE_TOKEN: &[u8] = b"1";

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
  /// Versions whose metadata row disappeared; their trailing rows are stale.
  retired_version: BTreeSet<u64>,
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
      retired_version: BTreeSet::new(),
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
  /// Rejects a malformed row key, a corrupt metadata frame, a corrupt inline or
  /// chunked container, and a sub-row whose container version was never seen.
  pub fn encode_batch(&mut self, batch: &LogicalBatch<'_>) -> Result<Option<RespFrameBytes>> {
    if batch.engine != EngineKind::Valkey {
      return Ok(None);
    }
    self.collect_container(batch)?;
    let json_body = self.collect_json_body(batch)?;
    let mut frame_li = Vec::new();
    let mut expire_li = Vec::new();
    let mut mutation_cnt = 0_usize;
    // Container resets go first so a sub-row of the same transaction can never
    // be deleted by a metadata row that happens to sort after it.
    for mutation in batch.mutation_li {
      if self.tag(mutation.key) == Some(META_TAG) {
        mutation_cnt += self.project(mutation, &json_body, &mut frame_li, &mut expire_li)?;
      }
    }
    for mutation in batch.mutation_li {
      if self.tag(mutation.key) != Some(META_TAG) {
        mutation_cnt += self.project(mutation, &json_body, &mut frame_li, &mut expire_li)?;
      }
    }
    mutation_cnt += self.flush_expire(&expire_li, &mut frame_li)?;
    if frame_li.is_empty() {
      return Ok(None);
    }
    if !self.selected {
      let db_text = decimal(self.cfg.db_id.get());
      push_command(
        &mut frame_li,
        &[CMD_SELECT, db_text.as_slice()],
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
        || self.tag(mutation.key) != Some(META_TAG)
      {
        continue;
      }
      let Some(raw) = mutation.value else {
        continue;
      };
      let key = self
        .meta_user_key(mutation.key)
        .ok_or(Error::Protocol("truncated valkey metadata key"))?;
      let meta = decode_meta(raw)?;
      self.remember(key, meta.version, meta.kind);
    }
    Ok(())
  }

  /// Concatenates the chunk rows of every chunked JSON document in the batch.
  ///
  /// A chunked document is one logical value spread over ordered `D` rows, so
  /// the projector rebuilds it before any row is emitted and never forwards a
  /// partial document.
  fn collect_json_body(&self, batch: &LogicalBatch<'_>) -> Result<BTreeMap<u64, Vec<u8>>> {
    let mut body_map = BTreeMap::new();
    for mutation in batch.mutation_li {
      if mutation.op != ChangeOp::Put
        || mutation.origin.is_replica()
        || !self.in_scope(mutation.key)
        || self.tag(mutation.key) != Some(META_TAG)
      {
        continue;
      }
      let Some(raw) = mutation.value else {
        continue;
      };
      let meta = decode_meta(raw)?;
      if meta.kind != ValkeyType::Json || meta.encoding_tag() != JSON_ENC_CHUNKED {
        continue;
      }
      let mut chunk_li = Vec::new();
      for row in batch.mutation_li {
        if row.op != ChangeOp::Put
          || row.origin.is_replica()
          || self.tag(row.key) != Some(VERSION_TAG)
          || row_version(row.key, self.scope.len()) != Some(meta.version)
          || row.key.get(self.scope.len() + 1 + VERSION_LEN).copied() != Some(SubTag::Data.tag())
        {
          continue;
        }
        let Some(payload) = self.sub_payload(row.key) else {
          continue;
        };
        let index = read_be_u32(payload)?;
        let Some(value) = row.value else {
          continue;
        };
        chunk_li.push((index, value));
      }
      chunk_li.sort_by_key(|(index, _)| *index);
      let mut body = Vec::new();
      for (expect, (index, value)) in chunk_li.into_iter().enumerate() {
        if usize::try_from(index).ok() != Some(expect) {
          return Err(Error::Corrupt);
        }
        body.extend_from_slice(value);
      }
      body_map.insert(meta.version, body);
    }
    Ok(body_map)
  }

  /// Projects one mutation and returns its command count.
  fn project(
    &mut self,
    mutation: &LogicalMutation<'_>,
    json_body: &BTreeMap<u64, Vec<u8>>,
    frame_li: &mut Vec<Vec<u8>>,
    expire_li: &mut Vec<ExpireOp>,
  ) -> Result<usize> {
    if mutation.origin.is_replica() || !self.in_scope(mutation.key) {
      return Ok(0);
    }
    match self.tag(mutation.key) {
      Some(META_TAG) => self.project_meta(mutation, json_body, frame_li, expire_li),
      Some(VERSION_TAG) => self.project_version(mutation, json_body, frame_li),
      _ => Ok(0),
    }
  }

  /// Projects one metadata row.
  fn project_meta(
    &mut self,
    mutation: &LogicalMutation<'_>,
    json_body: &BTreeMap<u64, Vec<u8>>,
    frame_li: &mut Vec<Vec<u8>>,
    expire_li: &mut Vec<ExpireOp>,
  ) -> Result<usize> {
    let key = self
      .meta_user_key(mutation.key)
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
      old_meta.as_ref().map(|old| old.version) != Some(meta.version) || carries_inline_body(&meta);
    let mut cnt = 0_usize;
    if rebuild {
      push_command(frame_li, &[CMD_DEL, key], self.cfg.version)?;
      cnt += 1;
      cnt += self.project_inline(key, &meta, json_body, frame_li)?;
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
    json_body: &BTreeMap<u64, Vec<u8>>,
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    match meta.kind {
      ValkeyType::String => {
        let value_li = match meta.encoding_tag() {
          INLINE_ENCODING => meta.ext_header.as_slice(),
          STRING_ENC_INT64 => {
            let text = decimal_i64(int64_value(meta)?);
            push_command(frame_li, &[CMD_SET, key, text.as_slice()], self.cfg.version)?;
            return Ok(1);
          }
          _ => return Ok(0),
        };
        push_command(frame_li, &[CMD_SET, key, value_li], self.cfg.version)?;
        Ok(1)
      }
      ValkeyType::Json if meta.encoding_tag() == JSON_ENC_INLINE => {
        push_command(
          frame_li,
          &[CMD_JSON_SET, key, JSON_ROOT, meta.ext_header.as_slice()],
          self.cfg.version,
        )?;
        Ok(1)
      }
      ValkeyType::Json if meta.encoding_tag() == JSON_ENC_CHUNKED => {
        let body = json_body.get(&meta.version).ok_or(Error::Protocol(
          "chunked JSON body is missing from the batch",
        ))?;
        push_command(
          frame_li,
          &[CMD_JSON_SET, key, JSON_ROOT, body.as_slice()],
          self.cfg.version,
        )?;
        Ok(1)
      }
      // A dense HyperLogLog is carried inline as its opaque register string.
      ValkeyType::Hll => {
        push_command(
          frame_li,
          &[CMD_SET, key, meta.ext_header.as_slice()],
          self.cfg.version,
        )?;
        Ok(1)
      }
      ValkeyType::Hash if !meta.ext_header.is_empty() => {
        self.project_inline_hash(key, meta, frame_li)
      }
      ValkeyType::List if meta.encoding_tag() == INLINE_ENCODING => {
        let item_li = decode_inline_item_li(&meta.ext_header).map_err(|_| Error::Corrupt)?;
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
      ValkeyType::Set if meta.encoding_tag() == INLINE_ENCODING => {
        let member_li = set_inline_decode(&meta.ext_header)?;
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
      ValkeyType::ZSet if meta.encoding_tag() == INLINE_ENCODING => {
        let item_li = zset_inline_decode(&meta.ext_header)?;
        if item_li.is_empty() {
          return Ok(0);
        }
        let score_li: Vec<String> = item_li.iter().map(|item| score_text(item.score)).collect();
        let mut arg_li = Vec::with_capacity(2 + item_li.len() * 2);
        arg_li.push(CMD_ZADD);
        arg_li.push(key);
        for (item, score) in item_li.iter().zip(score_li.iter()) {
          arg_li.push(score.as_bytes());
          arg_li.push(item.member.as_slice());
        }
        push_command(frame_li, &arg_li, self.cfg.version)?;
        Ok(1)
      }
      _ => Ok(0),
    }
  }

  /// Projects the inline body of one hash metadata row.
  fn project_inline_hash(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    if meta.encoding_tag() != INLINE_ENCODING {
      return Ok(0);
    }
    let field_li = hash_inline_decode(&meta.ext_header)?;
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
        let expire_text = decimal(field.expire_at_ms);
        push_command(
          frame_li,
          &[
            CMD_HPEXPIREAT,
            key,
            expire_text.as_slice(),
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

  /// Projects one versioned sub-row through its learned container.
  fn project_version(
    &self,
    mutation: &LogicalMutation<'_>,
    json_body: &BTreeMap<u64, Vec<u8>>,
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    let version = row_version(mutation.key, self.scope.len())
      .ok_or(Error::Protocol("truncated valkey version key"))?;
    // Chunk rows of a chunked JSON document are folded into its metadata row.
    if json_body.contains_key(&version) {
      return Ok(0);
    }
    let Some(container) = self.container_map.get(&version) else {
      if self.retired_version.contains(&version) {
        return Ok(0);
      }
      return Err(Error::Protocol(
        "sub-row arrived without its container metadata",
      ));
    };
    if mutation
      .key
      .get(self.scope.len() + 1 + VERSION_LEN)
      .copied()
      != Some(SubTag::Data.tag())
    {
      return Ok(0);
    }
    let payload = self
      .sub_payload(mutation.key)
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

  /// Projects one external sub-row insert with its real payload layout.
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
      ValkeyType::Hash => self.project_hash_row(key, payload, value, frame_li),
      ValkeyType::Set => {
        push_command(frame_li, &[CMD_SADD, key, payload], self.cfg.version)?;
        Ok(1)
      }
      ValkeyType::ZSet => {
        let score_raw = score_text(zset_score_decode(value)?);
        push_command(
          frame_li,
          &[CMD_ZADD, key, score_raw.as_bytes(), payload],
          self.cfg.version,
        )?;
        Ok(1)
      }
      ValkeyType::List => {
        let chunk = decode_list_chunk(value).map_err(|_| Error::Corrupt)?;
        if chunk.item_li.is_empty() {
          return Ok(0);
        }
        let mut arg_li = Vec::with_capacity(2 + chunk.item_li.len());
        arg_li.push(CMD_RPUSH);
        arg_li.push(key);
        for item in &chunk.item_li {
          arg_li.push(item.as_slice());
        }
        push_command(frame_li, &arg_li, self.cfg.version)?;
        Ok(1)
      }
      ValkeyType::Stream => self.project_stream_row(key, payload, value, frame_li),
      // A chunk row of a JSON document is folded into its metadata row before
      // projection, so reaching here means the document body is incomplete.
      ValkeyType::Json => Err(Error::Protocol(
        "chunked JSON sub-row arrived without its document body",
      )),
      _ => Ok(0),
    }
  }

  /// Projects one external hash row and its optional field deadline.
  fn project_hash_row(
    &self,
    key: &[u8],
    field: &[u8],
    value: &[u8],
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    let (expire, field_value) = hash_row_decode(value)?;
    push_command(
      frame_li,
      &[CMD_HSET, key, field, &field_value],
      self.cfg.version,
    )?;
    if expire == 0 {
      return Ok(1);
    }
    let expire_text = decimal(expire);
    push_command(
      frame_li,
      &[
        CMD_HPEXPIREAT,
        key,
        expire_text.as_slice(),
        FIELD_TOKEN,
        ONE_TOKEN,
        field,
      ],
      self.cfg.version,
    )?;
    Ok(2)
  }

  /// Projects one stream entry row as an explicit-identifier `XADD`.
  fn project_stream_row(
    &self,
    key: &[u8],
    payload: &[u8],
    value: &[u8],
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    let id_text = stream_id_text(payload)?;
    let field_li = decode_chunk(value).map_err(|_| Error::Corrupt)?;
    if field_li.is_empty() || !field_li.len().is_multiple_of(2) {
      return Err(Error::Corrupt);
    }
    let mut arg_li = Vec::with_capacity(3 + field_li.len());
    arg_li.push(CMD_XADD);
    arg_li.push(key);
    arg_li.push(id_text.as_slice());
    for field in &field_li {
      arg_li.push(field.as_slice());
    }
    push_command(frame_li, &arg_li, self.cfg.version)?;
    Ok(1)
  }

  /// Projects one external sub-row delete.
  fn project_delete(
    &self,
    key: &[u8],
    kind: ValkeyType,
    payload: &[u8],
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    if kind == ValkeyType::Stream {
      let id_text = stream_id_text(payload)?;
      push_command(
        frame_li,
        &[CMD_XDEL, key, id_text.as_slice()],
        self.cfg.version,
      )?;
      return Ok(1);
    }
    let command = match kind {
      ValkeyType::Hash => CMD_HDEL,
      ValkeyType::Set => CMD_SREM,
      ValkeyType::ZSet => CMD_ZREM,
      _ => return Ok(0),
    };
    push_command(frame_li, &[command, key, payload], self.cfg.version)?;
    Ok(1)
  }

  /// Remembers the live version of one user key and retires its predecessor.
  fn remember(&mut self, key: &[u8], version: u64, kind: ValkeyType) {
    if let Some(previous) = self.version_by_key.insert(key.to_vec(), version)
      && previous != version
    {
      self.container_map.remove(&previous);
      self.retired_version.insert(previous);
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
      self.retired_version.insert(previous);
    }
  }

  /// Emits the deferred key deadline commands after every body command.
  fn flush_expire(&self, expire_li: &[ExpireOp], frame_li: &mut Vec<Vec<u8>>) -> Result<usize> {
    for op in expire_li {
      if op.expire_at_ms > 0 {
        let expire_text = decimal(op.expire_at_ms);
        push_command(
          frame_li,
          &[CMD_PEXPIREAT, &op.key, expire_text.as_slice()],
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

  /// Row tag byte following the database prefix.
  fn tag(&self, key: &[u8]) -> Option<u8> {
    key.get(self.scope.len()).copied()
  }

  /// User key of one metadata row.
  fn meta_user_key<'a>(&self, key: &'a [u8]) -> Option<&'a [u8]> {
    key.get(self.scope.len() + 1 + KEY_HASH_LEN..)
  }

  /// Sub-row payload after the family tag.
  fn sub_payload<'a>(&self, key: &'a [u8]) -> Option<&'a [u8]> {
    key.get(self.scope.len() + 1 + VERSION_LEN + 1..)
  }
}

/// Container version encoded after the database prefix of one row key.
fn row_version(key: &[u8], scope_len: usize) -> Option<u64> {
  let raw = key.get(scope_len + 1..scope_len + 1 + VERSION_LEN)?;
  read_be_u64(raw).ok()
}

/// Whether a metadata row carries its whole body inline.
fn carries_inline_body(meta: &ValkeyMeta) -> bool {
  match meta.kind {
    ValkeyType::String => matches!(meta.encoding_tag(), INLINE_ENCODING | STRING_ENC_INT64),
    ValkeyType::Hash | ValkeyType::List | ValkeyType::Set | ValkeyType::ZSet => {
      meta.encoding_tag() == INLINE_ENCODING
    }
    ValkeyType::Json => meta.encoding_tag() == JSON_ENC_INLINE,
    ValkeyType::Hll => true,
    ValkeyType::Stream => false,
  }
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

/// Renders one unsigned integer as decimal bytes.
fn decimal(value: u64) -> Vec<u8> {
  let mut text = Buffer::new();
  text.format(value).as_bytes().to_vec()
}

/// Renders one signed integer as decimal bytes.
fn decimal_i64(value: i64) -> Vec<u8> {
  let mut text = Buffer::new();
  text.format(value).as_bytes().to_vec()
}

/// Renders one 16-byte ordered stream identifier as `ms-seq` text.
fn stream_id_text(payload: &[u8]) -> Result<Vec<u8>> {
  if payload.len() != 2 * size_of::<u64>() {
    return Err(Error::Corrupt);
  }
  let (ms_raw, seq_raw) = payload.split_at(size_of::<u64>());
  let mut id_text = Vec::with_capacity(21);
  id_text.extend_from_slice(decimal(read_be_u64(ms_raw)?).as_slice());
  id_text.push(b'-');
  id_text.extend_from_slice(decimal(read_be_u64(seq_raw)?).as_slice());
  Ok(id_text)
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

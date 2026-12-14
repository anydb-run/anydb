//! Value and version projections of the outbound CDC encoder.

use std::collections::BTreeMap;

use anydb_engine_spi::{ChangeOp, LogicalMutation};
use anydb_valkey_queue::{decode_chunk, decode_inline_item_li, decode_list_chunk};
use anydb_valkey_store::{
  HASH_ENC_INLINE, JSON_ENC_CHUNKED, JSON_ENC_INLINE, LIST_ENC_INLINE, SET_ENC_INLINE,
  STRING_CHUNK_BYTES, STRING_ENC_INT64, SubTag, ValkeyMeta, ValkeyType, ZSET_ENC_INLINE,
  hash_inline_decode, hash_row_decode, int64_value, set_inline_decode, zset_inline_decode,
  zset_score_decode,
};

use super::{
  CMD_HDEL, CMD_HPEXPIREAT, CMD_HSET, CMD_JSON_SET, CMD_LPUSH, CMD_RPUSH, CMD_SADD, CMD_SET,
  CMD_SETRANGE, CMD_SREM, CMD_XADD, CMD_XDEL, CMD_ZADD, CMD_ZREM, FIELD_TOKEN, JSON_ROOT,
  ONE_TOKEN, STRING_CHUNKED_ENCODING, STRING_INLINE_ENCODING, ValkeyCdcEncoder, push_list_side,
};
use crate::{
  error::{Error, Result},
  projection::{
    DECIMAL_TEXT_MAX, STREAM_ID_TEXT_MAX, decimal, decimal_i64, hll_wire, json_text, push_command,
    read_be_u32, stream_id_text,
  },
  score::score_text,
};

/// One external sub-row value and its previous bytes.
struct SubRow<'a> {
  /// Row payload after the family tag.
  payload: &'a [u8],
  /// New row value.
  value: &'a [u8],
  /// Previous value, when the mutation rewrote an existing row.
  old_value: Option<&'a [u8]>,
}

impl ValkeyCdcEncoder {
  /// Projects the inline body of one metadata row.
  pub(super) fn project_inline(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    json_body: &BTreeMap<u64, Vec<u8>>,
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    match meta.kind {
      ValkeyType::String => match meta.encoding_tag() {
        STRING_INLINE_ENCODING => {
          push_command(
            frame_li,
            &[CMD_SET, key, meta.ext_header.as_slice()],
            self.cfg.version,
          )?;
          Ok(1)
        }
        STRING_ENC_INT64 => {
          let mut decimal_buf = [0_u8; DECIMAL_TEXT_MAX];
          let text = decimal_i64(int64_value(meta)?, &mut decimal_buf);
          push_command(frame_li, &[CMD_SET, key, text], self.cfg.version)?;
          Ok(1)
        }
        // A chunked string is rebuilt from its sub-rows.
        STRING_CHUNKED_ENCODING => Ok(0),
        _ => Err(Error::Corrupt),
      },
      ValkeyType::Json => self.project_json(key, meta, json_body, frame_li),
      ValkeyType::Hll => {
        let wire = hll_wire(meta)?;
        push_command(frame_li, &[CMD_SET, key, wire.as_slice()], self.cfg.version)?;
        Ok(1)
      }
      ValkeyType::Hash if meta.encoding_tag() == HASH_ENC_INLINE && !meta.ext_header.is_empty() => {
        self.project_inline_hash(key, meta, frame_li)
      }
      ValkeyType::List if meta.encoding_tag() == LIST_ENC_INLINE => {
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
      ValkeyType::Set if meta.encoding_tag() == SET_ENC_INLINE => {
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
      ValkeyType::ZSet if meta.encoding_tag() == ZSET_ENC_INLINE => {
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

  /// Projects one inline or chunked JSON document as canonical JSON text.
  fn project_json(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    json_body: &BTreeMap<u64, Vec<u8>>,
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    let raw = match meta.encoding_tag() {
      JSON_ENC_INLINE => meta.ext_header.as_slice(),
      JSON_ENC_CHUNKED => json_body
        .get(&meta.version)
        .ok_or(Error::Corrupt)?
        .as_slice(),
      _ => return Err(Error::Corrupt),
    };
    let text = json_text(raw)?;
    push_command(
      frame_li,
      &[CMD_JSON_SET, key, JSON_ROOT, text.as_slice()],
      self.cfg.version,
    )?;
    Ok(1)
  }

  /// Projects the inline body of one hash metadata row.
  fn project_inline_hash(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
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
    let mut decimal_buf = [0_u8; DECIMAL_TEXT_MAX];
    for field in &field_li {
      if field.expire_at_ms > 0 {
        let expire_text = decimal(field.expire_at_ms, &mut decimal_buf);
        push_command(
          frame_li,
          &[
            CMD_HPEXPIREAT,
            key,
            expire_text,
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
  pub(super) fn project_version(
    &self,
    mutation: &LogicalMutation<'_>,
    json_body: &BTreeMap<u64, Vec<u8>>,
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    let row = self
      .user_version_key(mutation.key)
      .ok_or(Error::Protocol("truncated valkey version key"))?;
    // Chunk rows of a chunked JSON document are folded into its metadata row.
    if json_body.contains_key(&row.version) {
      return Ok(0);
    }
    let Some(container) = self.container_map.get(&row.version) else {
      if self.retired_version.contains(&row.version) {
        return Ok(0);
      }
      return Err(Error::Protocol(
        "sub-row arrived without its container metadata",
      ));
    };
    if row.sub_tag != SubTag::Data {
      return Ok(0);
    }
    let payload = row.payload;
    match mutation.op() {
      ChangeOp::Delete => self.project_delete(&container.key, container.kind, payload, frame_li),
      ChangeOp::Put => {
        let row = SubRow {
          payload,
          value: mutation.value().ok_or(Error::Corrupt)?,
          old_value: mutation.old_value,
        };
        self.project_put(&container.key, container.kind, row, frame_li)
      }
    }
  }

  /// Projects one external sub-row insert or rewrite with its real layout.
  fn project_put(
    &self,
    key: &[u8],
    kind: ValkeyType,
    row: SubRow<'_>,
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    let SubRow {
      payload,
      value,
      old_value,
    } = row;
    match kind {
      ValkeyType::String => {
        let index = read_be_u32(payload).map_err(|_| Error::Corrupt)?;
        let offset = u64::from(index)
          .checked_mul(STRING_CHUNK_BYTES as u64)
          .ok_or(Error::Corrupt)?;
        if offset == 0 && value.is_empty() {
          push_command(frame_li, &[CMD_SET, key, value], self.cfg.version)?;
        } else {
          let mut decimal_buf = [0_u8; DECIMAL_TEXT_MAX];
          let offset_text = decimal(offset, &mut decimal_buf);
          push_command(
            frame_li,
            &[CMD_SETRANGE, key, offset_text, value],
            self.cfg.version,
          )?;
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
      ValkeyType::List => self.project_list_chunk(key, value, old_value, frame_li),
      ValkeyType::Stream => self.project_stream_row(key, payload, value, frame_li),
      // A chunk row of a JSON document is folded into its metadata row before
      // projection, so reaching here means the document body is incomplete.
      ValkeyType::Json => Err(Error::Protocol(
        "chunked JSON sub-row arrived without its document body",
      )),
      _ => Ok(0),
    }
  }

  /// Projects one list chunk as an incremental push.
  ///
  /// A newly materialized chunk is a fresh logical segment, so its elements are
  /// appended in order. A rewritten chunk must be a pure prefix (tail push) or
  /// suffix (head push) extension of the previous chunk; an in-place rewrite
  /// cannot be expressed incrementally and is rejected instead of duplicating
  /// elements on the replica.
  fn project_list_chunk(
    &self,
    key: &[u8],
    value: &[u8],
    old_value: Option<&[u8]>,
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    let mut chunk = decode_list_chunk(value).map_err(|_| Error::Corrupt)?;
    if chunk.item_li.is_empty() {
      return Ok(0);
    }
    let item_li = chunk.item_li.make_contiguous();
    let Some(old_value) = old_value else {
      return push_list_side(key, CMD_RPUSH, item_li, self.cfg.version, frame_li);
    };
    let mut old = decode_list_chunk(old_value).map_err(|_| Error::Corrupt)?;
    let old_li = old.item_li.make_contiguous();
    if old_li == item_li {
      return Ok(0);
    }
    if let Some(added) = item_li.strip_prefix(old_li) {
      return push_list_side(key, CMD_RPUSH, added, self.cfg.version, frame_li);
    }
    if let Some(added) = item_li.strip_suffix(old_li) {
      return push_list_side(key, CMD_LPUSH, added, self.cfg.version, frame_li);
    }
    Err(Error::Corrupt)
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
    let mut decimal_buf = [0_u8; DECIMAL_TEXT_MAX];
    let expire_text = decimal(expire, &mut decimal_buf);
    push_command(
      frame_li,
      &[
        CMD_HPEXPIREAT,
        key,
        expire_text,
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
    let mut id_buf = [0_u8; STREAM_ID_TEXT_MAX];
    let id_text = stream_id_text(payload, &mut id_buf)?;
    let field_li = decode_chunk(value).map_err(|_| Error::Corrupt)?;
    if field_li.is_empty() || !field_li.len().is_multiple_of(2) {
      return Err(Error::Corrupt);
    }
    let mut arg_li = Vec::with_capacity(3 + field_li.len());
    arg_li.push(CMD_XADD);
    arg_li.push(key);
    arg_li.push(id_text);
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
      let mut id_buf = [0_u8; STREAM_ID_TEXT_MAX];
      let id_text = stream_id_text(payload, &mut id_buf)?;
      push_command(frame_li, &[CMD_XDEL, key, id_text], self.cfg.version)?;
      return Ok(1);
    }
    let command = match kind {
      ValkeyType::Hash => CMD_HDEL,
      ValkeyType::Set => CMD_SREM,
      ValkeyType::ZSet => CMD_ZREM,
      // A chunk deletion cannot be expressed incrementally; silently dropping
      // it would leave a stale element on the replica forever.
      ValkeyType::List => return Err(Error::Corrupt),
      _ => return Ok(0),
    };
    push_command(frame_li, &[command, key, payload], self.cfg.version)?;
    Ok(1)
  }
}

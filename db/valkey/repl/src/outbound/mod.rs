//! Canonical RESP write frames projected from ordered `anydb_cdc` batches.

mod project;
mod service;
mod snapshot;

use std::collections::{BTreeMap, BTreeSet};

use anydb_base::{DatabaseId, EngineKind, OrgId, cpu};
use anydb_engine_spi::{ChangeOp, LogicalBatch, LogicalMutation};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_store::{
  HASH_ENC_INLINE, JSON_ENC_CHUNKED, JSON_ENC_INLINE, LIST_ENC_INLINE, PhysDb, PhysicalVersionKey,
  SET_ENC_INLINE, STRING_ENC_INT64, SubTag, ValkeyMeta, ValkeyType, ZSET_ENC_INLINE, decode_meta,
  parse_meta_key, parse_version_key,
};
pub use service::OutboundPlane;
pub use snapshot::{SNAPSHOT_PAGE_CNT, StoreSnapshotCursor};

use crate::{
  error::{Error, Result},
  projection::{DECIMAL_TEXT_MAX, decimal, push_command, read_be_u32},
  sink::RespFrameBytes,
};
/// Encoding tag of an inline plain string or bitmap.
const STRING_INLINE_ENCODING: u8 = 0;
/// Encoding tag of a chunked string or bitmap.
const STRING_CHUNKED_ENCODING: u8 = 1;
/// Largest number of retired container versions remembered by one stream.
const MAX_RETIRED_VERSION_CNT: usize = 1 << 16;

/// Wire command names.
const CMD_SELECT: &[u8] = b"SELECT";
const CMD_DEL: &[u8] = b"DEL";
const CMD_SET: &[u8] = b"SET";
const CMD_SETRANGE: &[u8] = b"SETRANGE";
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
const CMD_LPUSH: &[u8] = b"LPUSH";
const CMD_XADD: &[u8] = b"XADD";
const CMD_XDEL: &[u8] = b"XDEL";
const CMD_JSON_SET: &[u8] = b"JSON.SET";
const JSON_ROOT: &[u8] = b"$";
const FIELD_TOKEN: &[u8] = b"FIELDS";
const ONE_TOKEN: &[u8] = b"1";

/// Configuration of one outbound CDC projector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboundCfg {
  /// Org exported by the stream.
  pub org_id: OrgId,
  /// Logical database reported to the replica by `SELECT`.
  pub db_id: DatabaseId,
  /// Physical database whose rows the stream exports.
  pub phys_db: PhysDb,
  /// RESP dialect of the emitted frames.
  pub version: RespVersion,
}

impl OutboundCfg {
  /// Builds one projector configuration.
  #[inline]
  #[must_use]
  pub const fn new(
    org_id: OrgId,
    db_id: DatabaseId,
    phys_db: PhysDb,
    version: RespVersion,
  ) -> Self {
    Self {
      org_id,
      db_id,
      phys_db,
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

/// Chunk rows of one version, each carrying its payload and value bytes.
type ChunkRowLi<'a> = Vec<(&'a [u8], &'a [u8])>;
/// Chunk rows grouped by container version.
type ChunkRowMap<'a> = BTreeMap<u64, ChunkRowLi<'a>>;

/// Projects ordered CDC rows into canonical Valkey write commands.
///
/// Metadata rows become `DEL` plus the inline body of the container; versioned
/// sub-rows resolve their user key through metadata seen earlier in this
/// stream or in the current batch. Rows from another org, another database,
/// another engine or a replica origin are dropped before they reach the wire.
#[derive(Debug, Clone)]
pub struct ValkeyCdcEncoder {
  cfg: OutboundCfg,
  selected: bool,
  offset: u64,
  container_map: BTreeMap<u64, Container>,
  version_by_key: BTreeMap<Vec<u8>, u64>,
  /// Version of every key before each metadata row of the current batch.
  prior_version: BTreeMap<(Vec<u8>, u64), u64>,
  /// Versions whose metadata row disappeared; their trailing rows are stale.
  retired_version: BTreeSet<u64>,
}

impl ValkeyCdcEncoder {
  /// Builds a projector bound to one org and database.
  #[must_use]
  pub fn new(cfg: OutboundCfg) -> Self {
    Self {
      cfg,
      selected: false,
      offset: 0,
      container_map: BTreeMap::new(),
      version_by_key: BTreeMap::new(),
      prior_version: BTreeMap::new(),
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
  /// command after org filtering.
  ///
  /// # Errors
  ///
  /// Rejects a malformed row key, a corrupt metadata frame, a corrupt inline or
  /// chunked container, and a sub-row whose container version was never seen.
  pub fn encode_batch(&mut self, batch: &LogicalBatch<'_>) -> Result<Option<RespFrameBytes>> {
    cpu::checkpoint()?;
    if batch.engine != EngineKind::Valkey {
      return Ok(None);
    }
    self.prior_version.clear();
    let json_body = self.collect_json_body(batch)?;
    self.collect_container(batch)?;
    let mut frame_li = Vec::new();
    let mut expire_li = Vec::new();
    let mut mutation_cnt = 0_usize;
    // Container resets go first so a sub-row of the same transaction can never
    // be deleted by a metadata row that happens to sort after it.
    for mutation in batch.mutation_li {
      cpu::checkpoint()?;
      if self.user_meta_key(mutation.key).is_some() {
        mutation_cnt += self.project(mutation, &json_body, &mut frame_li, &mut expire_li)?;
      }
    }
    for mutation in batch.mutation_li {
      cpu::checkpoint()?;
      if self.user_meta_key(mutation.key).is_none() {
        mutation_cnt += self.project(mutation, &json_body, &mut frame_li, &mut expire_li)?;
      }
    }
    mutation_cnt += self.flush_expire(&expire_li, &mut frame_li)?;
    if frame_li.is_empty() {
      return Ok(None);
    }
    let mut next_selected = self.selected;
    // The `SELECT` frame travels in a reserved head slot so it lands before
    // the projected commands without shifting the frame list.
    let mut select_li = Vec::new();
    if !next_selected {
      let mut decimal_buf = [0_u8; DECIMAL_TEXT_MAX];
      let db_text = decimal(self.cfg.db_id.get(), &mut decimal_buf);
      push_command(&mut select_li, &[CMD_SELECT, db_text], self.cfg.version)?;
      next_selected = true;
    }
    let byte_cnt = select_li.iter().chain(frame_li.iter()).map(Vec::len).sum();
    let mut bytes = Vec::with_capacity(byte_cnt);
    for frame in select_li.into_iter().chain(frame_li) {
      cpu::checkpoint()?;
      bytes.extend_from_slice(&frame);
    }
    let offset = self
      .offset
      .checked_add(bytes.len() as u64)
      .ok_or(Error::OffsetOverflow)?;
    self.offset = offset;
    self.selected = next_selected;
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
      cpu::checkpoint()?;
      if mutation.op() != ChangeOp::Put || mutation.origin.is_replica() {
        continue;
      }
      let Some(key) = self.user_meta_key(mutation.key) else {
        continue;
      };
      let Some(raw) = mutation.value() else {
        continue;
      };
      let meta = decode_meta(raw)?;
      // Record the version this key carried before this metadata row overwrites
      // it, including a change introduced earlier in the same batch.
      if let Some(prior) = self.version_by_key.get(key).copied() {
        self
          .prior_version
          .entry((key.to_vec(), meta.version))
          .or_insert(prior);
      }
      self.remember(key, meta.version, meta.kind);
    }
    Ok(())
  }

  /// Aggregates the chunk rows of every chunked JSON document in one pass.
  ///
  /// The whole batch is scanned once: chunk rows are bucketed by version and a
  /// chunked JSON metadata row only consumes the bucket of its own version.
  /// A bucket that is empty or whose concatenated length differs from the
  /// declared document length is corrupt unless the version is already live in
  /// this stream, in which case the metadata row is a TTL-only update.
  fn collect_json_body(&self, batch: &LogicalBatch<'_>) -> Result<BTreeMap<u64, Vec<u8>>> {
    let mut sub_map: ChunkRowMap<'_> = BTreeMap::new();
    let mut meta_map: BTreeMap<u64, (i64, bool)> = BTreeMap::new();
    for mutation in batch.mutation_li {
      if mutation.op() != ChangeOp::Put || mutation.origin.is_replica() {
        continue;
      }
      let Some(raw) = mutation.value() else {
        continue;
      };
      if let Some(key) = self.user_meta_key(mutation.key) {
        let meta = decode_meta(raw)?;
        if meta.kind != ValkeyType::Json || meta.encoding_tag() != JSON_ENC_CHUNKED {
          continue;
        }
        let known = self.version_by_key.get(key) == Some(&meta.version);
        meta_map.insert(meta.version, (meta.exact_len, known));
        continue;
      }
      if let Some(parsed) = self.user_version_key(mutation.key) {
        if parsed.sub_tag != SubTag::Data {
          continue;
        }
        sub_map
          .entry(parsed.version)
          .or_default()
          .push((parsed.payload, raw));
      }
    }
    let mut body_map = BTreeMap::new();
    for (version, (exact_len, known)) in meta_map {
      let Some(sub_li) = sub_map.remove(&version) else {
        if known {
          continue;
        }
        return Err(Error::Corrupt);
      };
      let mut chunk_li = Vec::with_capacity(sub_li.len());
      for (payload, value) in sub_li {
        chunk_li.push((read_be_u32(payload).map_err(|_| Error::Corrupt)?, value));
      }
      chunk_li.sort_by_key(|(index, _)| *index);
      let mut body = Vec::new();
      for (expect, (index, value)) in chunk_li.into_iter().enumerate() {
        if usize::try_from(index).ok() != Some(expect) {
          return Err(Error::Corrupt);
        }
        body.extend_from_slice(value);
      }
      let exact_len = u64::try_from(exact_len).map_err(|_| Error::Corrupt)?;
      if body.len() as u64 != exact_len {
        return Err(Error::Corrupt);
      }
      body_map.insert(version, body);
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
    if mutation.origin.is_replica() {
      return Ok(0);
    }
    if self.user_meta_key(mutation.key).is_some() {
      return self.project_meta(mutation, json_body, frame_li, expire_li);
    }
    if self.user_version_key(mutation.key).is_some() {
      return self.project_version(mutation, json_body, frame_li);
    }
    Ok(0)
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
      .user_meta_key(mutation.key)
      .ok_or(Error::Protocol("truncated valkey metadata key"))?;
    if mutation.op() == ChangeOp::Delete {
      push_command(frame_li, &[CMD_DEL, key], self.cfg.version)?;
      self.forget(key);
      return Ok(1);
    }
    let Some(raw) = mutation.value() else {
      return Ok(0);
    };
    let meta = decode_meta(raw)?;
    // An unknown string or JSON encoding cannot be projected; failing here is
    // safer than silently dropping the value from the replica.
    match meta.kind {
      ValkeyType::String
        if !matches!(
          meta.encoding_tag(),
          STRING_INLINE_ENCODING | STRING_ENC_INT64 | STRING_CHUNKED_ENCODING
        ) =>
      {
        return Err(Error::Corrupt);
      }
      ValkeyType::Json if !matches!(meta.encoding_tag(), JSON_ENC_INLINE | JSON_ENC_CHUNKED) => {
        return Err(Error::Corrupt);
      }
      _ => {}
    }
    let old_meta = mutation.old_value.map(decode_meta).transpose()?;
    let prior = self
      .prior_version
      .get(&(key.to_vec(), meta.version))
      .copied();
    // A version change is proven either by the previous value carried on the
    // mutation or by the version the stream already learned for this key. An
    // inline body is also an explicit overwrite. Without one of those proofs a
    // TTL-only metadata update must never delete the live container.
    let version_changed = old_meta
      .as_ref()
      .is_some_and(|old| old.version != meta.version)
      || prior.is_some_and(|prior| prior != meta.version);
    // A chunked JSON body assembled in this batch is materialized through the
    // metadata row even though the row itself carries no inline bytes.
    let has_body = carries_inline_body(&meta) || json_body.contains_key(&meta.version);
    let rebuild = version_changed || has_body;
    // A metadata row always establishes the live version of its key. When one
    // batch deletes a key and recreates it at a new version, the earlier
    // `forget` retired the version learned by `collect_container`; restoring it
    // here keeps the following sub-rows of the new version projectable instead
    // of dropping them as stale.
    self.retired_version.remove(&meta.version);
    self.remember(key, meta.version, meta.kind);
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

  /// Remembers the live version of one user key and retires its predecessor.
  fn remember(&mut self, key: &[u8], version: u64, kind: ValkeyType) {
    if let Some(previous) = self.version_by_key.insert(key.to_vec(), version)
      && previous != version
    {
      self.container_map.remove(&previous);
      self.retire(previous);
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
      self.retire(previous);
    }
  }

  /// Retires one version while keeping the retired set bounded.
  fn retire(&mut self, version: u64) {
    self.retired_version.insert(version);
    while self.retired_version.len() > MAX_RETIRED_VERSION_CNT {
      self.retired_version.pop_first();
    }
  }

  /// Emits the deferred key deadline commands after every body command.
  fn flush_expire(&self, expire_li: &[ExpireOp], frame_li: &mut Vec<Vec<u8>>) -> Result<usize> {
    let mut decimal_buf = [0_u8; DECIMAL_TEXT_MAX];
    for op in expire_li {
      if op.expire_at_ms > 0 {
        let expire_text = decimal(op.expire_at_ms, &mut decimal_buf);
        push_command(
          frame_li,
          &[CMD_PEXPIREAT, &op.key, expire_text],
          self.cfg.version,
        )?;
      } else {
        push_command(frame_li, &[CMD_PERSIST, &op.key], self.cfg.version)?;
      }
    }
    Ok(expire_li.len())
  }

  /// User key of one in-scope metadata row.
  fn user_meta_key<'a>(&self, key: &'a [u8]) -> Option<&'a [u8]> {
    let parsed = parse_meta_key(key)?;
    self
      .in_scope(parsed.org_id, parsed.phys_db)
      .then_some(parsed.key)
  }

  /// One decoded in-scope versioned sub-row.
  fn user_version_key<'a>(&self, key: &'a [u8]) -> Option<PhysicalVersionKey<'a>> {
    let parsed = parse_version_key(key)?;
    self
      .in_scope(parsed.org_id, parsed.phys_db)
      .then_some(parsed)
  }

  /// Whether one decoded row belongs to the exported org and database.
  fn in_scope(&self, org_id: OrgId, phys_db: PhysDb) -> bool {
    org_id == self.cfg.org_id && phys_db == self.cfg.phys_db
  }
}

/// Appends one incremental list push of `item_li`.
fn push_list_side(
  key: &[u8],
  command: &[u8],
  item_li: &[Vec<u8>],
  version: RespVersion,
  frame_li: &mut Vec<Vec<u8>>,
) -> Result<usize> {
  if item_li.is_empty() {
    return Ok(0);
  }
  let mut arg_li = Vec::with_capacity(2 + item_li.len());
  arg_li.push(command);
  arg_li.push(key);
  // `LPUSH k a b` leaves `b` at the head, so prepended elements must travel in
  // reverse logical order. `RPUSH` appends in logical order.
  if command == CMD_LPUSH {
    for item in item_li.iter().rev() {
      arg_li.push(item.as_slice());
    }
  } else {
    for item in item_li {
      arg_li.push(item.as_slice());
    }
  }
  push_command(frame_li, &arg_li, version)?;
  Ok(1)
}

/// Whether a metadata row carries its whole body inline.
fn carries_inline_body(meta: &ValkeyMeta) -> bool {
  match meta.kind {
    ValkeyType::String => {
      matches!(
        meta.encoding_tag(),
        STRING_INLINE_ENCODING | STRING_ENC_INT64
      )
    }
    ValkeyType::Hash => meta.encoding_tag() == HASH_ENC_INLINE,
    ValkeyType::List => meta.encoding_tag() == LIST_ENC_INLINE,
    ValkeyType::Set => meta.encoding_tag() == SET_ENC_INLINE,
    ValkeyType::ZSet => meta.encoding_tag() == ZSET_ENC_INLINE,
    ValkeyType::Json => meta.encoding_tag() == JSON_ENC_INLINE,
    ValkeyType::Hll => true,
    ValkeyType::Stream => false,
  }
}

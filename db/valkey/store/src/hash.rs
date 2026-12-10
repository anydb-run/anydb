//! Valkey Hash layout and shared physical access helpers.
//!
//! A small hash keeps every field inside [`ValkeyMeta::ext_header`], so a full
//! read costs one metadata `Get`. A larger hash promotes once to one
//! `SubTag::Data` row per field (`expire_at: u64 BE || value`). Its cardinality
//! stays inline in `ValkeyMeta::exact_len` until a writer conflict or the split
//! threshold lazily promotes it to 64 `SubTag::Counter` shards.
//!
//! Every field row carries its own absolute expiry deadline in milliseconds;
//! zero means persistent. Reads filter logically expired fields and the
//! container is dropped as soon as it has no live field left. Every expiring
//! external field also owns one ordered `SubTag::Index` row keyed by its
//! deadline, which lets `HLEN` count expired fields without sweeping the data
//! rows and lets point lookups clean both rows together.

use anydb_kv::{KvClient, MutationEntry, TiKvTxn};
use ihash::HashMap;

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  key::{
    INLINE_MAX_ITEMS, KeyValue, STRING_CHUNK_BYTES, counter_shard_of, hash_data_end,
    hash_data_start, hash_field_key, hash_index_key, hash_index_start,
  },
  store::View,
  store_ctx::{ExpiredList, MetaDst},
};

/// Encoding tag of an inline hash.
pub(crate) const HASH_ENC_INLINE: u8 = 0;
/// Encoding tag of an externally stored hash.
pub(crate) const HASH_ENC_EXTERNAL: u8 = 1;
/// Metadata extension flag marking a hash with at least one field TTL.
pub(crate) const HASH_FLAG_TTL: u8 = 0x01;

/// Rows read by one page of a full hash sweep.
const HASH_SWEEP_PAGE: u32 = 1_024;

/// One decoded hash field with its absolute expiry deadline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HashField {
  /// Absolute Unix-millisecond deadline; zero means persistent.
  pub expire_at_ms: u64,
  /// Raw field bytes.
  pub field: Vec<u8>,
  /// Raw field value.
  pub value: Vec<u8>,
}

/// Result of one full lazy-expiry sweep.
#[derive(Debug, Clone)]
pub(crate) struct HashLiveScan {
  /// Fields that remain live after the sweep.
  pub field_li: Vec<HashField>,
  /// Whether the sweep removed at least one expired row.
  pub changed: bool,
  /// Per-shard cardinality decrement caused by the removed fields.
  pub delta_by_slot: HashMap<u8, i64>,
}

/// Read context shared by the external Hash command helpers.
pub(crate) struct HashViewCtx<'a, 'b, B: KvClient + 'static> {
  /// Transaction that owns the mutations of a write command.
  pub txn: &'a TiKvTxn<B>,
  /// Transaction or snapshot view used for every read.
  pub view: &'a View<'b, B>,
  /// Logical key bound to the command.
  pub key: &'a [u8],
  /// Metadata of the live container.
  pub meta: &'a ValkeyMeta,
  /// Current wall clock in Unix milliseconds.
  pub now: u64,
}

/// Condition flag attached to one field-expiry command.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FieldExpireCond {
  /// Always overwrite the current deadline.
  #[default]
  Always,
  /// Only when the field has no deadline.
  Nx,
  /// Only when the field already has a deadline.
  Xx,
  /// Only when the new deadline is later than the current one.
  Gt,
  /// Only when the new deadline is earlier than the current one.
  Lt,
}

/// Options of one `HRANDFIELD`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HRandFieldCfg {
  /// Number of fields; negative repeats with replacement. `None` means one.
  pub count: Option<i64>,
  /// Return field/value pairs instead of plain fields.
  pub with_value: bool,
}

/// Result shape of one `HRANDFIELD`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HRandField {
  /// Single field form, `None` when the key is missing.
  Field(Option<Vec<u8>>),
  /// Plain field list form.
  FieldList(Vec<Vec<u8>>),
  /// Field/value pair list form.
  PairList(Vec<KeyValue>),
}

/// Whether one field deadline is still in the future.
#[inline]
pub(crate) fn hash_live(expire_at_ms: u64, now_ms: u64) -> bool {
  expire_at_ms == 0 || expire_at_ms > now_ms
}

/// Serialized byte count of the inline field sequence carried in `ext_header`.
///
/// Saturating arithmetic keeps an oversized field or value on the external
/// path instead of failing the whole command.
pub(crate) fn hash_inline_encoded_len(field_li: &[HashField]) -> usize {
  let mut len = 2_usize;
  for field in field_li {
    len = len
      .saturating_add(8)
      .saturating_add(2)
      .saturating_add(field.field.len())
      .saturating_add(2)
      .saturating_add(field.value.len());
  }
  len
}

/// Whether one hash still fits inline.
///
/// Both the item cap and the serialized `ext_header` byte cap must hold, so a
/// metadata row never carries a payload larger than [`STRING_CHUNK_BYTES`].
pub(crate) fn hash_inline_fits(field_li: &[HashField]) -> bool {
  field_li.len() <= INLINE_MAX_ITEMS && hash_inline_encoded_len(field_li) <= STRING_CHUNK_BYTES
}

/// Encodes the inline field sequence carried inside `ext_header`.
///
/// Only called once [`hash_inline_fits`] returned `true`, so every length is at
/// most [`STRING_CHUNK_BYTES`] and fits a `u16`.
pub(crate) fn hash_inline_encode(field_li: &[HashField]) -> Result<Vec<u8>> {
  let cnt = u16::try_from(field_li.len()).map_err(|_| Error::TooLarge)?;
  let mut out = Vec::with_capacity(2 + field_li.len() * 8);
  out.extend_from_slice(&cnt.to_be_bytes());
  for field in field_li {
    out.extend_from_slice(&field.expire_at_ms.to_be_bytes());
    let field_len = u16::try_from(field.field.len()).map_err(|_| Error::TooLarge)?;
    out.extend_from_slice(&field_len.to_be_bytes());
    out.extend_from_slice(&field.field);
    let value_len = u16::try_from(field.value.len()).map_err(|_| Error::TooLarge)?;
    out.extend_from_slice(&value_len.to_be_bytes());
    out.extend_from_slice(&field.value);
  }
  Ok(out)
}

/// Decodes an inline field sequence produced by [`hash_inline_encode`].
pub(crate) fn hash_inline_decode(raw: &[u8]) -> Result<Vec<HashField>> {
  if raw.is_empty() {
    return Ok(Vec::new());
  }
  let mut idx = 0_usize;
  let cnt = usize::from(read_u16(raw, &mut idx)?);
  let mut out = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let expire_at_ms = read_u64(raw, &mut idx)?;
    let field_len = usize::from(read_u16(raw, &mut idx)?);
    let field = take(raw, &mut idx, field_len)?.to_vec();
    let value_len = usize::from(read_u16(raw, &mut idx)?);
    let value = take(raw, &mut idx, value_len)?.to_vec();
    out.push(HashField {
      expire_at_ms,
      field,
      value,
    });
  }
  if idx != raw.len() {
    return Err(Error::CorruptHash);
  }
  Ok(out)
}

/// Encodes one external field row.
pub(crate) fn hash_row_encode(expire_at_ms: u64, value: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(8 + value.len());
  out.extend_from_slice(&expire_at_ms.to_be_bytes());
  out.extend_from_slice(value);
  out
}

/// Decodes one external field row.
pub(crate) fn hash_row_decode(raw: &[u8]) -> Result<(u64, Vec<u8>)> {
  if raw.len() < 8 {
    return Err(Error::CorruptHash);
  }
  let (head, value) = raw.split_at(8);
  let arr: [u8; 8] = head.try_into().map_err(|_| Error::CorruptHash)?;
  Ok((u64::from_be_bytes(arr), value.to_vec()))
}

/// Whether one metadata row is an inline hash.
#[inline]
pub(crate) fn hash_is_inline(meta: &ValkeyMeta) -> bool {
  meta.encoding_tag() == HASH_ENC_INLINE
}

/// Whether one metadata row is an external hash.
#[inline]
pub(crate) fn hash_is_external(meta: &ValkeyMeta) -> bool {
  meta.encoding_tag() == HASH_ENC_EXTERNAL
}

/// Whether one external hash owns at least one field TTL.
#[inline]
pub(crate) fn hash_has_ttl(meta: &ValkeyMeta) -> bool {
  hash_is_external(meta)
    && meta
      .ext_header
      .first()
      .is_some_and(|flag| *flag & HASH_FLAG_TTL != 0)
}

/// Marks one external hash as owning field TTLs.
pub(crate) fn hash_mark_ttl(meta: &mut ValkeyMeta) {
  if meta.ext_header.is_empty() {
    meta.ext_header.push(0);
  }
  if let Some(flag) = meta.ext_header.first_mut() {
    *flag |= HASH_FLAG_TTL;
  }
}

/// First occurrence of every distinct field in one multi-field command.
pub(crate) fn unique_field_li(field_li: &[Vec<u8>]) -> Vec<Vec<u8>> {
  let mut idx_by_field: HashMap<&[u8], usize> = HashMap::default();
  let mut out = Vec::with_capacity(field_li.len());
  for field in field_li {
    let next = out.len();
    let idx = *idx_by_field.entry(field.as_slice()).or_insert(next);
    if idx == next {
      out.push(field.clone());
    }
  }
  out
}

/// Position of one field inside the unique field list.
pub(crate) fn field_index(unique_li: &[Vec<u8>], field: &[u8]) -> Result<usize> {
  unique_li
    .iter()
    .position(|item| item.as_slice() == field)
    .ok_or(Error::CorruptHash)
}

/// Splits one inline field sequence into live fields and a changed flag.
pub(crate) fn hash_inline_live(field_li: Vec<HashField>, now: u64) -> (Vec<HashField>, bool) {
  let total = field_li.len();
  let live: Vec<HashField> = field_li
    .into_iter()
    .filter(|field| hash_live(field.expire_at_ms, now))
    .collect();
  let changed = live.len() != total;
  (live, changed)
}

fn read_u16(raw: &[u8], idx: &mut usize) -> Result<u16> {
  let end = idx.checked_add(2).ok_or(Error::CorruptHash)?;
  let bytes = raw.get(*idx..end).ok_or(Error::CorruptHash)?;
  *idx = end;
  let arr: [u8; 2] = bytes.try_into().map_err(|_| Error::CorruptHash)?;
  Ok(u16::from_be_bytes(arr))
}

fn read_u64(raw: &[u8], idx: &mut usize) -> Result<u64> {
  let end = idx.checked_add(8).ok_or(Error::CorruptHash)?;
  let bytes = raw.get(*idx..end).ok_or(Error::CorruptHash)?;
  *idx = end;
  let arr: [u8; 8] = bytes.try_into().map_err(|_| Error::CorruptHash)?;
  Ok(u64::from_be_bytes(arr))
}

fn take<'a>(raw: &'a [u8], idx: &mut usize, len: usize) -> Result<&'a [u8]> {
  let end = idx.checked_add(len).ok_or(Error::CorruptHash)?;
  let bytes = raw.get(*idx..end).ok_or(Error::CorruptHash)?;
  *idx = end;
  Ok(bytes)
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Loads the metadata of one hash and purges an already expired container.
  pub(crate) async fn hash_load_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<ValkeyMeta>> {
    let (mut meta_li, expired_li) = self.load_meta_view(view, &[key.to_vec()]).await?;
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, mutation_li)?;
    }
    let meta = meta_li.pop().flatten();
    if let Some(meta) = &meta {
      if meta.kind != ValkeyType::Hash {
        return Err(Error::WrongType);
      }
      if !hash_is_inline(meta) && !hash_is_external(meta) {
        return Err(Error::CorruptMeta);
      }
    }
    Ok(meta)
  }

  /// Loads one hash metadata row for a read-only command.
  ///
  /// Expired containers are left for the background drain instead of being
  /// deleted inside a foreground read transaction.
  pub(crate) async fn hash_load_read(
    &self,
    view: &View<'_, B>,
    key: &[u8],
  ) -> Result<(Option<ValkeyMeta>, ExpiredList)> {
    let (mut meta_li, expired_li) = self.load_meta_view(view, &[key.to_vec()]).await?;
    let meta = meta_li.pop().flatten();
    if let Some(meta) = &meta {
      if meta.kind != ValkeyType::Hash {
        return Err(Error::WrongType);
      }
      if !hash_is_inline(meta) && !hash_is_external(meta) {
        return Err(Error::CorruptMeta);
      }
    }
    Ok((meta, expired_li))
  }

  /// Builds one hash field data key.
  pub(crate) fn hash_field_key_of(&self, version: u64, field: &[u8]) -> Vec<u8> {
    hash_field_key(self.tenant_id, self.db_id, version, field)
  }

  /// Builds one hash field-expiry index key.
  pub(crate) fn hash_index_key_of(&self, version: u64, expire_at_ms: u64, field: &[u8]) -> Vec<u8> {
    hash_index_key(self.tenant_id, self.db_id, version, expire_at_ms, field)
  }

  /// Buffers one field-expiry index row.
  pub(crate) fn push_index_put(
    &self,
    version: u64,
    expire_at_ms: u64,
    field: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    let key = self.hash_index_key_of(version, expire_at_ms, field);
    mutation_li.push(MutationEntry::put(&key, &[]));
  }

  /// Deletes one field-expiry index row.
  pub(crate) fn push_index_delete(
    &self,
    version: u64,
    expire_at_ms: u64,
    field: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    let key = self.hash_index_key_of(version, expire_at_ms, field);
    mutation_li.push(MutationEntry::delete(&key));
  }

  /// Deletes one field row plus its expiry index row when it had a deadline.
  pub(crate) fn push_row_cleanup(
    &self,
    version: u64,
    expire_at_ms: u64,
    field: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    self.push_row_delete(version, field, mutation_li);
    if expire_at_ms > 0 {
      self.push_index_delete(version, expire_at_ms, field, mutation_li);
    }
  }

  /// Builds the half-open data range of one hash version.
  pub(crate) fn hash_range(&self, version: u64) -> (Vec<u8>, Vec<u8>) {
    (
      hash_data_start(self.tenant_id, self.db_id, version),
      hash_data_end(self.tenant_id, self.db_id, version),
    )
  }

  /// Buffers one hash field row write.
  pub(crate) fn hash_put_row(
    &self,
    version: u64,
    field: &[u8],
    expire_at_ms: u64,
    value: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    let key = self.hash_field_key_of(version, field);
    let raw = hash_row_encode(expire_at_ms, value);
    mutation_li.push(MutationEntry::put(&key, &raw));
  }

  /// Reads a batch of hash field rows.
  pub(crate) async fn hash_field_row_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    field_li: &[Vec<u8>],
  ) -> Result<Vec<Option<(u64, Vec<u8>)>>> {
    let key_li: Vec<Vec<u8>> = field_li
      .iter()
      .map(|field| self.hash_field_key_of(version, field))
      .collect();
    let value_li = self.view_get_li(view, key_li).await?;
    let mut out = Vec::with_capacity(value_li.len());
    for raw in value_li {
      out.push(match raw {
        Some(raw) => Some(hash_row_decode(&raw)?),
        None => None,
      });
    }
    Ok(out)
  }

  /// Counts the field-expiry index rows whose deadline is not after `now`.
  ///
  /// The scan is bounded to `[I{0}, I{now + 1})`, so a persistent hash or one
  /// with only future deadlines touches no data rows at all.
  pub(crate) async fn hash_expired_cnt(
    &self,
    view: &View<'_, B>,
    version: u64,
    now: u64,
  ) -> Result<u64> {
    let begin = hash_index_start(self.tenant_id, self.db_id, version);
    let end = self.hash_index_key_of(version, now.saturating_add(1), b"");
    let mut cursor = begin;
    let mut cnt = 0_u64;
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, HASH_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      cnt = cnt.saturating_add(u64::try_from(page_len).map_err(|_| Error::TooLarge)?);
      if page_len < HASH_SWEEP_PAGE as usize {
        break;
      }
      if let Some((key, _)) = pair_li.last() {
        cursor = key.clone();
        cursor.push(0);
      }
    }
    Ok(cnt)
  }

  /// Reads every field row of one version without touching counters.
  pub(crate) async fn hash_scan_all(
    &self,
    view: &View<'_, B>,
    version: u64,
  ) -> Result<Vec<HashField>> {
    let (start, end) = self.hash_range(version);
    let prefix = start.clone();
    let mut cursor = start;
    let mut out = Vec::new();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, HASH_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (key, raw) in pair_li {
        let field = key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::CorruptHash)?
          .to_vec();
        let (expire_at_ms, value) = hash_row_decode(&raw)?;
        out.push(HashField {
          expire_at_ms,
          field,
          value,
        });
        cursor = key;
        cursor.push(0);
      }
      if page_len < HASH_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Reads every field row and lazily deletes the expired ones.
  pub(crate) async fn hash_live_scan(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    now: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<HashLiveScan> {
    let field_li = self.hash_scan_all(view, meta.version).await?;
    let total = field_li.len();
    let mut live = Vec::with_capacity(total);
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    for field in field_li {
      if hash_live(field.expire_at_ms, now) {
        live.push(field);
      } else {
        self.push_row_cleanup(meta.version, field.expire_at_ms, &field.field, mutation_li);
        *delta_by_slot
          .entry(counter_shard_of(&field.field))
          .or_insert(0) -= 1;
      }
    }
    let changed = live.len() != total;
    Ok(HashLiveScan {
      field_li: live,
      changed,
      delta_by_slot,
    })
  }

  /// Reads every live inline field and rewrites the metadata when it pruned.
  pub(crate) async fn hash_inline_read(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<HashField>> {
    let (field_li, changed) = hash_inline_live(hash_inline_decode(&ctx.meta.ext_header)?, ctx.now);
    if changed || field_li.is_empty() {
      self
        .hash_store(
          ctx.txn,
          ctx.key,
          MetaDst {
            old: Some(ctx.meta),
            expire_at_ms: ctx.meta.expire_at_ms,
          },
          field_li.clone(),
          mutation_li,
        )
        .await?;
    }
    Ok(field_li)
  }

  /// Reads every live field of one hash without committing any cleanup.
  pub(crate) async fn hash_all_live_read(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    now: u64,
  ) -> Result<Vec<HashField>> {
    if hash_is_inline(meta) {
      let (field_li, _) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
      return Ok(field_li);
    }
    let field_li = self.hash_scan_all(view, meta.version).await?;
    if !hash_has_ttl(meta) {
      return Ok(field_li);
    }
    Ok(
      field_li
        .into_iter()
        .filter(|field| hash_live(field.expire_at_ms, now))
        .collect(),
    )
  }

  /// Reads every live external field and updates the length counters.
  pub(crate) async fn hash_external_live(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<HashField>> {
    if !hash_has_ttl(ctx.meta) {
      return self.hash_scan_all(ctx.view, ctx.meta.version).await;
    }
    let scan = self
      .hash_live_scan(ctx.view, ctx.meta, ctx.now, mutation_li)
      .await?;
    if scan.field_li.is_empty() {
      // Every field either expired or never existed: the container itself is
      // gone, so drop the metadata row and let GC reclaim the versioned rows.
      self.push_drop(ctx.key, ctx.meta, mutation_li)?;
      return Ok(scan.field_li);
    }
    if scan.changed {
      if ctx.meta.len_mode != 0 {
        self.share_meta(ctx.key, mutation_li);
      }
      self
        .counter_apply(
          ctx.view,
          ctx.key,
          ctx.meta,
          &scan.delta_by_slot,
          mutation_li,
        )
        .await?;
    }
    Ok(scan.field_li)
  }

  /// Reads every live field of an inline or external hash.
  pub(crate) async fn hash_all_live(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<HashField>> {
    if hash_is_inline(ctx.meta) {
      self.hash_inline_read(ctx, mutation_li).await
    } else {
      self.hash_external_live(ctx, mutation_li).await
    }
  }

  /// Stores an inline or external hash body.
  ///
  /// An inline field list that grows past the promotion threshold allocates a
  /// fresh version and rewrites every field as an external row. An external
  /// container never demotes back to inline. The cardinality of an external
  /// container stays inline in `ValkeyMeta::exact_len` until a writer conflict
  /// or the split threshold promotes it lazily.
  pub(crate) async fn hash_store(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
    dst: MetaDst<'_>,
    field_li: Vec<HashField>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if field_li.is_empty() {
      if let Some(meta) = dst.old {
        self.push_drop(key, meta, mutation_li)?;
      }
      return Ok(());
    }
    let inline = hash_inline_fits(&field_li);
    if inline && dst.old.is_none_or(hash_is_inline) {
      return match dst.old {
        Some(meta) => {
          let mut next = meta.clone();
          next.encoding = HASH_ENC_INLINE;
          next.len_mode = 0;
          next.exact_len = i64::try_from(field_li.len()).map_err(|_| Error::TooLarge)?;
          next.ext_header = hash_inline_encode(&field_li)?;
          self.push_meta(key, &next, mutation_li)
        }
        None => {
          let version = self.next_version(txn, None).await?;
          let mut meta = ValkeyMeta::new(ValkeyType::Hash, version);
          meta.expire_at_ms = dst.expire_at_ms;
          meta.exact_len = i64::try_from(field_li.len()).map_err(|_| Error::TooLarge)?;
          meta.ext_header = hash_inline_encode(&field_li)?;
          self.push_meta(key, &meta, mutation_li)
        }
      };
    }
    self
      .hash_write_external(txn, key, dst, &field_li, mutation_li)
      .await
  }

  /// Writes one external hash version with an inline cardinality.
  async fn hash_write_external(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
    dst: MetaDst<'_>,
    field_li: &[HashField],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let version = self.next_version(txn, dst.old).await?;
    let mut ttl = false;
    for field in field_li {
      let row_key = self.hash_field_key_of(version, &field.field);
      let raw = hash_row_encode(field.expire_at_ms, &field.value);
      mutation_li.push(MutationEntry::put(&row_key, &raw));
      if field.expire_at_ms != 0 {
        self.push_index_put(version, field.expire_at_ms, &field.field, mutation_li);
        ttl = true;
      }
    }
    let mut ext_header = Vec::with_capacity(1);
    ext_header.push(if ttl { HASH_FLAG_TTL } else { 0 });
    let meta = ValkeyMeta {
      kind: ValkeyType::Hash,
      version,
      expire_at_ms: dst.expire_at_ms,
      encoding: HASH_ENC_EXTERNAL,
      len_mode: 0,
      exact_len: i64::try_from(field_li.len()).map_err(|_| Error::TooLarge)?,
      ext_header,
    };
    self.push_meta(key, &meta, mutation_li)?;
    if let Some(old) = dst.old {
      self.push_gc(old, mutation_li)?;
    }
    Ok(())
  }
}

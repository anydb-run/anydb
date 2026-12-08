//! Valkey Set layout, inline promotion and shared physical access helpers.
//!
//! A small set keeps every member inside [`ValkeyMeta::ext_header`], so a full
//! read costs one metadata `Get`. A larger set promotes once to one
//! `SubTag::Data` membership row per member plus one `SubTag::Index` sampling
//! row per member, salted by the container version and ordered by a uniformly
//! mixed 64-bit rank. Each index row also carries its member bytes, so two
//! members with the same rank and hash never share a row. A random `Seek` on
//! that index reaches one member in O(1) regardless of the set size, which is
//! what `SRANDMEMBER` and `SPOP` rely on. Sixty-four `SubTag::Counter` shards
//! carry the cardinality so single-member writes never serialise on one hot
//! metadata field.

use anydb_kv::{KvClient, MutationEntry};
use ihash::{HashMap, HashSet, hash64};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  key::{
    CONTAINER_INLINE_MAX_BYTES, COUNTER_SHARD_CNT, INLINE_MAX_ITEMS, counter_shard_of,
    counter_slot_key, key_hash8, set_data_end, set_data_key, set_data_start, set_index_end,
    set_index_key, set_index_seek_key, set_index_start,
  },
  rand::mix64,
  store::View,
};

/// Encoding tag of an inline set.
pub const SET_ENC_INLINE: u8 = 0;
/// Encoding tag of an externally stored set.
pub const SET_ENC_EXTERNAL: u8 = 1;
/// Length mode of a set whose cardinality lives in the 64 counter shards.
pub(crate) const SET_LEN_MODE_SHARDED: u8 = 1;
/// Rows read by one page of a full set sweep.
pub(crate) const SET_SWEEP_PAGE: u32 = 1_024;

/// Per-version salt derived from the globally unique container version.
const SET_SALT_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
/// Number of counter shards as a `usize`.
const SHARD_CNT: usize = COUNTER_SHARD_CNT as usize;

/// Serialized byte count of the inline member sequence carried in `ext_header`.
///
/// Saturating arithmetic keeps an oversized member on the external path
/// instead of failing the whole command.
pub(crate) fn set_inline_encoded_len(member_li: &[Vec<u8>]) -> usize {
  let mut len = 2_usize;
  for member in member_li {
    len = len.saturating_add(2).saturating_add(member.len());
  }
  len
}

/// Whether one set still fits inline.
///
/// Both the item cap and the serialized `ext_header` byte cap must hold. The
/// member length is compared as a `usize` before any `u16` cast, so a member
/// larger than 64 KiB promotes to an external row instead of failing.
pub(crate) fn set_inline_fits(member_li: &[Vec<u8>]) -> bool {
  member_li.len() <= INLINE_MAX_ITEMS
    && set_inline_encoded_len(member_li) <= CONTAINER_INLINE_MAX_BYTES
}

/// Encodes the inline member sequence carried inside `ext_header`.
///
/// Only called once [`set_inline_fits`] returned `true`, so every length is at
/// most [`CONTAINER_INLINE_MAX_BYTES`] and fits a `u16`.
pub(crate) fn set_inline_encode(member_li: &[Vec<u8>]) -> Result<Vec<u8>> {
  let cnt = u16::try_from(member_li.len()).map_err(|_| Error::TooLarge)?;
  let mut out = Vec::with_capacity(set_inline_encoded_len(member_li));
  out.extend_from_slice(&cnt.to_be_bytes());
  for member in member_li {
    let len = u16::try_from(member.len()).map_err(|_| Error::TooLarge)?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(member);
  }
  Ok(out)
}

/// Decodes an inline member sequence produced by [`set_inline_encode`].
pub(crate) fn set_inline_decode(raw: &[u8]) -> Result<Vec<Vec<u8>>> {
  if raw.is_empty() {
    return Ok(Vec::new());
  }
  let mut idx = 0_usize;
  let cnt = usize::from(set_read_u16(raw, &mut idx)?);
  let mut out = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let len = usize::from(set_read_u16(raw, &mut idx)?);
    out.push(set_take(raw, &mut idx, len)?.to_vec());
  }
  if idx != raw.len() {
    return Err(Error::CorruptSet);
  }
  Ok(out)
}

/// Deterministic sampling rank of one member inside one set version.
///
/// The per-version salt keeps the rank independent from the member bytes, so a
/// rank does not expose the member or the ranks of related members. The value is
/// recomputed on `SREM` and `SPOP`, which keeps the forward and reverse index
/// mapping exact without a second stored copy.
#[inline]
pub(crate) fn set_member_rank(version: u64, member: &[u8]) -> [u8; 8] {
  let salt = mix64(version ^ SET_SALT_SEED);
  mix64(hash64(member) ^ salt).to_be_bytes()
}

/// Whether one metadata row is an inline set.
#[inline]
pub(crate) fn set_is_inline(meta: &ValkeyMeta) -> bool {
  meta.encoding_tag() == SET_ENC_INLINE
}

/// Whether one metadata row is an external set.
#[inline]
pub(crate) fn set_is_external(meta: &ValkeyMeta) -> bool {
  meta.encoding_tag() == SET_ENC_EXTERNAL
}

/// First occurrence of every distinct member in one multi-member command.
pub(crate) fn unique_member_li(member_li: &[Vec<u8>]) -> Vec<Vec<u8>> {
  let mut seen: HashSet<&[u8]> = HashSet::default();
  let mut out = Vec::with_capacity(member_li.len());
  for member in member_li {
    if seen.insert(member.as_slice()) {
      out.push(member.clone());
    }
  }
  out
}

/// Sorts and deduplicates one member list.
pub(crate) fn set_sort_unique(member_li: &mut Vec<Vec<u8>>) {
  member_li.sort_unstable();
  member_li.dedup();
}

/// Shifts one counter by a signed delta without wrapping below zero.
pub(crate) fn set_counter_shift(cur: u64, delta: i64) -> u64 {
  if delta >= 0 {
    cur.saturating_add(u64::try_from(delta).unwrap_or(u64::MAX))
  } else {
    cur.saturating_sub(delta.unsigned_abs())
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Loads the metadata of one set and purges an already expired container.
  pub(crate) async fn set_load_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<ValkeyMeta>> {
    let meta_li = self
      .set_load_key_li(view, &[key.to_vec()], mutation_li)
      .await?;
    Ok(meta_li.into_iter().next().flatten())
  }

  /// Loads the metadata of several sets in one snapshot.
  ///
  /// Expired slots become `None` and are dropped inside the caller's
  /// transaction. Any live slot of another type is a `WRONGTYPE` error.
  pub(crate) async fn set_load_key_li(
    &self,
    view: &View<'_, B>,
    key_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<Option<ValkeyMeta>>> {
    let (meta_li, expired_li) = self.load_meta_view(view, key_li).await?;
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, mutation_li)?;
    }
    for meta in meta_li.iter().flatten() {
      if meta.kind != ValkeyType::Set {
        return Err(Error::WrongType);
      }
      if !set_is_inline(meta) && !set_is_external(meta) {
        return Err(Error::CorruptMeta);
      }
    }
    Ok(meta_li)
  }

  /// Builds one set membership row key.
  pub(crate) fn set_data_key_of(&self, version: u64, member: &[u8]) -> Vec<u8> {
    set_data_key(self.tenant_id, self.db_id, version, member)
  }

  /// Builds one set sampling-index row key from a member.
  pub(crate) fn set_index_key_of_member(&self, version: u64, member: &[u8]) -> Vec<u8> {
    let rank = set_member_rank(version, member);
    let hash8 = key_hash8(member);
    set_index_key(self.tenant_id, self.db_id, version, &rank, &hash8, member)
  }

  /// Loads the metadata of an `*STORE` destination without a type check.
  ///
  /// `*STORE` overwrites any existing destination key, so only source keys are
  /// validated as sets. An already expired destination is dropped lazily and
  /// reported as missing.
  pub(crate) async fn set_load_dst_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<ValkeyMeta>> {
    let (mut meta_li, expired_li) = self.load_meta_view(view, &[key.to_vec()]).await?;
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, mutation_li)?;
    }
    Ok(meta_li.pop().flatten())
  }

  /// Builds a random `Seek` point of one set sampling index.
  pub(crate) fn set_index_seek_of(&self, version: u64, rank_be: &[u8; 8]) -> Vec<u8> {
    set_index_seek_key(self.tenant_id, self.db_id, version, rank_be)
  }

  /// Builds the inclusive start of one set sampling index.
  pub(crate) fn set_index_start_of(&self, version: u64) -> Vec<u8> {
    set_index_start(self.tenant_id, self.db_id, version)
  }

  /// Builds the exclusive end of one set sampling index.
  pub(crate) fn set_index_end_of(&self, version: u64) -> Vec<u8> {
    set_index_end(self.tenant_id, self.db_id, version)
  }

  /// Builds the half-open membership range of one set version.
  pub(crate) fn set_data_range(&self, version: u64) -> (Vec<u8>, Vec<u8>) {
    (
      set_data_start(self.tenant_id, self.db_id, version),
      set_data_end(self.tenant_id, self.db_id, version),
    )
  }

  /// Reads the membership rows of a batch of members.
  pub(crate) async fn set_member_row_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    member_li: &[Vec<u8>],
  ) -> Result<Vec<bool>> {
    let key_li: Vec<Vec<u8>> = member_li
      .iter()
      .map(|member| self.set_data_key_of(version, member))
      .collect();
    let value_li = self.view_get_li(view, key_li).await?;
    Ok(value_li.iter().map(Option::is_some).collect())
  }

  /// Reads every member of one inline or external set.
  pub(crate) async fn set_member_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<Vec<Vec<u8>>> {
    if set_is_inline(meta) {
      return set_inline_decode(&meta.ext_header);
    }
    let (start, end) = self.set_data_range(meta.version);
    let prefix = start.clone();
    let mut cursor = start;
    let mut out = Vec::new();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, SET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (key, _) in pair_li {
        let member = key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::CorruptSet)?
          .to_vec();
        cursor = key;
        cursor.push(0);
        out.push(member);
      }
      if page_len < SET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Whether one set contains one member.
  pub(crate) async fn set_contains_member(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    member: &[u8],
  ) -> Result<bool> {
    if set_is_inline(meta) {
      let live = set_inline_decode(&meta.ext_header)?;
      return Ok(live.iter().any(|item| item.as_slice() == member));
    }
    let row = self
      .set_member_row_li(view, meta.version, &[member.to_vec()])
      .await?;
    Ok(row.first().copied().unwrap_or(false))
  }

  /// Membership of a batch of members inside one set.
  pub(crate) async fn set_contains_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    member_li: &[Vec<u8>],
  ) -> Result<Vec<bool>> {
    if set_is_inline(meta) {
      let live = set_inline_decode(&meta.ext_header)?;
      let set: HashSet<Vec<u8>> = live.into_iter().collect();
      return Ok(
        member_li
          .iter()
          .map(|member| set.contains(member))
          .collect(),
      );
    }
    self.set_member_row_li(view, meta.version, member_li).await
  }

  /// Cardinality of one live set.
  pub(crate) async fn set_card_view(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<u64> {
    if set_is_inline(meta) {
      let live = set_inline_decode(&meta.ext_header)?;
      return u64::try_from(live.len()).map_err(|_| Error::TooLarge);
    }
    self.set_counter_total(view, meta.version).await
  }

  /// Reads all 64 cardinality counter shards.
  pub(crate) async fn set_counter_value_li(
    &self,
    view: &View<'_, B>,
    version: u64,
  ) -> Result<Vec<u64>> {
    let key_li: Vec<Vec<u8>> = (0..SHARD_CNT)
      .map(|slot| counter_slot_key(self.tenant_id, self.db_id, version, slot as u8))
      .collect();
    let value_li = self.view_get_li(view, key_li).await?;
    let mut out = Vec::with_capacity(SHARD_CNT);
    for raw in value_li {
      out.push(match raw {
        Some(raw) => set_counter_decode(&raw)?,
        None => 0,
      });
    }
    Ok(out)
  }

  /// Sums all 64 cardinality counter shards.
  pub(crate) async fn set_counter_total(&self, view: &View<'_, B>, version: u64) -> Result<u64> {
    let value_li = self.set_counter_value_li(view, version).await?;
    Ok(value_li.into_iter().fold(0_u64, u64::saturating_add))
  }

  /// Applies cardinality deltas and drops the container when nothing is left.
  ///
  /// All 64 shard values are read once: the same batch yields the current total
  /// for the empty-container decision and the base values the touched deltas
  /// are applied to, so no second read is issued.
  pub(crate) async fn set_counter_update(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    delta_by_slot: &HashMap<u8, i64>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    if delta_by_slot.is_empty() {
      return Ok(0);
    }
    let value_li = self.set_counter_value_li(view, meta.version).await?;
    let total = value_li
      .iter()
      .fold(0_u64, |sum, value| sum.saturating_add(*value));
    let delta_sum: i128 = delta_by_slot
      .values()
      .fold(0_i128, |sum, delta| sum.saturating_add(i128::from(*delta)));
    if i128::from(total).saturating_add(delta_sum) <= 0 {
      self.push_drop(key, meta, mutation_li)?;
      return Ok(0);
    }
    let mut next_total = total;
    for (slot, delta) in delta_by_slot {
      let cur = value_li.get(usize::from(*slot)).copied().unwrap_or(0);
      let next = set_counter_shift(cur, *delta);
      next_total = next_total.saturating_sub(cur).saturating_add(next);
      let key = counter_slot_key(self.tenant_id, self.db_id, meta.version, *slot);
      mutation_li.push(MutationEntry::put(&key, &next.to_be_bytes()));
    }
    Ok(next_total)
  }

  /// Rewrites all 64 cardinality counters from one member list.
  pub(crate) fn set_counter_rewrite(
    &self,
    version: u64,
    member_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    if member_li.is_empty() {
      return;
    }
    let mut cnt = [0_u64; SHARD_CNT];
    for member in member_li {
      let slot = usize::from(counter_shard_of(member));
      cnt[slot] = cnt[slot].saturating_add(1);
    }
    for (slot, value) in cnt.iter().enumerate() {
      let key = counter_slot_key(self.tenant_id, self.db_id, version, slot as u8);
      mutation_li.push(MutationEntry::put(&key, &value.to_be_bytes()));
    }
  }

  /// Stores a complete set body over any previous container.
  ///
  /// A small body stays inline in the metadata row. Any body that no longer
  /// fits, and every rewrite of an already external set, allocates a fresh
  /// version and rewrites every member as an external row. An external set
  /// never demotes back to inline. A destination of another type is replaced:
  /// its metadata row is deleted and its external rows are queued for GC.
  pub(crate) async fn set_store(
    &self,
    key: &[u8],
    old: Option<&ValkeyMeta>,
    mut member_li: Vec<Vec<u8>>,
    expire_at_ms: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    set_sort_unique(&mut member_li);
    if member_li.is_empty() {
      if let Some(meta) = old {
        self.push_drop(key, meta, mutation_li)?;
      }
      return Ok(());
    }
    let inline = set_inline_fits(&member_li);
    let keep_external =
      old.is_some_and(|meta| meta.kind == ValkeyType::Set && !set_is_inline(meta));
    if inline && !keep_external {
      if let Some(meta) = old.filter(|meta| meta.kind == ValkeyType::Set && set_is_inline(meta)) {
        let mut next = meta.clone();
        next.expire_at_ms = expire_at_ms;
        next.encoding = SET_ENC_INLINE;
        next.len_mode = 0;
        next.exact_len = i64::try_from(member_li.len()).map_err(|_| Error::TooLarge)?;
        next.ext_header = set_inline_encode(&member_li)?;
        return self.push_meta(key, &next, mutation_li);
      }
      let version = self.set_next_version(old).await?;
      let mut meta = ValkeyMeta::new(ValkeyType::Set, version);
      meta.expire_at_ms = expire_at_ms;
      meta.exact_len = i64::try_from(member_li.len()).map_err(|_| Error::TooLarge)?;
      meta.ext_header = set_inline_encode(&member_li)?;
      self.push_meta(key, &meta, mutation_li)?;
      if let Some(old) = old {
        self.push_gc(old, mutation_li)?;
      }
      return Ok(());
    }
    self
      .set_write_external(key, old, &member_li, expire_at_ms, mutation_li)
      .await
  }

  /// Writes one external set version with its sampling index and counters.
  async fn set_write_external(
    &self,
    key: &[u8],
    old: Option<&ValkeyMeta>,
    member_li: &[Vec<u8>],
    expire_at_ms: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let version = self.set_next_version(old).await?;
    for member in member_li {
      let data_key = self.set_data_key_of(version, member);
      mutation_li.push(MutationEntry::put(&data_key, &[]));
      let index_key = self.set_index_key_of_member(version, member);
      mutation_li.push(MutationEntry::put(&index_key, member));
    }
    self.set_counter_rewrite(version, member_li, mutation_li);
    let meta = ValkeyMeta {
      kind: ValkeyType::Set,
      version,
      expire_at_ms,
      encoding: SET_ENC_EXTERNAL,
      len_mode: SET_LEN_MODE_SHARDED,
      exact_len: -1,
      ext_header: Vec::new(),
    };
    self.push_meta(key, &meta, mutation_li)?;
    if let Some(old) = old {
      self.push_gc(old, mutation_li)?;
    }
    Ok(())
  }

  /// Allocates one container version newer than the replaced metadata.
  async fn set_next_version(&self, old: Option<&ValkeyMeta>) -> Result<u64> {
    let version = self.backend.tso().await?;
    if version == 0 || old.is_some_and(|meta| version <= meta.version) {
      return Err(Error::VersionReuse);
    }
    Ok(version)
  }
}

fn set_counter_decode(raw: &[u8]) -> Result<u64> {
  let arr: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptSet)?;
  Ok(u64::from_be_bytes(arr))
}

fn set_read_u16(raw: &[u8], idx: &mut usize) -> Result<u16> {
  let end = idx.checked_add(2).ok_or(Error::CorruptSet)?;
  let bytes = raw.get(*idx..end).ok_or(Error::CorruptSet)?;
  *idx = end;
  let arr: [u8; 2] = bytes.try_into().map_err(|_| Error::CorruptSet)?;
  Ok(u16::from_be_bytes(arr))
}

fn set_take<'a>(raw: &'a [u8], idx: &mut usize, len: usize) -> Result<&'a [u8]> {
  let end = idx.checked_add(len).ok_or(Error::CorruptSet)?;
  let bytes = raw.get(*idx..end).ok_or(Error::CorruptSet)?;
  *idx = end;
  Ok(bytes)
}

//! Sharded GIN posting lists over TiKV-compatible index keys.
//!
//! Online writes touch only append-shaped delta keys
//! `t{phys}_i{idx}{scope}{lexeme}\x01{doc_id}`, whose value is `+1` for a live
//! document and `-1` for a tombstone. Two writers that index different rows
//! therefore never contend on one compressed posting-list key.
//!
//! A background compactor folds deltas into `0x00 || u48_be(chunk)` shards,
//! each a `roaring::RoaringBitmap` holding at most `2^16` document offsets. A
//! shard is a few KiB, far below the 1.5 MiB TiKV Raft entry ceiling. Queries
//! stream whole 32-bit chunks: the roaring container kernels perform the
//! intersections and unions, and exact `<->` phrase or `ts_rank` verification
//! runs on the stored `tsvector` row only for the surviving candidates.

use core::{
  ops::{BitOrAssign, Bound},
  str::from_utf8,
};
use std::collections::BTreeMap;

use anydb_base::{IndexId, KeyRange, ScopeId, strinc};
use anydb_index::Handle;
use roaring::RoaringBitmap;

use crate::{
  KvPair,
  error::{Error, Result},
  fts::{TsConfig, TsQuery, TsVector},
};

/// Number of low document-id bits owned by one compressed shard.
pub const CHUNK_BITS: u8 = 16;
/// Documents addressable by one compressed shard.
pub const CHUNK_DOC_CNT: u64 = 1 << CHUNK_BITS;
/// Mask selecting the shard-local offset of a document id.
pub const CHUNK_MASK: u64 = CHUNK_DOC_CNT - 1;

/// Tag of one compressed posting-list shard.
const CHUNK_TAG: u8 = 0x00;
/// Separator between a lexeme and its document id in a delta key.
const DELTA_SEP: u8 = 0x01;
/// Tag of one document row.
const DOC_TAG: u8 = 0x02;
/// Tag of one handle-to-document row.
const HANDLE_TAG: u8 = 0x03;
/// Tag of the reserved document-id watermark row.
const META_TAG: u8 = 0x05;
/// Flag stored in bit 31 of the doc header when the handle is a common handle.
const DOC_COMMON_BIT: u32 = 1 << 31;
/// Document identifiers reserved by one watermark write.
const DOC_WINDOW: u64 = 4_096;
/// Delta value of a live document.
const DELTA_LIVE: i8 = 1;
/// Delta value of a tombstone.
const DELTA_DEAD: i8 = -1;

/// Physical identity and tokenizer of one GIN index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GinConfig {
  /// Physical table identifier shared by Mode B tables and Mode A templates.
  pub phys_table_id: i64,
  /// Index identifier.
  pub index_id: IndexId,
  /// Optional Mode A scope, embedded as `[0x04, u64_be]`.
  pub scope_id: Option<ScopeId>,
  /// Tokenizer configuration applied by [`ShardedGin::insert`].
  pub tokenizer: TsConfig,
}

impl GinConfig {
  /// Builds one configuration.
  #[inline]
  pub const fn new(phys_table_id: i64, index_id: IndexId, scope_id: Option<ScopeId>) -> Self {
    Self {
      phys_table_id,
      index_id,
      scope_id,
      tokenizer: TsConfig::Simple,
    }
  }

  /// Selects the tokenizer configuration.
  #[inline]
  pub const fn with_tokenizer(mut self, tokenizer: TsConfig) -> Self {
    self.tokenizer = tokenizer;
    self
  }

  /// Whether this index answers `to_tsvector(vector_cfg, text) @@ query`
  /// exactly, so the executor can drop that predicate as a residual.
  #[inline]
  pub const fn covers_vector_cfg(&self, vector_cfg: TsConfig) -> bool {
    self.tokenizer.covers_vector(vector_cfg)
  }
}

/// Half-open byte interval scanned by one compaction pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanSpan {
  /// Inclusive lower bound.
  pub begin: Vec<u8>,
  /// Exclusive upper bound.
  pub end: Vec<u8>,
}

/// Byte-key space of one GIN index.
#[derive(Debug, Clone)]
pub struct GinKeySpace {
  cfg: GinConfig,
  prefix: Vec<u8>,
}

impl GinKeySpace {
  /// Builds the shared `t{phys}_i{index}{scope}` prefix.
  pub fn new(cfg: GinConfig) -> Result<Self> {
    let prefix = anydb_index::index_prefix(cfg.phys_table_id, cfg.index_id, cfg.scope_id)?;
    Ok(Self { cfg, prefix })
  }

  /// Physical identity of the key space.
  #[inline]
  pub const fn config(&self) -> GinConfig {
    self.cfg
  }

  /// Shared index prefix.
  #[inline]
  pub fn prefix(&self) -> &[u8] {
    &self.prefix
  }

  /// Delta key `prefix || lexeme || 0x01 || u64_be(doc_id)`.
  pub fn delta_key(&self, lexeme: &str, doc_id: u64) -> Vec<u8> {
    let mut out = self.delta_prefix(lexeme);
    out.extend_from_slice(&doc_id.to_be_bytes());
    out
  }

  /// Prefix covering every delta of one lexeme.
  pub fn delta_prefix(&self, lexeme: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(self.prefix.len() + lexeme.len() + 1);
    out.extend_from_slice(&self.prefix);
    out.extend_from_slice(lexeme.as_bytes());
    out.push(DELTA_SEP);
    out
  }

  /// Chunk key `prefix || 0x00 || lexeme || 0x01 || u48_be(chunk)`.
  pub fn chunk_key(&self, lexeme: &str, chunk: u64) -> Vec<u8> {
    let mut out = self.chunk_lexeme_prefix(lexeme);
    push_u48(&mut out, chunk);
    out
  }

  /// Prefix covering every compressed shard of one lexeme.
  pub fn chunk_lexeme_prefix(&self, lexeme: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(self.prefix.len() + lexeme.len() + 2);
    out.extend_from_slice(&self.prefix);
    out.push(CHUNK_TAG);
    out.extend_from_slice(lexeme.as_bytes());
    out.push(DELTA_SEP);
    out
  }

  /// Prefix covering every compressed shard whose lexeme starts with `prefix`.
  pub fn chunk_prefix_scan(&self, prefix: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(self.prefix.len() + 1 + prefix.len());
    out.extend_from_slice(&self.prefix);
    out.push(CHUNK_TAG);
    out.extend_from_slice(prefix.as_bytes());
    out
  }

  /// Prefix covering every compressed shard.
  pub fn chunk_prefix(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(self.prefix.len() + 1);
    out.extend_from_slice(&self.prefix);
    out.push(CHUNK_TAG);
    out
  }

  /// Scans only the delta-key ranges, skipping control-tagged rows.
  ///
  /// A lexeme starts with an ASCII alphanumeric byte or a UTF-8 byte at or
  /// above `0x80`; document, handle, chunk and watermark rows start below `0x30`.
  /// Compaction therefore never materializes those rows.
  pub fn delta_scan_range_li(&self) -> [ScanSpan; 2] {
    let mut a_begin = self.prefix.clone();
    a_begin.push(b'0');
    let mut a_end = self.prefix.clone();
    a_end.push(b'{');
    let mut h_begin = self.prefix.clone();
    h_begin.push(0x80);
    let h_end = strinc(&self.prefix).unwrap_or_default();
    [
      ScanSpan {
        begin: a_begin,
        end: a_end,
      },
      ScanSpan {
        begin: h_begin,
        end: h_end,
      },
    ]
  }

  /// Parses a chunk key back into its lexeme and shard id.
  pub fn parse_chunk_key(&self, key: &[u8]) -> Option<(Box<str>, u64)> {
    let raw = key.strip_prefix(self.prefix.as_slice())?;
    let (tag, rest) = raw.split_first()?;
    if *tag != CHUNK_TAG {
      return None;
    }
    let (lexeme, suffix) = split_lexeme_suffix(rest, 6)?;
    let chunk = read_u48(suffix)?;
    Some((lexeme, chunk))
  }

  /// Document row key `prefix || 0x02 || u64_be(doc_id)`.
  pub fn doc_key(&self, doc_id: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(self.prefix.len() + 9);
    out.extend_from_slice(&self.prefix);
    out.push(DOC_TAG);
    out.extend_from_slice(&doc_id.to_be_bytes());
    out
  }

  /// Prefix covering every document row.
  pub fn doc_prefix(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(self.prefix.len() + 1);
    out.extend_from_slice(&self.prefix);
    out.push(DOC_TAG);
    out
  }

  /// Handle row key `prefix || 0x03 || common || handle`.
  pub fn handle_key(&self, handle: &Handle) -> Vec<u8> {
    let raw = handle.encode_handle();
    let mut out = Vec::with_capacity(self.prefix.len() + 2 + raw.len());
    out.extend_from_slice(&self.prefix);
    out.push(HANDLE_TAG);
    out.push(u8::from(handle.is_common()));
    out.extend_from_slice(&raw);
    out
  }

  /// Watermark row key `prefix || 0x05`.
  pub fn meta_key(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(self.prefix.len() + 1);
    out.extend_from_slice(&self.prefix);
    out.push(META_TAG);
    out
  }

  /// Parses a delta key back into its lexeme and document id.
  pub fn parse_delta(&self, key: &[u8]) -> Option<(Box<str>, u64)> {
    let raw = key.strip_prefix(self.prefix.as_slice())?;
    let first = *raw.first()?;
    if first < 0x20 || first == 0x7f {
      return None;
    }
    let (lexeme, suffix) = split_lexeme_suffix(raw, 8)?;
    let doc_id = read_u64(suffix)?;
    Some((lexeme, doc_id))
  }

  /// Parses a document row key back into its document id.
  pub fn parse_doc(&self, key: &[u8]) -> Option<u64> {
    let raw = key.strip_prefix(self.prefix.as_slice())?;
    let (tag, rest) = raw.split_first()?;
    if *tag != DOC_TAG || rest.len() != 8 {
      return None;
    }
    read_u64(rest)
  }
}

type LexemeSuffix<'a> = (Box<str>, &'a [u8]);

fn split_lexeme_suffix(raw: &[u8], suffix_len: usize) -> Option<LexemeSuffix<'_>> {
  let separator = raw.len().checked_sub(suffix_len + 1)?;
  if raw.get(separator) != Some(&DELTA_SEP) {
    return None;
  }
  let lexeme = raw.get(..separator)?;
  if !is_valid_lexeme_bytes(lexeme) {
    return None;
  }
  let suffix = raw.get(separator + 1..)?;
  from_utf8(lexeme).ok().map(|text| (text.into(), suffix))
}

/// Appends one 48-bit big-endian shard identifier.
#[inline]
fn push_u48(out: &mut Vec<u8>, value: u64) {
  let raw = value.to_be_bytes();
  out.extend_from_slice(raw.get(2..8).unwrap_or(&raw));
}

/// Reads one 48-bit big-endian shard identifier.
#[inline]
fn read_u48(raw: &[u8]) -> Option<u64> {
  let mut buf = [0_u8; 8];
  buf.get_mut(2..)?.copy_from_slice(raw.get(..6)?);
  Some(u64::from_be_bytes(buf))
}

/// Reads one big-endian `u64`.
#[inline]
fn read_u64(raw: &[u8]) -> Option<u64> {
  raw.get(..8)?.try_into().ok().map(u64::from_be_bytes)
}

/// Whether the first byte of a lexeme falls inside `delta_scan_range_li`.
#[inline]
fn is_lexeme_first_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte >= 0x80
}

/// Whether subsequent bytes of a normalized lexeme are safe index key bytes.
#[inline]
fn is_lexeme_inner_byte(byte: u8) -> bool {
  is_lexeme_first_byte(byte)
    || matches!(byte, b'-' | b'_' | b'\'' | b'.' | b',' | b'+' | b'/' | b':')
}

/// Whether raw key bytes form a valid indexed lexeme.
#[inline]
fn is_valid_lexeme_bytes(raw: &[u8]) -> bool {
  let Some((&first, rest)) = raw.split_first() else {
    return false;
  };
  is_lexeme_first_byte(first) && rest.iter().copied().all(is_lexeme_inner_byte)
}

/// Whether `text` can be represented in a delta or chunk key.
#[inline]
fn is_valid_lexeme(text: &str) -> bool {
  is_valid_lexeme_bytes(text.as_bytes())
}

/// Synchronous single-core access to the posting-list keyspace.
///
/// The engine uses one store per owned core, so no lock or atomic is needed:
/// a transaction adapter buffers [`Self::put`] and applies scans at its
/// snapshot. This crate ships [`MemGinStore`] for embedded and test use.
pub trait GinStore {
  /// Reads one key.
  fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>>;

  /// Reads multiple keys in order.
  fn batch_get(&mut self, key_li: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
    let mut out = Vec::with_capacity(key_li.len());
    for key in key_li {
      out.push(self.get(key)?);
    }
    Ok(out)
  }

  /// Stores one key, overwriting any previous value.
  fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()>;

  /// Removes one key.
  fn delete(&mut self, key: &[u8]) -> Result<()>;

  /// Scans the half-open range `[begin, end)`; an empty `end` is unbounded.
  fn scan(&mut self, begin: &[u8], end: &[u8]) -> Result<Vec<KvPair>>;
}

/// Ordered in-memory [`GinStore`] used by tests and embedded deployments.
#[derive(Debug, Default, Clone)]
pub struct MemGinStore {
  /// Keyed rows.
  map: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl MemGinStore {
  /// Creates an empty store.
  #[inline]
  pub fn new() -> Self {
    Self {
      map: BTreeMap::new(),
    }
  }

  /// Number of stored rows.
  #[inline]
  pub fn len(&self) -> usize {
    self.map.len()
  }

  /// Whether no row is stored.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.map.is_empty()
  }

  /// Scans every key starting with `prefix`.
  pub fn scan_prefix(&self, prefix: &[u8]) -> Vec<KvPair> {
    let end = strinc(prefix).unwrap_or_default();
    self
      .map
      .range::<[u8], _>((Bound::Included(prefix), Bound::Excluded(end.as_slice())))
      .map(|(key, value)| (key.clone(), value.clone()))
      .collect()
  }
}

impl GinStore for MemGinStore {
  fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    Ok(self.map.get(key).cloned())
  }

  fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
    self.map.insert(key.to_vec(), value.to_vec());
    Ok(())
  }

  fn delete(&mut self, key: &[u8]) -> Result<()> {
    self.map.remove(key);
    Ok(())
  }

  fn scan(&mut self, begin: &[u8], end: &[u8]) -> Result<Vec<KvPair>> {
    let range = if end.is_empty() {
      self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Unbounded))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
    } else {
      self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Excluded(end)))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
    };
    Ok(range)
  }
}

/// Set of document identifiers grouped by compressed shard.
///
/// Each entry is one 32-bit roaring chunk, so intersections and unions stream
/// chunk by chunk without materializing a global `u64` bitmap.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DocSet {
  /// Shard id to its 16-bit document offsets.
  chunk_li: BTreeMap<u64, RoaringBitmap>,
}

impl DocSet {
  /// Creates an empty set.
  #[inline]
  pub fn new() -> Self {
    Self {
      chunk_li: BTreeMap::new(),
    }
  }

  /// Inserts one document id.
  pub fn insert(&mut self, doc_id: u64) {
    self
      .chunk_li
      .entry(doc_id >> CHUNK_BITS)
      .or_default()
      .insert((doc_id & CHUNK_MASK) as u32);
  }

  /// Removes one document id.
  pub fn remove(&mut self, doc_id: u64) -> bool {
    let chunk = doc_id >> CHUNK_BITS;
    let Some(bitmap) = self.chunk_li.get_mut(&chunk) else {
      return false;
    };
    let removed = bitmap.remove((doc_id & CHUNK_MASK) as u32);
    if bitmap.is_empty() {
      self.chunk_li.remove(&chunk);
    }
    removed
  }

  /// Whether the set contains `doc_id`.
  pub fn contains(&self, doc_id: u64) -> bool {
    self
      .chunk_li
      .get(&(doc_id >> CHUNK_BITS))
      .is_some_and(|bitmap| bitmap.contains((doc_id & CHUNK_MASK) as u32))
  }

  /// Number of documents.
  pub fn len(&self) -> u64 {
    self.chunk_li.values().map(RoaringBitmap::len).sum()
  }

  /// Number of populated 32-bit chunks.
  #[inline]
  pub fn chunk_cnt(&self) -> usize {
    self.chunk_li.len()
  }

  /// Whether the set is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.chunk_li.is_empty()
  }

  /// Iterates document ids in ascending order.
  pub fn iter(&self) -> impl Iterator<Item = u64> + '_ {
    self.chunk_li.iter().flat_map(|(chunk, bitmap)| {
      bitmap
        .iter()
        .map(move |offset| (chunk << CHUNK_BITS) | u64::from(offset))
    })
  }

  /// Intersects `self` with `other` in place, chunk by chunk.
  pub fn and_assign(&mut self, other: &Self) {
    self
      .chunk_li
      .retain(|chunk, bitmap| match other.chunk_li.get(chunk) {
        Some(other_bitmap) => {
          *bitmap &= other_bitmap;
          !bitmap.is_empty()
        }
        None => false,
      });
  }

  /// Unions `other` into `self` in place, chunk by chunk.
  pub fn or_assign(&mut self, other: &Self) {
    for (chunk, bitmap) in &other.chunk_li {
      self
        .chunk_li
        .entry(*chunk)
        .or_default()
        .bitor_assign(bitmap);
    }
  }

  /// Removes every element of `other` from `self`.
  pub fn difference_assign(&mut self, other: &Self) {
    self
      .chunk_li
      .retain(|chunk, bitmap| match other.chunk_li.get(chunk) {
        Some(other_bitmap) => {
          *bitmap -= other_bitmap;
          !bitmap.is_empty()
        }
        None => true,
      });
  }

  /// Builds the universe `0..=max_doc_id`.
  pub fn universe(max_doc_id: u64) -> Self {
    let mut out = Self::new();
    for chunk in 0..=(max_doc_id >> CHUNK_BITS) {
      let last = if chunk == (max_doc_id >> CHUNK_BITS) {
        (max_doc_id & CHUNK_MASK) as u32
      } else {
        CHUNK_MASK as u32
      };
      let mut bitmap = RoaringBitmap::new();
      bitmap.insert_range(0..=last);
      if !bitmap.is_empty() {
        out.chunk_li.insert(chunk, bitmap);
      }
    }
    out
  }
}

/// One pending delta scanned from the store.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DeltaRecord {
  /// Normalized lexeme.
  lexeme: Box<str>,
  /// Document identifier.
  doc_id: u64,
  /// `+1` for a live document, `-1` for a tombstone.
  op: i8,
}

/// Statistics of one compaction pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompactReport {
  /// Delta keys merged.
  pub delta_cnt: usize,
  /// Compressed shards written.
  pub chunk_write_cnt: usize,
  /// Compressed shards removed because they became empty.
  pub chunk_delete_cnt: usize,
}

/// Monotonic document allocator and sharded posting-list operator.
pub struct ShardedGin {
  /// Index key space.
  key: GinKeySpace,
  /// Tokenizer applied by [`Self::insert`].
  tokenizer: TsConfig,
  /// Next monotonic document id.
  next_doc_id: u64,
  /// Exclusive ceiling reserved by the persisted watermark row.
  reserved_doc_id: u64,
}

impl ShardedGin {
  /// Creates an empty index that has not loaded existing document rows.
  pub fn new(cfg: GinConfig) -> Result<Self> {
    Ok(Self {
      key: GinKeySpace::new(cfg)?,
      tokenizer: cfg.tokenizer,
      next_doc_id: 0,
      reserved_doc_id: 0,
    })
  }

  /// Opens an index and continues the monotonic document id sequence.
  pub fn open(store: &mut impl GinStore, cfg: GinConfig) -> Result<Self> {
    let mut out = Self::new(cfg)?;
    out.load(store)?;
    Ok(out)
  }

  /// Recomputes the next document id from the stored document rows.
  ///
  /// The identifier is monotonic per index and never persisted in one hot
  /// counter row: a single core owns the index, and a restart derives the
  /// watermark from the document keys it already wrote.
  pub fn load(&mut self, store: &mut impl GinStore) -> Result<()> {
    let begin = self.key.doc_prefix();
    let end = strinc(&begin).unwrap_or_default();
    let mut max_doc = None;
    for (key, _) in store.scan(&begin, &end)? {
      if let Some(doc_id) = self.key.parse_doc(&key) {
        max_doc = Some(max_doc.map_or(doc_id, |seen: u64| seen.max(doc_id)));
      }
    }
    let persisted = store
      .get(&self.key.meta_key())?
      .and_then(|raw| read_u64(&raw))
      .unwrap_or(0);
    let next = max_doc.map_or(0, |doc_id| doc_id.saturating_add(1));
    self.next_doc_id = next.max(persisted);
    self.reserved_doc_id = self.next_doc_id;
    Ok(())
  }

  /// Reserves the next document-id window in one watermark row.
  fn reserve_doc_window(&mut self, store: &mut impl GinStore) -> Result<()> {
    let reserved = self
      .next_doc_id
      .checked_add(DOC_WINDOW)
      .ok_or(Error::CorruptRow("document id exhausted"))?;
    store.put(&self.key.meta_key(), &encode_reserved(reserved))?;
    self.reserved_doc_id = reserved;
    Ok(())
  }

  /// Allocates one monotonic document id, persisting each new window first.
  fn allocate_doc_id(&mut self, store: &mut impl GinStore) -> Result<u64> {
    if self.next_doc_id >= self.reserved_doc_id {
      self.reserve_doc_window(store)?;
    }
    let doc_id = self.next_doc_id;
    self.next_doc_id = doc_id
      .checked_add(1)
      .ok_or(Error::CorruptRow("document id exhausted"))?;
    Ok(doc_id)
  }

  /// Index metadata.
  #[inline]
  pub fn config(&self) -> GinConfig {
    self.key.config()
  }

  /// Next monotonic document id.
  #[inline]
  pub const fn next_doc_id(&self) -> u64 {
    self.next_doc_id
  }

  /// Indexes `text` for `handle`, replacing any previous document of that handle.
  pub fn insert(&mut self, store: &mut impl GinStore, handle: &Handle, text: &str) -> Result<u64> {
    let vector = TsVector::from_text(text, self.tokenizer);
    self.insert_vector(store, handle, &vector)
  }

  /// Indexes a pre-tokenized vector for `handle`.
  pub fn insert_vector(
    &mut self,
    store: &mut impl GinStore,
    handle: &Handle,
    vector: &TsVector,
  ) -> Result<u64> {
    for lexeme in vector.lexeme_li() {
      if !is_valid_lexeme(&lexeme.text) {
        return Err(Error::CorruptRow("lexeme is not indexable"));
      }
    }
    let handle_key = self.key.handle_key(handle);
    if let Some(old_raw) = store.get(&handle_key)? {
      let old_doc = read_u64(&old_raw).ok_or(Error::CorruptRow("handle row"))?;
      self.tombstone_doc(store, old_doc)?;
    }
    let doc_id = self.allocate_doc_id(store)?;
    store.put(&self.key.doc_key(doc_id), &encode_doc(handle, vector)?)?;
    store.put(&handle_key, &doc_id.to_be_bytes())?;
    for lexeme in vector.lexeme_li() {
      store.put(
        &self.key.delta_key(&lexeme.text, doc_id),
        &[DELTA_LIVE as u8],
      )?;
    }
    Ok(doc_id)
  }

  /// Removes the document indexed for `handle`.
  pub fn delete(&mut self, store: &mut impl GinStore, handle: &Handle) -> Result<Option<u64>> {
    let handle_key = self.key.handle_key(handle);
    let Some(raw) = store.get(&handle_key)? else {
      return Ok(None);
    };
    let doc_id = read_u64(&raw).ok_or(Error::CorruptRow("handle row"))?;
    store.delete(&handle_key)?;
    self.tombstone_doc(store, doc_id)?;
    Ok(Some(doc_id))
  }

  /// Stages tombstones for every lexeme of one document.
  fn tombstone_doc(&mut self, store: &mut impl GinStore, doc_id: u64) -> Result<()> {
    let doc_key = self.key.doc_key(doc_id);
    let Some(raw) = store.get(&doc_key)? else {
      return Ok(());
    };
    let (_, vector) = decode_doc(&raw)?;
    for lexeme in vector.lexeme_li() {
      store.put(
        &self.key.delta_key(&lexeme.text, doc_id),
        &[DELTA_DEAD as u8],
      )?;
    }
    store.delete(&doc_key)?;
    Ok(())
  }

  /// Reads the stored vector of one document.
  pub fn doc_vector(&self, store: &mut impl GinStore, doc_id: u64) -> Result<Option<TsVector>> {
    let Some(raw) = store.get(&self.key.doc_key(doc_id))? else {
      return Ok(None);
    };
    let (_, vector) = decode_doc(&raw)?;
    Ok(Some(vector))
  }

  /// Merges every pending delta into compressed shards.
  ///
  /// A pass reads one snapshot of the delta keys, applies their `+1`/`-1`
  /// values to the matching shard, writes the shard, and finally deletes
  /// exactly the delta keys it consumed.
  pub fn compact(&mut self, store: &mut impl GinStore) -> Result<CompactReport> {
    let mut pair_li = Vec::new();
    for span in self.key.delta_scan_range_li() {
      pair_li.extend(store.scan(&span.begin, &span.end)?);
    }
    let mut record_li = Vec::with_capacity(pair_li.len());
    let mut key_li = Vec::with_capacity(pair_li.len() / 2);
    for (key, value) in pair_li {
      let Some((lexeme, doc_id)) = self.key.parse_delta(&key) else {
        continue;
      };
      let Some(&raw) = value.first() else {
        return Err(Error::CorruptRow("empty delta value"));
      };
      let op = raw as i8;
      if op != DELTA_LIVE && op != DELTA_DEAD {
        return Err(Error::CorruptRow("unknown delta operation"));
      }
      record_li.push(DeltaRecord { lexeme, doc_id, op });
      key_li.push(key);
    }
    record_li.sort_unstable_by(|left, right| {
      (left.lexeme.as_ref(), left.doc_id).cmp(&(right.lexeme.as_ref(), right.doc_id))
    });
    let mut report = CompactReport {
      delta_cnt: key_li.len(),
      ..CompactReport::default()
    };
    let mut start = 0;
    while start < record_li.len() {
      let lexeme = record_li[start].lexeme.clone();
      let chunk = record_li[start].doc_id >> CHUNK_BITS;
      let mut end_index = start + 1;
      while end_index < record_li.len()
        && record_li[end_index].lexeme == lexeme
        && record_li[end_index].doc_id >> CHUNK_BITS == chunk
      {
        end_index += 1;
      }
      let chunk_key = self.key.chunk_key(&lexeme, chunk);
      let (mut bitmap, existed) = match store.get(&chunk_key)? {
        Some(raw) => (RoaringBitmap::deserialize_from(raw.as_slice())?, true),
        None => (RoaringBitmap::new(), false),
      };
      for record in &record_li[start..end_index] {
        let offset = (record.doc_id & CHUNK_MASK) as u32;
        if record.op == DELTA_LIVE {
          bitmap.insert(offset);
        } else {
          bitmap.remove(offset);
        }
      }
      if bitmap.is_empty() {
        if existed {
          store.delete(&chunk_key)?;
          report.chunk_delete_cnt += 1;
        }
      } else {
        let mut raw = Vec::with_capacity(bitmap.serialized_size());
        bitmap.serialize_into(&mut raw)?;
        store.put(&chunk_key, &raw)?;
        report.chunk_write_cnt += 1;
      }
      start = end_index;
    }
    for key in key_li {
      store.delete(&key)?;
    }
    log::debug!(
      delta = report.delta_cnt,
      chunk_write = report.chunk_write_cnt,
      chunk_delete = report.chunk_delete_cnt;
      "gin compaction finished"
    );
    Ok(report)
  }

  /// Posting set of one lexeme: compressed shards overlaid with live deltas.
  pub fn lexeme_doc_set(&mut self, store: &mut impl GinStore, lexeme: &str) -> Result<DocSet> {
    let mut out = DocSet::new();
    let chunk_begin = self.key.chunk_lexeme_prefix(lexeme);
    let chunk_end = strinc(&chunk_begin).unwrap_or_default();
    for (key, value) in store.scan(&chunk_begin, &chunk_end)? {
      let Some((_, chunk)) = self.key.parse_chunk_key(&key) else {
        continue;
      };
      let bitmap = RoaringBitmap::deserialize_from(value.as_slice())?;
      if !bitmap.is_empty() {
        out.chunk_li.insert(chunk, bitmap);
      }
    }
    let begin = self.key.delta_prefix(lexeme);
    let end = strinc(&begin).unwrap_or_default();
    for (key, value) in store.scan(&begin, &end)? {
      let Some((_, doc_id)) = self.key.parse_delta(&key) else {
        continue;
      };
      apply_delta(&mut out, doc_id, &value)?;
    }
    Ok(out)
  }

  /// Posting set of every lexeme starting with `prefix`.
  pub fn prefix_doc_set(&mut self, store: &mut impl GinStore, prefix: &str) -> Result<DocSet> {
    if prefix.is_empty() {
      return Ok(DocSet::new());
    }
    let mut per_lexeme: BTreeMap<Box<str>, DocSet> = BTreeMap::new();

    let chunk_begin = self.key.chunk_prefix_scan(prefix);
    let chunk_end = strinc(&chunk_begin).unwrap_or_default();
    for (key, value) in store.scan(&chunk_begin, &chunk_end)? {
      if let Some((lexeme, chunk)) = self.key.parse_chunk_key(&key)
        && lexeme.starts_with(prefix)
      {
        let bitmap = RoaringBitmap::deserialize_from(value.as_slice())?;
        if !bitmap.is_empty() {
          per_lexeme
            .entry(lexeme)
            .or_default()
            .chunk_li
            .insert(chunk, bitmap);
        }
      }
    }

    let mut delta_begin = Vec::with_capacity(self.key.prefix().len() + prefix.len());
    delta_begin.extend_from_slice(self.key.prefix());
    delta_begin.extend_from_slice(prefix.as_bytes());
    let delta_end = strinc(&delta_begin).unwrap_or_default();
    for (key, value) in store.scan(&delta_begin, &delta_end)? {
      if let Some((lexeme, doc_id)) = self.key.parse_delta(&key)
        && lexeme.starts_with(prefix)
      {
        let set = per_lexeme.entry(lexeme).or_default();
        apply_delta(set, doc_id, &value)?;
      }
    }

    let mut out = DocSet::new();
    for set in per_lexeme.values() {
      out.or_assign(set);
    }
    Ok(out)
  }

  /// Resolves document identifiers back to their stored primary-key [`Handle`]s.
  pub fn resolve_handle_li(
    &self,
    store: &mut impl GinStore,
    doc_id_li: &[u64],
  ) -> Result<Vec<Handle>> {
    if doc_id_li.is_empty() {
      return Ok(Vec::new());
    }
    let key_li: Vec<Vec<u8>> = doc_id_li.iter().map(|&id| self.key.doc_key(id)).collect();
    let raw_li = store.batch_get(&key_li)?;
    let mut handle_li = Vec::with_capacity(raw_li.len());
    for raw in raw_li.into_iter().flatten() {
      handle_li.push(decode_doc_handle(&raw)?);
    }
    Ok(handle_li)
  }

  /// Every live document id of this index.
  pub fn all_doc_set(&mut self, store: &mut impl GinStore) -> Result<DocSet> {
    let begin = self.key.doc_prefix();
    let end = strinc(&begin).unwrap_or_default();
    let mut out = DocSet::new();
    for (key, _) in store.scan(&begin, &end)? {
      if let Some(doc_id) = self.key.parse_doc(&key) {
        out.insert(doc_id);
      }
    }
    Ok(out)
  }

  /// Evaluates the boolean bitmap of `query`.
  fn eval(&mut self, store: &mut impl GinStore, query: &TsQuery) -> Result<DocSet> {
    match query {
      TsQuery::Lexeme(lexeme) => self.lexeme_doc_set(store, lexeme),
      TsQuery::Prefix(prefix) => self.prefix_doc_set(store, prefix),
      TsQuery::Weighted { query, .. } => self.eval(store, query),
      TsQuery::And(item_li) => {
        let mut flat = Vec::new();
        collect_and_terms(item_li, &mut flat);
        // Evaluate selective terms (`Lexeme`) before wide scans (`Prefix`/`Or`/`Not`) so an empty intersection short-circuits before scanning all documents.
        flat.sort_by_key(|item| query_cost_rank(item));
        let mut iter = flat.into_iter();
        let mut out = match iter.next() {
          Some(first) => self.eval(store, first)?,
          None => return Ok(DocSet::new()),
        };
        if out.is_empty() {
          return Ok(out);
        }
        for item in iter {
          let other = self.eval(store, item)?;
          out.and_assign(&other);
          if out.is_empty() {
            break;
          }
        }
        Ok(out)
      }
      TsQuery::Or(item_li) => {
        let mut out = DocSet::new();
        for item in item_li {
          let other = self.eval(store, item)?;
          out.or_assign(&other);
        }
        Ok(out)
      }
      TsQuery::Not(inner) => {
        // `eval` approximates a phrase as plain co-occurrence, so subtracting
        // it would drop documents where the operands occur but not in order,
        // e.g. `!('quick' <-> 'brown')` must still match `"brown quick"`.
        // Return the universe and let `search` verify the exact query.
        if inner.needs_recheck() {
          return self.all_doc_set(store);
        }
        let mut universe = self.all_doc_set(store)?;
        let excluded = self.eval(store, inner)?;
        universe.difference_assign(&excluded);
        Ok(universe)
      }
      TsQuery::Phrase { left, right, .. } => {
        let mut out = self.eval(store, left)?;
        let other = self.eval(store, right)?;
        out.and_assign(&other);
        Ok(out)
      }
    }
  }

  /// Runs one query, verifying exact phrases against stored `tsvector` rows.
  pub fn search(&mut self, store: &mut impl GinStore, query: &TsQuery) -> Result<Vec<u64>> {
    let candidate_set = self.eval(store, query)?;
    let doc_id_li: Vec<u64> = candidate_set.iter().collect();
    if !query.needs_recheck() || doc_id_li.is_empty() {
      return Ok(doc_id_li);
    }
    let key_li: Vec<Vec<u8>> = doc_id_li.iter().map(|&id| self.key.doc_key(id)).collect();
    let raw_li = store.batch_get(&key_li)?;
    let mut out = Vec::with_capacity(doc_id_li.len());
    for (doc_id, raw_opt) in doc_id_li.into_iter().zip(raw_li) {
      let Some(raw) = raw_opt else {
        continue;
      };
      let (_, vector) = decode_doc(&raw)?;
      if query.matches(&vector) {
        out.push(doc_id);
      }
    }
    Ok(out)
  }

  /// Runs one query and returns the matching table primary-key [`Handle`]s.
  pub fn search_handles(
    &mut self,
    store: &mut impl GinStore,
    query: &TsQuery,
  ) -> Result<Vec<Handle>> {
    let candidate_set = self.eval(store, query)?;
    let doc_id_li: Vec<u64> = candidate_set.iter().collect();
    if doc_id_li.is_empty() {
      return Ok(Vec::new());
    }
    let key_li: Vec<Vec<u8>> = doc_id_li.iter().map(|&id| self.key.doc_key(id)).collect();
    let raw_li = store.batch_get(&key_li)?;
    let need_recheck = query.needs_recheck();
    let mut handle_li = Vec::with_capacity(raw_li.len());
    for raw in raw_li.into_iter().flatten() {
      if need_recheck {
        let (handle, vector) = decode_doc(&raw)?;
        if query.matches(&vector) {
          handle_li.push(handle);
        }
      } else {
        handle_li.push(decode_doc_handle(&raw)?);
      }
    }
    Ok(handle_li)
  }

  /// Half-open range of every compressed shard of this index.
  pub fn chunk_range(&self) -> KeyRange {
    KeyRange::prefix_range(&self.key.chunk_prefix())
  }
}

fn apply_delta(out: &mut DocSet, doc_id: u64, value: &[u8]) -> Result<()> {
  let op = value.first().copied().unwrap_or(0) as i8;
  match op {
    DELTA_LIVE => {
      out.insert(doc_id);
    }
    DELTA_DEAD => {
      out.remove(doc_id);
    }
    _ => return Err(Error::CorruptRow("unknown delta operation")),
  }
  Ok(())
}

fn collect_and_terms<'a>(item_li: &'a [TsQuery], out: &mut Vec<&'a TsQuery>) {
  for item in item_li {
    if let TsQuery::And(nested) = item {
      collect_and_terms(nested, out);
    } else {
      out.push(item);
    }
  }
}

fn query_cost_rank(query: &TsQuery) -> u8 {
  match query {
    TsQuery::Lexeme(_) => 0,
    TsQuery::Weighted { query, .. } => query_cost_rank(query),
    TsQuery::Prefix(_) => 1,
    TsQuery::Phrase { .. } => 2,
    TsQuery::Or(_) => 3,
    TsQuery::And(_) => 3,
    TsQuery::Not(_) => 4,
  }
}

/// Encodes one persisted watermark value.
#[inline]
fn encode_reserved(reserved: u64) -> [u8; 8] {
  reserved.to_be_bytes()
}

/// Encodes the document row: common-handle flag + length, handle bytes and vector.
fn encode_doc(handle: &Handle, vector: &TsVector) -> Result<Vec<u8>> {
  let raw = handle.encode_handle();
  let len_u32 = u32::try_from(raw.len())
    .ok()
    .filter(|len| *len < DOC_COMMON_BIT)
    .ok_or(Error::CorruptRow("document handle too long"))?;
  let tag = len_u32
    | if handle.is_common() {
      DOC_COMMON_BIT
    } else {
      0
    };
  let encoded_vector = vector.encode();
  let mut out = Vec::with_capacity(4 + raw.len() + encoded_vector.len());
  out.extend_from_slice(&tag.to_be_bytes());
  out.extend_from_slice(&raw);
  out.extend_from_slice(&encoded_vector);
  Ok(out)
}

fn split_doc_header(raw: &[u8]) -> Result<(Handle, &[u8])> {
  let (tag_raw, tail) = raw
    .split_at_checked(4)
    .ok_or(Error::CorruptRow("document row header"))?;
  let tag = u32::from_be_bytes(
    tag_raw
      .try_into()
      .map_err(|_| Error::CorruptRow("document handle length"))?,
  );
  let is_common = (tag & DOC_COMMON_BIT) != 0;
  let handle_len = (tag & !DOC_COMMON_BIT) as usize;
  let (handle_raw, tail) = tail
    .split_at_checked(handle_len)
    .ok_or(Error::CorruptRow("document handle bytes"))?;
  let handle = if is_common {
    Handle::Common(handle_raw.to_vec())
  } else {
    Handle::from_pk_tuple(handle_raw)
  };
  Ok((handle, tail))
}

/// Decodes only the primary-key [`Handle`] of one document row.
fn decode_doc_handle(raw: &[u8]) -> Result<Handle> {
  split_doc_header(raw).map(|(handle, _)| handle)
}

/// Decodes the primary-key [`Handle`] and vector of one document row.
fn decode_doc(raw: &[u8]) -> Result<(Handle, TsVector)> {
  let (handle, tail) = split_doc_header(raw)?;
  Ok((handle, TsVector::decode(tail)?))
}

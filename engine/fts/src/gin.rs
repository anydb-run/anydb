//! Stateless sharded GIN posting lists over TiKV-compatible index keys.
//!
//! Every key lives under one shared `t{phys}_i{index}{scope}` prefix:
//!
//! - `0x00 || lexeme || 0x01 || u48_be(chunk)`: one compressed shard holding a
//!   `roaring::RoaringBitmap` of at most `2^16` document offsets;
//! - `0x02 || u64_be(doc_id)`: the compact primary-key handle of one document;
//! - `0x03 || common || handle`: the document number of one handle;
//! - `0x04 || lexeme || 0x01 || u64_be(doc_id)`: an append-shaped
//!   `+1`/`-1` delta written by one online indexing operation;
//! - `0x06 || u64_be(doc_id)`: the stored `tsvector`, fetched only for an exact
//!   phrase or rank recheck.
//!
//! Lexemes are escaped byte-wise (`0x00` and `0x01` become two-byte sequences)
//! so every valid UTF-8 `tsvector` lexeme is indexable, the `0x01` separator is
//! unique, and a prefix scan stays strictly inside its own tag range.
//!
//! The engine is stateless: no document-id watermark, no resident posting
//! list, and no reload pass. Document numbers come from the cluster-wide
//! `anydb_autoid` `GinDoc` sequence, and every read or write runs through the
//! asynchronous `!Send` [`GinStore`] bound to the caller's transaction.

use core::{future::Future, ops::BitOrAssign};
use std::collections::{BTreeMap, VecDeque};

use anydb_autoid::{AutoIdKey, AutoIdKind, AutoIdStore, BoundedAutoIdCache};
use anydb_base::{DatabaseId, IndexId, KeyRange, ScopeId, TenantId, TimeoutBudget, strinc};
use anydb_fts_core::{TsConfig, TsQuery, TsVector};
use anydb_index::Handle;
use anydb_store::SqlTxn;
use roaring::RoaringBitmap;

use crate::{
  KvPair,
  error::{Error, Result},
};

/// Number of low document-id bits owned by one compressed shard.
pub const CHUNK_BITS: u8 = 16;
/// Documents addressable by one compressed shard.
pub const CHUNK_DOC_CNT: u64 = 1 << CHUNK_BITS;
/// Mask selecting the shard-local offset of a document id.
pub const CHUNK_MASK: u64 = CHUNK_DOC_CNT - 1;
/// Maximum key pairs fetched by one store scan page.
pub const SCAN_PAGE: u32 = 1_024;

/// Tag of one compressed posting-list shard.
const CHUNK_TAG: u8 = 0x00;
/// Tag of one compact document-to-handle row.
const DOC_HANDLE_TAG: u8 = 0x02;
/// Tag of one handle-to-document row.
const HANDLE_TAG: u8 = 0x03;
/// Tag of one append-shaped posting delta.
const DELTA_TAG: u8 = 0x04;
/// Separator between an escaped lexeme and its fixed-width suffix.
const DELTA_SEP: u8 = 0x01;
/// Exclusive upper tag of the delta range.
const DELTA_END_TAG: u8 = 0x05;
/// Tag of one stored document vector.
const DOC_VECTOR_TAG: u8 = 0x06;
/// Escape marker for a literal `0x00` byte.
const ESCAPE_ZERO: u8 = 0x02;
/// Escape marker for a literal `0x01` byte.
const ESCAPE_ONE: u8 = 0x03;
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
  /// Tokenizer configuration applied by [`ShardedGin::insert_text`].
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

/// Identity of one document-number sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GinDocKey {
  /// Tenant owning the sequence.
  pub tenant_id: TenantId,
  /// Database owning the sequence.
  pub db_id: DatabaseId,
}

impl GinDocKey {
  /// Builds one sequence identity.
  #[inline]
  pub const fn new(tenant_id: TenantId, db_id: DatabaseId) -> Self {
    Self { tenant_id, db_id }
  }
}

/// Document-number context of one write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GinWriteKey {
  /// Owning sequence.
  pub doc: GinDocKey,
  /// Wall-clock millisecond passed to the adaptive allocator.
  pub now_ms: u64,
  /// Statement budget bounding the sequence refill.
  pub budget: TimeoutBudget,
}

impl GinWriteKey {
  /// Builds one write context.
  #[inline]
  pub const fn new(doc: GinDocKey, now_ms: u64, budget: TimeoutBudget) -> Self {
    Self {
      doc,
      now_ms,
      budget,
    }
  }
}

/// Allocates globally unique monotonic GIN document numbers.
///
/// The production implementation is
/// [`anydb_autoid::BoundedAutoIdCache`], which reserves windows with a CAS on
/// the cluster-wide `SYS_AUTOID` row in an independent system transaction.
pub trait GinDocAlloc {
  /// Allocates one document number under `budget`.
  fn next_doc_id(
    &self,
    key: GinDocKey,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u64>>;
}

impl<S: AutoIdStore> GinDocAlloc for BoundedAutoIdCache<S> {
  async fn next_doc_id(&self, key: GinDocKey, now_ms: u64, budget: TimeoutBudget) -> Result<u64> {
    let auto_key = AutoIdKey::system(AutoIdKind::GinDoc, key.tenant_id.get(), key.db_id.get());
    let raw = self
      .alloc_one_budget(auto_key, AutoIdKind::GinDoc, now_ms, budget)
      .await?;
    u64::try_from(raw).map_err(|_| Error::GinDocId(raw))
  }
}

/// Asynchronous single-core access to the posting-list keyspace.
///
/// Every method borrows the owning transaction mutably and the returned future
/// is `!Send`, so a TiKV transaction binds without blocking an `hio` reactor.
pub trait GinStore {
  /// Reads one key.
  fn get(
    &mut self,
    key: &[u8],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<Vec<u8>>>>;

  /// Reads multiple keys in order.
  fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<Option<Vec<u8>>>>>;

  /// Stores one key, overwriting any previous value.
  fn put(
    &mut self,
    key: &[u8],
    value: &[u8],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Removes one key.
  fn delete(&mut self, key: &[u8], budget: TimeoutBudget) -> impl Future<Output = Result<()>>;

  /// Scans at most `limit` pairs of the half-open range `[begin, end)`.
  ///
  /// An empty `end` means unbounded. Pagination keeps one compaction or prefix
  /// query from materializing the whole index.
  fn scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<KvPair>>>;
}

/// One TiKV SQL transaction presented as a [`GinStore`].
pub struct TiKvGinStore<'a> {
  txn: &'a mut SqlTxn,
}

impl<'a> TiKvGinStore<'a> {
  /// Wraps one open transaction.
  #[inline]
  pub fn new(txn: &'a mut SqlTxn) -> Self {
    Self { txn }
  }

  /// Borrows the wrapped transaction.
  #[inline]
  pub fn txn(&self) -> &SqlTxn {
    self.txn
  }
}

impl GinStore for TiKvGinStore<'_> {
  async fn get(&mut self, key: &[u8], _budget: TimeoutBudget) -> Result<Option<Vec<u8>>> {
    self.txn.get(key).await.map_err(Error::from)
  }

  async fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    _budget: TimeoutBudget,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    self.txn.batch_get(key_li).await.map_err(Error::from)
  }

  async fn put(&mut self, key: &[u8], value: &[u8], _budget: TimeoutBudget) -> Result<()> {
    self.txn.put(key, value).map_err(Error::from)
  }

  async fn delete(&mut self, key: &[u8], _budget: TimeoutBudget) -> Result<()> {
    self.txn.delete(key).map_err(Error::from)
  }

  async fn scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    _budget: TimeoutBudget,
  ) -> Result<Vec<KvPair>> {
    self.txn.scan(begin, end, limit).await.map_err(Error::from)
  }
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

  /// Delta key `prefix || 0x04 || escape(lexeme) || 0x01 || u64_be(doc_id)`.
  pub fn delta_key(&self, lexeme: &str, doc_id: u64) -> Vec<u8> {
    let mut out = self.delta_prefix(lexeme);
    out.extend_from_slice(&doc_id.to_be_bytes());
    out
  }

  /// Prefix covering every delta of one lexeme.
  pub fn delta_prefix(&self, lexeme: &str) -> Vec<u8> {
    let mut out = self.tag_prefix(DELTA_TAG);
    push_lexeme(&mut out, lexeme);
    out.push(DELTA_SEP);
    out
  }

  /// Prefix covering every delta whose lexeme starts with `prefix`.
  pub fn delta_prefix_scan(&self, prefix: &str) -> Vec<u8> {
    let mut out = self.tag_prefix(DELTA_TAG);
    push_lexeme(&mut out, prefix);
    out
  }

  /// Single contiguous delta range `[prefix || 0x04, prefix || 0x05)`.
  pub fn delta_scan_span(&self) -> ScanSpan {
    ScanSpan {
      begin: self.tag_prefix(DELTA_TAG),
      end: self.tag_prefix(DELTA_END_TAG),
    }
  }

  /// Chunk key `prefix || 0x00 || escape(lexeme) || 0x01 || u48_be(chunk)`.
  pub fn chunk_key(&self, lexeme: &str, chunk: u64) -> Vec<u8> {
    let mut escaped = Vec::with_capacity(lexeme.len());
    push_lexeme(&mut escaped, lexeme);
    self.chunk_key_escaped(&escaped, chunk)
  }

  /// Chunk key from an already escaped lexeme.
  pub fn chunk_key_escaped(&self, escaped: &[u8], chunk: u64) -> Vec<u8> {
    let mut out = self.tag_prefix(CHUNK_TAG);
    out.extend_from_slice(escaped);
    out.push(DELTA_SEP);
    push_u48(&mut out, chunk);
    out
  }

  /// Prefix covering every compressed shard of one lexeme.
  pub fn chunk_lexeme_prefix(&self, lexeme: &str) -> Vec<u8> {
    let mut out = self.tag_prefix(CHUNK_TAG);
    push_lexeme(&mut out, lexeme);
    out.push(DELTA_SEP);
    out
  }

  /// Prefix covering every compressed shard whose lexeme starts with `prefix`.
  pub fn chunk_prefix_scan(&self, prefix: &str) -> Vec<u8> {
    let mut out = self.tag_prefix(CHUNK_TAG);
    push_lexeme(&mut out, prefix);
    out
  }

  /// Prefix covering every compressed shard.
  pub fn chunk_prefix(&self) -> Vec<u8> {
    self.tag_prefix(CHUNK_TAG)
  }

  /// Parses a chunk key back into its escaped lexeme and shard id.
  pub fn parse_chunk_key<'a>(&self, key: &'a [u8]) -> Option<(&'a [u8], u64)> {
    let (escaped, suffix) = split_tag_suffix(key, self.prefix.as_slice(), CHUNK_TAG, 6)?;
    Some((escaped, read_u48(suffix)?))
  }

  /// Document handle row key `prefix || 0x02 || u64_be(doc_id)`.
  pub fn doc_handle_key(&self, doc_id: u64) -> Vec<u8> {
    let mut out = self.tag_prefix(DOC_HANDLE_TAG);
    out.extend_from_slice(&doc_id.to_be_bytes());
    out
  }

  /// Prefix covering every document handle row.
  pub fn doc_handle_prefix(&self) -> Vec<u8> {
    self.tag_prefix(DOC_HANDLE_TAG)
  }

  /// Document vector row key `prefix || 0x06 || u64_be(doc_id)`.
  pub fn doc_vector_key(&self, doc_id: u64) -> Vec<u8> {
    let mut out = self.tag_prefix(DOC_VECTOR_TAG);
    out.extend_from_slice(&doc_id.to_be_bytes());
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

  /// Parses a delta key back into its escaped lexeme and document id.
  pub fn parse_delta<'a>(&self, key: &'a [u8]) -> Option<(&'a [u8], u64)> {
    let (escaped, suffix) = split_tag_suffix(key, self.prefix.as_slice(), DELTA_TAG, 8)?;
    Some((escaped, read_u64(suffix)?))
  }

  /// Parses a document handle row key back into its document id.
  pub fn parse_doc_handle(&self, key: &[u8]) -> Option<u64> {
    let raw = key.strip_prefix(self.prefix.as_slice())?;
    let (tag, rest) = raw.split_first()?;
    if *tag != DOC_HANDLE_TAG || rest.len() != 8 {
      return None;
    }
    read_u64(rest)
  }

  /// Builds `prefix || tag`.
  fn tag_prefix(&self, tag: u8) -> Vec<u8> {
    let mut out = Vec::with_capacity(self.prefix.len() + 1);
    out.extend_from_slice(&self.prefix);
    out.push(tag);
    out
  }
}

/// Appends one lexeme with `0x00`/`0x01` escaped.
fn push_lexeme(out: &mut Vec<u8>, lexeme: &str) {
  for &byte in lexeme.as_bytes() {
    match byte {
      0x00 => {
        out.push(0x00);
        out.push(ESCAPE_ZERO);
      }
      0x01 => {
        out.push(0x00);
        out.push(ESCAPE_ONE);
      }
      _ => out.push(byte),
    }
  }
}

/// Escaped lexeme and fixed-width suffix of one parsed key.
type KeyParts<'a> = (&'a [u8], &'a [u8]);

/// Splits `prefix || tag || escaped_lexeme || 0x01 || suffix`.
fn split_tag_suffix<'a>(
  key: &'a [u8],
  prefix: &[u8],
  tag: u8,
  suffix_len: usize,
) -> Option<KeyParts<'a>> {
  let raw = key.strip_prefix(prefix)?;
  let (found, rest) = raw.split_first()?;
  if *found != tag {
    return None;
  }
  let separator = rest.len().checked_sub(suffix_len + 1)?;
  if rest.get(separator) != Some(&DELTA_SEP) {
    return None;
  }
  Some((rest.get(..separator)?, rest.get(separator + 1..)?))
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

/// Cursor beginning strictly after `key`.
fn after_key(key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len() + 1);
  out.extend_from_slice(key);
  out.push(0);
  out
}

/// Whether `cursor` already reached the exclusive scan bound.
#[inline]
fn past_end(cursor: &[u8], end: &[u8]) -> bool {
  !end.is_empty() && cursor >= end
}

/// Set of document identifiers grouped by compressed shard.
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
    let last_chunk = max_doc_id >> CHUNK_BITS;
    for chunk in 0..=last_chunk {
      let last = if chunk == last_chunk {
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

/// One delta group of a compaction page.
struct DeltaGroup {
  /// Escaped lexeme shared by the group.
  escaped: Vec<u8>,
  /// Shard owning every document of the group.
  chunk: u64,
  /// `(doc_id, op)` pairs in page order.
  op_li: Vec<(u64, i8)>,
}

/// Stateless sharded posting-list operator.
pub struct ShardedGin {
  /// Index key space.
  key: GinKeySpace,
  /// Tokenizer applied by [`Self::insert_text`].
  tokenizer: TsConfig,
}

impl ShardedGin {
  /// Builds the operator over one index key space.
  pub fn new(cfg: GinConfig) -> Result<Self> {
    Ok(Self {
      key: GinKeySpace::new(cfg)?,
      tokenizer: cfg.tokenizer,
    })
  }

  /// Index metadata.
  #[inline]
  pub fn config(&self) -> GinConfig {
    self.key.config()
  }

  /// Index key space.
  #[inline]
  pub fn key(&self) -> &GinKeySpace {
    &self.key
  }

  /// Indexes `text` for `handle`, replacing any previous document of that handle.
  pub async fn insert_text<A: GinDocAlloc>(
    &self,
    store: &mut impl GinStore,
    alloc: &A,
    write: GinWriteKey,
    handle: &Handle,
    text: &str,
  ) -> Result<u64> {
    let vector = TsVector::from_text(text, self.tokenizer);
    self.insert(store, alloc, write, handle, &vector).await
  }

  /// Indexes a pre-tokenized vector for `handle`.
  ///
  /// A new document number is allocated even when the handle already exists,
  /// so an in-place update never resurrects a tombstoned offset or collides
  /// with a concurrent writer on another stateless node.
  pub async fn insert<A: GinDocAlloc>(
    &self,
    store: &mut impl GinStore,
    alloc: &A,
    write: GinWriteKey,
    handle: &Handle,
    vector: &TsVector,
  ) -> Result<u64> {
    let budget = write.budget;
    let doc_id = alloc.next_doc_id(write.doc, write.now_ms, budget).await?;
    if let Some(old_doc) = self.doc_of_handle(store, handle, budget).await? {
      self.tombstone_doc(store, old_doc, budget).await?;
    }
    store
      .put(
        &self.key.doc_handle_key(doc_id),
        &encode_handle(handle),
        budget,
      )
      .await?;
    store
      .put(&self.key.handle_key(handle), &doc_id.to_be_bytes(), budget)
      .await?;
    store
      .put(&self.key.doc_vector_key(doc_id), &vector.encode()?, budget)
      .await?;
    for lexeme in vector.lexeme_li() {
      store
        .put(
          &self.key.delta_key(lexeme.text(), doc_id),
          &[DELTA_LIVE as u8],
          budget,
        )
        .await?;
    }
    Ok(doc_id)
  }

  /// Removes the document indexed for `handle`.
  pub async fn delete(
    &self,
    store: &mut impl GinStore,
    handle: &Handle,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let handle_key = self.key.handle_key(handle);
    let Some(raw) = store.get(&handle_key, budget).await? else {
      return Ok(None);
    };
    let doc_id = read_u64(&raw).ok_or(Error::CorruptRow("handle row"))?;
    store.delete(&handle_key, budget).await?;
    self.tombstone_doc(store, doc_id, budget).await?;
    Ok(Some(doc_id))
  }

  /// Stages tombstones for every lexeme of one document.
  async fn tombstone_doc(
    &self,
    store: &mut impl GinStore,
    doc_id: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let vector_key = self.key.doc_vector_key(doc_id);
    let Some(raw) = store.get(&vector_key, budget).await? else {
      return Ok(());
    };
    let vector = TsVector::decode(&raw)?;
    for lexeme in vector.lexeme_li() {
      store
        .put(
          &self.key.delta_key(lexeme.text(), doc_id),
          &[DELTA_DEAD as u8],
          budget,
        )
        .await?;
    }
    store.delete(&vector_key, budget).await?;
    store
      .delete(&self.key.doc_handle_key(doc_id), budget)
      .await?;
    Ok(())
  }

  /// Document number currently mapped to `handle`.
  async fn doc_of_handle(
    &self,
    store: &mut impl GinStore,
    handle: &Handle,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let Some(raw) = store.get(&self.key.handle_key(handle), budget).await? else {
      return Ok(None);
    };
    read_u64(&raw)
      .map(Some)
      .ok_or(Error::CorruptRow("handle row"))
  }

  /// Reads the stored vector of one document.
  pub async fn doc_vector(
    &self,
    store: &mut impl GinStore,
    doc_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<TsVector>> {
    let Some(raw) = store.get(&self.key.doc_vector_key(doc_id), budget).await? else {
      return Ok(None);
    };
    Ok(Some(TsVector::decode(&raw)?))
  }

  /// Merges pending deltas into compressed shards in bounded pages.
  pub async fn compact(
    &self,
    store: &mut impl GinStore,
    budget: TimeoutBudget,
  ) -> Result<CompactReport> {
    let span = self.key.delta_scan_span();
    let mut report = CompactReport::default();
    let mut cursor = span.begin.clone();
    loop {
      if past_end(&cursor, &span.end) {
        break;
      }
      let page = store.scan(&cursor, &span.end, SCAN_PAGE, budget).await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      cursor = after_key(last_key);
      report.delta_cnt += page.len();
      let mut group_li: Vec<DeltaGroup> = Vec::new();
      for (key, value) in &page {
        let Some((escaped, doc_id)) = self.key.parse_delta(key) else {
          continue;
        };
        let Some(&raw) = value.first() else {
          return Err(Error::CorruptRow("empty delta value"));
        };
        let op = raw as i8;
        if op != DELTA_LIVE && op != DELTA_DEAD {
          return Err(Error::CorruptRow("unknown delta operation"));
        }
        let chunk = doc_id >> CHUNK_BITS;
        match group_li.last_mut() {
          Some(last) if last.escaped.as_slice() == escaped && last.chunk == chunk => {
            last.op_li.push((doc_id, op));
          }
          _ => group_li.push(DeltaGroup {
            escaped: escaped.to_vec(),
            chunk,
            op_li: vec![(doc_id, op)],
          }),
        }
      }
      if !group_li.is_empty() {
        let key_li: Vec<Vec<u8>> = group_li
          .iter()
          .map(|group| self.key.chunk_key_escaped(&group.escaped, group.chunk))
          .collect();
        let raw_li = store.batch_get(&key_li, budget).await?;
        for (group, raw_opt) in group_li.iter().zip(raw_li) {
          let (mut bitmap, existed) = match raw_opt {
            Some(raw) => (RoaringBitmap::deserialize_from(raw.as_slice())?, true),
            None => (RoaringBitmap::new(), false),
          };
          for &(doc_id, op) in &group.op_li {
            let offset = (doc_id & CHUNK_MASK) as u32;
            if op == DELTA_LIVE {
              bitmap.insert(offset);
            } else {
              bitmap.remove(offset);
            }
          }
          let chunk_key = self.key.chunk_key_escaped(&group.escaped, group.chunk);
          if bitmap.is_empty() {
            if existed {
              store.delete(&chunk_key, budget).await?;
              report.chunk_delete_cnt += 1;
            }
          } else {
            let mut raw = Vec::with_capacity(bitmap.serialized_size());
            bitmap.serialize_into(&mut raw)?;
            store.put(&chunk_key, &raw, budget).await?;
            report.chunk_write_cnt += 1;
          }
        }
      }
      for (key, _) in page {
        store.delete(&key, budget).await?;
      }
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
  pub async fn lexeme_doc_set(
    &self,
    store: &mut impl GinStore,
    lexeme: &str,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let mut out = DocSet::new();
    let mut escaped = Vec::with_capacity(lexeme.len());
    push_lexeme(&mut escaped, lexeme);
    let chunk_begin = self.key.chunk_lexeme_prefix(lexeme);
    let chunk_end = strinc(&chunk_begin).unwrap_or_default();
    let mut cursor = chunk_begin;
    loop {
      let page = store.scan(&cursor, &chunk_end, SCAN_PAGE, budget).await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      cursor = after_key(last_key);
      for (key, value) in page {
        let Some((found, chunk)) = self.key.parse_chunk_key(&key) else {
          continue;
        };
        if found != escaped.as_slice() {
          continue;
        }
        let bitmap = RoaringBitmap::deserialize_from(value.as_slice())?;
        if !bitmap.is_empty() {
          out.chunk_li.insert(chunk, bitmap);
        }
      }
      if past_end(&cursor, &chunk_end) {
        break;
      }
    }
    let delta_begin = self.key.delta_prefix(lexeme);
    let delta_end = strinc(&delta_begin).unwrap_or_default();
    let mut cursor = delta_begin;
    loop {
      let page = store.scan(&cursor, &delta_end, SCAN_PAGE, budget).await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      cursor = after_key(last_key);
      for (key, value) in page {
        let Some((found, doc_id)) = self.key.parse_delta(&key) else {
          continue;
        };
        if found != escaped.as_slice() {
          continue;
        }
        apply_delta(&mut out, doc_id, &value)?;
      }
      if past_end(&cursor, &delta_end) {
        break;
      }
    }
    Ok(out)
  }

  /// Posting set of every lexeme starting with `prefix`.
  ///
  /// Chunk keys and delta keys are merge-joined by escaped lexeme, so only one
  /// lexeme's shard set is resident while a prefix matches many lexemes.
  pub async fn prefix_doc_set(
    &self,
    store: &mut impl GinStore,
    prefix: &str,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    if prefix.is_empty() {
      return Ok(DocSet::new());
    }
    let chunk_begin = self.key.chunk_prefix_scan(prefix);
    let chunk_end = strinc(&chunk_begin).unwrap_or_default();
    let delta_begin = self.key.delta_prefix_scan(prefix);
    let delta_end = strinc(&delta_begin).unwrap_or_default();
    let mut chunks = PageCursor::new(chunk_begin, chunk_end);
    let mut deltas = PageCursor::new(delta_begin, delta_end);
    let mut out = DocSet::new();
    loop {
      chunks.ensure(store, SCAN_PAGE, budget).await?;
      deltas.ensure(store, SCAN_PAGE, budget).await?;
      let chunk_lexeme = chunks.peek_escaped_chunk(&self.key);
      let delta_lexeme = deltas.peek_escaped_delta(&self.key);
      let Some(lexeme) = min_lexeme(chunk_lexeme, delta_lexeme).map(<[u8]>::to_vec) else {
        break;
      };
      let mut set = DocSet::new();
      while let Some(escaped) = chunks.peek_escaped_chunk(&self.key) {
        if escaped != lexeme.as_slice() {
          break;
        }
        let Some((key, value)) = chunks.pop() else {
          break;
        };
        if let Some((_, chunk)) = self.key.parse_chunk_key(&key) {
          let bitmap = RoaringBitmap::deserialize_from(value.as_slice())?;
          if !bitmap.is_empty() {
            set.chunk_li.insert(chunk, bitmap);
          }
        }
        chunks.ensure(store, SCAN_PAGE, budget).await?;
      }
      while let Some(escaped) = deltas.peek_escaped_delta(&self.key) {
        if escaped != lexeme.as_slice() {
          break;
        }
        let Some((key, value)) = deltas.pop() else {
          break;
        };
        if let Some((_, doc_id)) = self.key.parse_delta(&key) {
          apply_delta(&mut set, doc_id, &value)?;
        }
        deltas.ensure(store, SCAN_PAGE, budget).await?;
      }
      out.or_assign(&set);
    }
    Ok(out)
  }

  /// Resolves document identifiers back to their stored primary-key [`Handle`]s.
  pub async fn resolve_handle_li(
    &self,
    store: &mut impl GinStore,
    doc_id_li: &[u64],
    budget: TimeoutBudget,
  ) -> Result<Vec<Handle>> {
    if doc_id_li.is_empty() {
      return Ok(Vec::new());
    }
    let key_li: Vec<Vec<u8>> = doc_id_li
      .iter()
      .map(|&id| self.key.doc_handle_key(id))
      .collect();
    let raw_li = store.batch_get(&key_li, budget).await?;
    let mut handle_li = Vec::with_capacity(raw_li.len());
    for raw in raw_li.into_iter().flatten() {
      handle_li.push(decode_handle(&raw)?);
    }
    Ok(handle_li)
  }

  /// Every live document id of this index.
  pub async fn all_doc_set(
    &self,
    store: &mut impl GinStore,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let begin = self.key.doc_handle_prefix();
    let end = strinc(&begin).unwrap_or_default();
    let mut out = DocSet::new();
    let mut cursor = begin;
    loop {
      let page = store.scan(&cursor, &end, SCAN_PAGE, budget).await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      cursor = after_key(last_key);
      for (key, _) in page {
        if let Some(doc_id) = self.key.parse_doc_handle(&key) {
          out.insert(doc_id);
        }
      }
      if past_end(&cursor, &end) {
        break;
      }
    }
    Ok(out)
  }

  /// Evaluates the boolean bitmap of `query`.
  ///
  /// `Not` inside a phrase or under a weight mask is position- or
  /// weight-sensitive, so those branches degrade to a superset and defer the
  /// exact decision to the recheck pass instead of subtracting documents at
  /// the document level.
  fn eval<'a, S: GinStore>(
    &'a self,
    store: &'a mut S,
    query: &'a TsQuery,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<DocSet>> + 'a {
    Box::pin(async move {
      match query {
        TsQuery::Lexeme(lexeme) => self.lexeme_doc_set(store, lexeme, budget).await,
        TsQuery::Prefix(prefix) => self.prefix_doc_set(store, prefix, budget).await,
        TsQuery::Weighted { query, weight_mask } => {
          if weight_mask.is_empty() {
            return Ok(DocSet::new());
          }
          if contains_not(query) {
            return self.all_doc_set(store, budget).await;
          }
          self.eval(&mut *store, query, budget).await
        }
        TsQuery::And(item_li) => {
          let mut flat = Vec::new();
          collect_and_term_li(item_li, &mut flat);
          let mut positive_li = Vec::new();
          let mut negative_li = Vec::new();
          for item in flat {
            match item {
              TsQuery::Not(inner) => negative_li.push(inner.as_ref()),
              other => positive_li.push(other),
            }
          }
          if positive_li.is_empty() && negative_li.is_empty() {
            return Ok(DocSet::new());
          }
          // Selective terms first so an empty intersection short-circuits before
          // a wide prefix or disjunction scan.
          positive_li.sort_by_key(|item| query_cost_rank(item));
          let mut out = match positive_li.first() {
            Some(first) => self.eval(&mut *store, first, budget).await?,
            None => self.all_doc_set(store, budget).await?,
          };
          for item in positive_li.iter().skip(1) {
            if out.is_empty() {
              return Ok(out);
            }
            let other = self.eval(&mut *store, item, budget).await?;
            out.and_assign(&other);
          }
          if out.is_empty() {
            return Ok(out);
          }
          for inner in negative_li {
            if inner.needs_recheck() {
              continue;
            }
            let excluded = self.eval(&mut *store, inner, budget).await?;
            out.difference_assign(&excluded);
            if out.is_empty() {
              break;
            }
          }
          Ok(out)
        }
        TsQuery::Or(item_li) => {
          let mut out = DocSet::new();
          for item in item_li {
            let other = self.eval(&mut *store, item, budget).await?;
            out.or_assign(&other);
          }
          Ok(out)
        }
        TsQuery::Not(inner) => {
          if inner.needs_recheck() {
            return self.all_doc_set(store, budget).await;
          }
          let mut universe = self.all_doc_set(store, budget).await?;
          let excluded = self.eval(&mut *store, inner, budget).await?;
          universe.difference_assign(&excluded);
          Ok(universe)
        }
        TsQuery::Phrase { left, right, .. } => {
          let left_not = contains_not(left);
          let right_not = contains_not(right);
          match (left_not, right_not) {
            (true, true) => self.all_doc_set(store, budget).await,
            (true, false) => self.eval(&mut *store, right, budget).await,
            (false, true) => self.eval(&mut *store, left, budget).await,
            (false, false) => {
              let mut out = self.eval(&mut *store, left, budget).await?;
              if out.is_empty() {
                return Ok(out);
              }
              let other = self.eval(&mut *store, right, budget).await?;
              out.and_assign(&other);
              Ok(out)
            }
          }
        }
      }
    })
  }
  /// Runs one query, verifying exact phrases against stored `tsvector` rows.
  pub async fn search(
    &self,
    store: &mut impl GinStore,
    query: &TsQuery,
    budget: TimeoutBudget,
  ) -> Result<Vec<u64>> {
    let candidate_set = self.eval(store, query, budget).await?;
    let doc_id_li: Vec<u64> = candidate_set.iter().collect();
    if !query.needs_recheck() || doc_id_li.is_empty() {
      return Ok(doc_id_li);
    }
    let key_li: Vec<Vec<u8>> = doc_id_li
      .iter()
      .map(|&id| self.key.doc_vector_key(id))
      .collect();
    let raw_li = store.batch_get(&key_li, budget).await?;
    let mut out = Vec::with_capacity(doc_id_li.len());
    for (doc_id, raw_opt) in doc_id_li.into_iter().zip(raw_li) {
      let Some(raw) = raw_opt else {
        continue;
      };
      let vector = TsVector::decode(&raw)?;
      if query.matches(&vector) {
        out.push(doc_id);
      }
    }
    Ok(out)
  }

  /// Runs one query and returns the matching table primary-key [`Handle`]s.
  pub async fn search_handle_li(
    &self,
    store: &mut impl GinStore,
    query: &TsQuery,
    budget: TimeoutBudget,
  ) -> Result<Vec<Handle>> {
    let candidate_set = self.eval(store, query, budget).await?;
    let doc_id_li: Vec<u64> = candidate_set.iter().collect();
    if doc_id_li.is_empty() {
      return Ok(Vec::new());
    }
    let handle_key_li: Vec<Vec<u8>> = doc_id_li
      .iter()
      .map(|&id| self.key.doc_handle_key(id))
      .collect();
    let handle_raw_li = store.batch_get(&handle_key_li, budget).await?;
    if !query.needs_recheck() {
      let mut handle_li = Vec::with_capacity(handle_raw_li.len());
      for raw in handle_raw_li.into_iter().flatten() {
        handle_li.push(decode_handle(&raw)?);
      }
      return Ok(handle_li);
    }
    let vector_key_li: Vec<Vec<u8>> = doc_id_li
      .iter()
      .map(|&id| self.key.doc_vector_key(id))
      .collect();
    let vector_raw_li = store.batch_get(&vector_key_li, budget).await?;
    let mut handle_li = Vec::with_capacity(doc_id_li.len());
    for (handle_raw, vector_raw) in handle_raw_li.into_iter().zip(vector_raw_li) {
      let (Some(handle_raw), Some(vector_raw)) = (handle_raw, vector_raw) else {
        continue;
      };
      let vector = TsVector::decode(&vector_raw)?;
      if query.matches(&vector) {
        handle_li.push(decode_handle(&handle_raw)?);
      }
    }
    Ok(handle_li)
  }

  /// Half-open range of every compressed shard of this index.
  pub fn chunk_range(&self) -> KeyRange {
    KeyRange::prefix_range(&self.key.chunk_prefix())
  }
}

/// One paginated scan cursor over a fixed key range.
struct PageCursor {
  begin: Vec<u8>,
  end: Vec<u8>,
  page: VecDeque<KvPair>,
  done: bool,
}

impl PageCursor {
  /// Creates a cursor over `[begin, end)`.
  fn new(begin: Vec<u8>, end: Vec<u8>) -> Self {
    Self {
      begin,
      end,
      page: VecDeque::new(),
      done: false,
    }
  }

  /// Fetches the next page when the buffered one is empty.
  async fn ensure(
    &mut self,
    store: &mut impl GinStore,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if !self.page.is_empty() || self.done {
      return Ok(());
    }
    if past_end(&self.begin, &self.end) {
      self.done = true;
      return Ok(());
    }
    let page = store.scan(&self.begin, &self.end, limit, budget).await?;
    if page.is_empty() {
      self.done = true;
      return Ok(());
    }
    self.page.extend(page);
    Ok(())
  }

  /// Pops one pair and advances the page bound once the page drains.
  fn pop(&mut self) -> Option<KvPair> {
    let pair = self.page.pop_front()?;
    if self.page.is_empty() {
      self.begin = after_key(&pair.0);
    }
    Some(pair)
  }

  /// Escaped lexeme of the front chunk key.
  fn peek_escaped_chunk<'a>(&'a self, key: &GinKeySpace) -> Option<&'a [u8]> {
    key
      .parse_chunk_key(&self.page.front()?.0)
      .map(|(esc, _)| esc)
  }

  /// Escaped lexeme of the front delta key.
  fn peek_escaped_delta<'a>(&'a self, key: &GinKeySpace) -> Option<&'a [u8]> {
    key.parse_delta(&self.page.front()?.0).map(|(esc, _)| esc)
  }
}

/// Smaller of two optional escaped lexemes.
fn min_lexeme<'a>(left: Option<&'a [u8]>, right: Option<&'a [u8]>) -> Option<&'a [u8]> {
  match (left, right) {
    (Some(a), Some(b)) => Some(if a <= b { a } else { b }),
    (Some(a), None) => Some(a),
    (None, Some(b)) => Some(b),
    (None, None) => None,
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

fn collect_and_term_li<'a>(item_li: &'a [TsQuery], out: &mut Vec<&'a TsQuery>) {
  for item in item_li {
    if let TsQuery::And(nested) = item {
      collect_and_term_li(nested, out);
    } else {
      out.push(item);
    }
  }
}

/// Whether a query subtree contains any `Not` node.
fn contains_not(query: &TsQuery) -> bool {
  use TsQuery;
  match query {
    TsQuery::Not(_) => true,
    TsQuery::And(item_li) | TsQuery::Or(item_li) => item_li.iter().any(contains_not),
    TsQuery::Weighted { query, .. } => contains_not(query),
    TsQuery::Phrase { left, right, .. } => contains_not(left) || contains_not(right),
    TsQuery::Lexeme(_) | TsQuery::Prefix(_) => false,
  }
}

fn query_cost_rank(query: &TsQuery) -> u8 {
  use TsQuery;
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

/// Encodes one handle value: common flag plus raw handle bytes.
fn encode_handle(handle: &Handle) -> Vec<u8> {
  let raw = handle.encode_handle();
  let mut out = Vec::with_capacity(1 + raw.len());
  out.push(u8::from(handle.is_common()));
  out.extend_from_slice(&raw);
  out
}

/// Decodes one handle value.
fn decode_handle(raw: &[u8]) -> Result<Handle> {
  let (common, body) = raw
    .split_first()
    .ok_or(Error::CorruptRow("document handle value"))?;
  match *common {
    0 => Ok(Handle::from_pk_tuple(body)),
    1 => Ok(Handle::Common(body.to_vec())),
    _ => Err(Error::CorruptRow("document handle flag")),
  }
}

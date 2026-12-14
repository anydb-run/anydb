//! Byte-key layout of one sharded GIN index.
//!
//! Every key lives under one shared `t{phys}_i{index}{scope}` prefix:
//!
//! - `0x00 || lexeme || 0x01 || u48_be(chunk)`: one compressed shard holding a
//!   `roaring::RoaringBitmap` of at most `2^16` document offsets;
//! - `0x02 || u64_be(reverse_bits(doc_id))`: the compact document row carrying
//!   the handle and the inlined document length;
//! - `0x03 || common || handle`: the document number of one handle;
//! - `0x04 || version || lexeme || 0x01 || generation_u32 || u48_be(chunk) ||
//!   u32_be(offset)`: one append-only `+1`/`-1` delta sub-key per document;
//! - `0x06 || u64_be(reverse_bits(doc_id))`: the stored `tsvector`, fetched
//!   only for an exact phrase or rank recheck.
//!
//! The reversed document-number suffix scatters sequential allocations across
//! the key space instead of appending every new document to one hot region.
//! Lexemes are escaped byte-wise (`0x00` and `0x01` become two-byte sequences)
//! so every valid UTF-8 `tsvector` lexeme is indexable and a prefix scan stays
//! strictly inside its own tag range.
//!
//! A delta row starts with its escaped lexeme and ends with the document
//! offset, so one lexeme's pending postings form one exact prefix range and a
//! writer never read-modify-writes a row shared with a concurrent writer: the
//! offset suffix is unique inside its shard, so every write appends a private
//! row and the write path or a background pass folds the rows of one
//! `(lexeme, chunk)` group back into the compressed shard.

use anydb_base::{HandleKind, IndexId, ScopeId, strinc};
use anydb_fts_core::TsConfig;
use anydb_index::{Error as AnydbIndexError, Handle};

use crate::error::{Error, Result};

/// Number of low document-id bits owned by one compressed shard.
pub const CHUNK_BITS: u8 = 16;
/// Documents addressable by one compressed shard.
pub const CHUNK_DOC_CNT: u64 = 1 << CHUNK_BITS;
/// Mask selecting the shard-local offset of a document id.
pub const CHUNK_MASK: u64 = CHUNK_DOC_CNT - 1;

/// Tag of one compressed posting-list shard.
const CHUNK_TAG: u8 = 0x00;
/// Exclusive upper tag of the chunk range.
const CHUNK_END_TAG: u8 = 0x01;
/// Tag of one compact document row.
const DOC_TAG: u8 = 0x02;
/// Tag of one handle-to-document row.
const HANDLE_TAG: u8 = 0x03;
/// Tag of one append-shaped posting delta.
const DELTA_TAG: u8 = 0x04;
/// Exclusive upper tag of the delta range.
const DELTA_END_TAG: u8 = 0x05;
/// Tag of one stored document vector.
const DOC_VECTOR_TAG: u8 = 0x06;
/// Current layout version of one delta sub-key.
///
/// The version byte sits between the delta tag and the escaped lexeme, so a
/// reader can reject a row written in another layout instead of decoding its
/// bytes as the current one. There is no upward compatibility: a delta row
/// without this byte (or with another value) is refused by
/// [`GinKeySpace::parse_delta`] and must be dropped by a data migration.
pub const DELTA_KEY_VERSION: u8 = 1;
/// Separator between an escaped lexeme and its fixed-width suffix.
const DELTA_SEP: u8 = 0x01;
/// Escape marker for a literal `0x00` byte.
const ESCAPE_ZERO: u8 = 0x02;
/// Escape marker for a literal `0x01` byte.
const ESCAPE_ONE: u8 = 0x03;

/// Delta value of a live document.
pub(crate) const DELTA_LIVE: i8 = 1;

/// Width of the big-endian integer handle suffix.
const INT_HANDLE_LEN: usize = 8;
/// Largest shard identifier representable by the 48-bit key suffix.
const U48_MAX: u64 = 1 << 48;

/// Physical identity and tokenizer of one GIN index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GinConfig {
  /// Physical table identifier shared by Mode B tables and Mode A templates.
  pub phys_table_id: i64,
  /// Index identifier.
  pub index_id: IndexId,
  /// Optional Mode A scope, embedded as `[0x04, u64_be]`.
  pub scope_id: Option<ScopeId>,
  /// Tokenizer configuration applied by [`crate::ShardedGin::insert_text`].
  pub tokenizer: TsConfig,
  /// Whether a new index derives document numbers from non-negative integer
  /// handles instead of the cluster-wide sequence.
  ///
  /// The mode is fixed when the index is created: an existing index must never
  /// switch between allocated and direct document numbers.
  pub direct_int_doc_id: bool,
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
      direct_int_doc_id: false,
    }
  }

  /// Selects the tokenizer configuration.
  #[inline]
  pub const fn with_tokenizer(mut self, tokenizer: TsConfig) -> Self {
    self.tokenizer = tokenizer;
    self
  }

  /// Enables direct integer document numbers for a freshly created index.
  #[inline]
  pub const fn with_direct_int_doc_id(mut self, enabled: bool) -> Self {
    self.direct_int_doc_id = enabled;
    self
  }

  /// Whether this index answers `to_tsvector(vector_cfg, text) @@ query`
  /// exactly, so the executor can drop that predicate as a residual.
  #[inline]
  pub const fn covers_vector_cfg(&self, vector_cfg: TsConfig) -> bool {
    self.tokenizer.covers_vector(vector_cfg)
  }
}

/// Half-open byte interval scanned by one compaction or query pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanSpan {
  /// Inclusive lower bound.
  pub begin: Vec<u8>,
  /// Exclusive upper bound, or `None` when the prefix has no finite successor.
  pub end: Option<Vec<u8>>,
}

/// Narrows the successor of `begin` to `tag_end`.
///
/// A caller may hand [`GinKeySpace::chunk_escaped_span`] an escaped lexeme that
/// ends in `0xFF`, so the successor can be missing or land past the owning tag.
/// Either way the scan stops at the exclusive upper tag of its own range instead
/// of walking into the document rows.
fn clamp_span(begin: Vec<u8>, tag_end: Vec<u8>) -> ScanSpan {
  let end = strinc(&begin).filter(|end| end.as_slice() <= tag_end.as_slice());
  ScanSpan {
    begin,
    end: Some(end.unwrap_or(tag_end)),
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

  /// Builds one key space under an owner-supplied logical prefix.
  ///
  /// A non-SQL engine (for example Valkey Search) passes `v{tenant}{db}V{ver}`
  /// so its posting rows live in their own tenant/GC domain instead of
  /// colliding with a SQL physical table id.
  pub fn with_prefix(cfg: GinConfig, prefix: impl Into<Vec<u8>>) -> Result<Self> {
    let prefix = prefix.into();
    if prefix.is_empty() {
      return Err(AnydbIndexError::InvalidSpec("logical prefix must be non-empty").into());
    }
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

  /// Delta sub-key `prefix || 0x04 || version || escape(lexeme) || 0x01 ||
  /// u32_be(generation) || u48_be(chunk) || u32_be(offset)`.
  ///
  /// The version byte is written right after the tag and is part of every
  /// lexeme span, so a reader never mistakes a row of another layout for the
  /// current one. The shard-local offset is unique inside its shard, so one
  /// document write appends one private row per lexeme and never shares a
  /// read-modify-write row with a concurrent writer of another document.
  ///
  /// # Errors
  ///
  /// Rejects an offset outside `0..CHUNK_DOC_CNT` and a shard id above the
  /// 48-bit suffix. [`Self::parse_delta`] applies the same bounds, so a caller
  /// can never append a row that every reader classifies as corrupt.
  pub fn delta_key(
    &self,
    generation: u32,
    lexeme: &str,
    chunk: u64,
    offset: u32,
  ) -> Result<Vec<u8>> {
    if u64::from(offset) >= CHUNK_DOC_CNT {
      return Err(Error::DeltaOffset(offset));
    }
    let mut out = self.tag_prefix(DELTA_TAG);
    out.push(DELTA_KEY_VERSION);
    push_lexeme(&mut out, lexeme);
    out.push(DELTA_SEP);
    out.extend_from_slice(&generation.to_be_bytes());
    push_u48(&mut out, chunk)?;
    out.extend_from_slice(&offset.to_be_bytes());
    Ok(out)
  }

  /// Single contiguous delta range `[prefix || 0x04, prefix || 0x05)`.
  pub fn delta_range(&self) -> ScanSpan {
    ScanSpan {
      begin: self.tag_prefix(DELTA_TAG),
      end: Some(self.tag_prefix(DELTA_END_TAG)),
    }
  }

  /// Exact delta range of one lexeme.
  ///
  /// The escaped lexeme and its separator form a unique prefix, so a query
  /// reads only the pending postings of the lexemes it names instead of the
  /// whole un-compacted suffix of the index.
  pub fn delta_lexeme_span(&self, lexeme: &str) -> ScanSpan {
    let mut escaped = Vec::with_capacity(lexeme.len());
    push_lexeme(&mut escaped, lexeme);
    self.delta_escaped_span(&escaped)
  }

  /// Exact delta range of one already escaped lexeme.
  pub fn delta_escaped_span(&self, escaped: &[u8]) -> ScanSpan {
    let mut begin = self.tag_prefix(DELTA_TAG);
    begin.push(DELTA_KEY_VERSION);
    begin.extend_from_slice(escaped);
    begin.push(DELTA_SEP);
    clamp_span(begin, self.tag_prefix(DELTA_END_TAG))
  }

  /// Delta range of every lexeme that starts with `prefix`.
  ///
  /// The upper bound is clamped to the exclusive delta tag, so even a prefix
  /// without a finite successor never leaks into the document or vector rows.
  pub fn delta_prefix_span(&self, prefix: &str) -> ScanSpan {
    let mut begin = self.tag_prefix(DELTA_TAG);
    begin.push(DELTA_KEY_VERSION);
    push_lexeme(&mut begin, prefix);
    clamp_span(begin, self.tag_prefix(DELTA_END_TAG))
  }

  /// Chunk key `prefix || 0x00 || escape(lexeme) || 0x01 || u48_be(chunk)`.
  pub fn chunk_key(&self, lexeme: &str, chunk: u64) -> Result<Vec<u8>> {
    let mut escaped = Vec::with_capacity(lexeme.len());
    push_lexeme(&mut escaped, lexeme);
    self.chunk_key_escaped(&escaped, chunk)
  }

  /// Chunk key from an already escaped lexeme.
  pub fn chunk_key_escaped(&self, escaped: &[u8], chunk: u64) -> Result<Vec<u8>> {
    let mut out = self.tag_prefix(CHUNK_TAG);
    out.extend_from_slice(escaped);
    out.push(DELTA_SEP);
    push_u48(&mut out, chunk)?;
    Ok(out)
  }

  /// Prefix covering every compressed shard of one lexeme.
  pub fn chunk_lexeme_prefix(&self, lexeme: &str) -> Vec<u8> {
    let mut escaped = Vec::with_capacity(lexeme.len());
    push_lexeme(&mut escaped, lexeme);
    self.chunk_escaped_prefix(&escaped)
  }

  /// Prefix covering every compressed shard of one escaped lexeme.
  pub fn chunk_escaped_prefix(&self, escaped: &[u8]) -> Vec<u8> {
    let mut out = self.tag_prefix(CHUNK_TAG);
    out.extend_from_slice(escaped);
    out.push(DELTA_SEP);
    out
  }

  /// Prefix covering every compressed shard whose lexeme starts with `prefix`.
  pub fn chunk_prefix_scan(&self, prefix: &str) -> Vec<u8> {
    let mut out = self.tag_prefix(CHUNK_TAG);
    push_lexeme(&mut out, prefix);
    out
  }

  /// Exact range of every compressed shard whose lexeme starts with `prefix`.
  ///
  /// The upper bound is clamped to the exclusive chunk tag, so a prefix without
  /// a finite successor stays inside the chunk range.
  pub fn chunk_prefix_span(&self, prefix: &str) -> ScanSpan {
    clamp_span(
      self.chunk_prefix_scan(prefix),
      self.tag_prefix(CHUNK_END_TAG),
    )
  }

  /// Exact range of every compressed shard of one escaped lexeme.
  pub fn chunk_escaped_span(&self, escaped: &[u8]) -> ScanSpan {
    clamp_span(
      self.chunk_escaped_prefix(escaped),
      self.tag_prefix(CHUNK_END_TAG),
    )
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

  /// Document row key `prefix || 0x02 || u64_be(reverse_bits(doc_id))`.
  pub fn doc_key(&self, doc_id: u64) -> Vec<u8> {
    let mut out = self.tag_prefix(DOC_TAG);
    out.extend_from_slice(&reverse_doc_id(doc_id).to_be_bytes());
    out
  }

  /// Prefix covering every document row.
  pub fn doc_prefix(&self) -> Vec<u8> {
    self.tag_prefix(DOC_TAG)
  }

  /// Document vector row key `prefix || 0x06 || u64_be(reverse_bits(doc_id))`.
  pub fn doc_vector_key(&self, doc_id: u64) -> Vec<u8> {
    let mut out = self.tag_prefix(DOC_VECTOR_TAG);
    out.extend_from_slice(&reverse_doc_id(doc_id).to_be_bytes());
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

  /// Parses a delta key back into `(generation, escaped lexeme, chunk, offset)`.
  ///
  /// # Errors
  ///
  /// Reports [`Error::DeltaKeyVersion`] as soon as the layout version differs
  /// from [`DELTA_KEY_VERSION`]: the byte after the tag is no longer a fixed
  /// suffix, so an old-layout row cannot be decoded and is never silently
  /// skipped. Any other structural mismatch is [`Error::CorruptRow`]. There is
  /// no compatibility with a delta row written without a version byte.
  pub fn parse_delta<'a>(&self, key: &'a [u8]) -> Result<DeltaParts<'a>> {
    let raw = key
      .strip_prefix(self.prefix.as_slice())
      .ok_or(Error::CorruptRow("delta key"))?;
    let (tag, body) = raw.split_first().ok_or(Error::CorruptRow("delta key"))?;
    if *tag != DELTA_TAG {
      return Err(Error::CorruptRow("delta key"));
    }
    let (&version, body) = body.split_first().ok_or(Error::CorruptRow("delta key"))?;
    if version != DELTA_KEY_VERSION {
      return Err(Error::DeltaKeyVersion(version));
    }
    // The fixed suffix is u32 generation + u48 chunk + u32 offset.
    let suffix_start = body
      .len()
      .checked_sub(14)
      .ok_or(Error::CorruptRow("delta key"))?;
    let (head, tail) = body
      .split_at_checked(suffix_start)
      .ok_or(Error::CorruptRow("delta key"))?;
    let separator = head
      .len()
      .checked_sub(1)
      .ok_or(Error::CorruptRow("delta key"))?;
    if head.get(separator) != Some(&DELTA_SEP) {
      return Err(Error::CorruptRow("delta key"));
    }
    let escaped = head
      .get(..separator)
      .ok_or(Error::CorruptRow("delta key"))?;
    let generation = u32::from_be_bytes(
      tail
        .get(..4)
        .and_then(|raw| raw.try_into().ok())
        .ok_or(Error::CorruptRow("delta key"))?,
    );
    let chunk = read_u48(tail.get(4..10).ok_or(Error::CorruptRow("delta key"))?)
      .ok_or(Error::CorruptRow("delta key"))?;
    let offset = u32::from_be_bytes(
      tail
        .get(10..14)
        .and_then(|raw| raw.try_into().ok())
        .ok_or(Error::CorruptRow("delta key"))?,
    );
    if u64::from(offset) >= CHUNK_DOC_CNT {
      return Err(Error::CorruptRow("delta key"));
    }
    Ok((generation, escaped, chunk, offset))
  }

  /// Parses a document row key back into its document id.
  pub fn parse_doc_key(&self, key: &[u8]) -> Option<u64> {
    let raw = key.strip_prefix(self.prefix.as_slice())?;
    let (tag, rest) = raw.split_first()?;
    if *tag != DOC_TAG || rest.len() != 8 {
      return None;
    }
    read_u64(rest).map(reverse_doc_id)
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
pub(crate) fn push_lexeme(out: &mut Vec<u8>, lexeme: &str) {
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

/// Reverses the bits of one document number so sequential allocations scatter.
#[inline]
pub(crate) const fn reverse_doc_id(doc_id: u64) -> u64 {
  doc_id.reverse_bits()
}

/// Escaped lexeme and fixed-width suffix of one parsed key.
type KeyParts<'a> = (&'a [u8], &'a [u8]);

/// Generation, escaped lexeme, shard and shard-local offset of one delta key.
type DeltaParts<'a> = (u32, &'a [u8], u64, u32);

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
fn push_u48(out: &mut Vec<u8>, value: u64) -> Result<()> {
  if value >= U48_MAX {
    return Err(Error::ShardId(value));
  }
  let raw = value.to_be_bytes();
  out.extend_from_slice(&raw[2..8]);
  Ok(())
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
pub(crate) fn read_u64(raw: &[u8]) -> Option<u64> {
  raw.get(..8)?.try_into().ok().map(u64::from_be_bytes)
}

/// Whether `cursor` already reached the exclusive scan bound.
///
/// A `None` bound means the scan is unbounded above, so it never ends early.
#[inline]
pub(crate) fn past_end(cursor: &[u8], end: Option<&[u8]>) -> bool {
  end.is_some_and(|end| cursor >= end)
}

/// Encodes one handle value: common flag plus raw handle bytes.
pub(crate) fn encode_handle(handle: &Handle) -> Vec<u8> {
  let raw = handle.encode_handle();
  let mut out = Vec::with_capacity(1 + raw.len());
  out.push(u8::from(handle.is_common()));
  out.extend_from_slice(&raw);
  out
}

/// Decodes one handle value.
pub(crate) fn decode_handle(raw: &[u8]) -> Result<Handle> {
  let (common, body) = raw
    .split_first()
    .ok_or(Error::CorruptRow("document handle value"))?;
  match *common {
    0 if body.len() == INT_HANDLE_LEN => Ok(Handle::from_pk_suffix(body, HandleKind::IntHandle)?),
    1 => Ok(Handle::Common(body.to_vec())),
    _ => Err(Error::CorruptRow("document handle value")),
  }
}

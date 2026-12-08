//! Byte-key layout of one sharded GIN index.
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

use anydb_base::{IndexId, ScopeId};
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
/// Tag of one compact BM25 document-statistics row.
const DOC_STAT_TAG: u8 = 0x07;
/// Escape marker for a literal `0x00` byte.
const ESCAPE_ZERO: u8 = 0x02;
/// Escape marker for a literal `0x01` byte.
const ESCAPE_ONE: u8 = 0x03;

/// Delta value of a live document.
pub(crate) const DELTA_LIVE: i8 = 1;
/// Delta value of a tombstone.
pub(crate) const DELTA_DEAD: i8 = -1;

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

  /// BM25 statistics row key `prefix || 0x07 || u64_be(doc_id)`.
  pub fn doc_stat_key(&self, doc_id: u64) -> Vec<u8> {
    let mut out = self.tag_prefix(DOC_STAT_TAG);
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

/// Cursor beginning strictly after `key`.
pub(crate) fn after_key(key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len() + 1);
  out.extend_from_slice(key);
  out.push(0);
  out
}

/// Whether `cursor` already reached the exclusive scan bound.
#[inline]
pub(crate) fn past_end(cursor: &[u8], end: &[u8]) -> bool {
  !end.is_empty() && cursor >= end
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
    0 if body.len() == INT_HANDLE_LEN => Ok(Handle::from_pk_tuple(body)),
    1 => Ok(Handle::Common(body.to_vec())),
    _ => Err(Error::CorruptRow("document handle value")),
  }
}

//! Versioned value codecs of the sharded GIN rows.

use anydb_index::Handle;
use fts_kernel::TsVector;
pub use posting_shard::{CODEC_ELIAS_FANO, CODEC_ROARING};
use posting_shard::{DEFAULT_MAX_EF_CARD, decode_shard, encode_shard, intersect_shard};
use roaring::RoaringBitmap;

use crate::{
  error::{Error, Result},
  key::{CHUNK_MASK, DELTA_LIVE, decode_handle, encode_handle},
};

/// Current on-disk version of every GIN document/vector row.
pub const ROW_VERSION: u8 = 1;
/// Independent format version of GIN document handle rows.
pub const DOC_ROW_VERSION: u8 = 1;
/// Independent format version of GIN `tsvector` payload rows.
pub const VECTOR_ROW_VERSION: u8 = 1;
/// Codec tag of a serialized `tsvector` document row.
pub const CODEC_TSVECTOR: u8 = 4;

/// Encodes one compressed posting shard.
pub fn encode_chunk(bitmap: &RoaringBitmap) -> Result<Vec<u8>> {
  Ok(encode_shard(bitmap, DEFAULT_MAX_EF_CARD)?)
}

/// Decodes one compressed posting shard.
pub fn decode_chunk(raw: &[u8]) -> Result<RoaringBitmap> {
  Ok(decode_shard(raw, CHUNK_MASK)?)
}

/// Intersect a stored shard without expanding sparse postings.
pub(crate) fn intersect_chunk(candidate: &mut RoaringBitmap, raw: &[u8]) -> Result<()> {
  Ok(intersect_shard(candidate, raw, CHUNK_MASK)?)
}

/// Encodes one stored `tsvector`.
pub fn encode_vector(vector: &TsVector) -> Result<Vec<u8>> {
  let mut out = vec![VECTOR_ROW_VERSION, CODEC_TSVECTOR];
  out.extend_from_slice(&vector.encode()?);
  Ok(out)
}

/// Decodes one stored `tsvector`.
pub fn decode_vector(raw: &[u8]) -> Result<TsVector> {
  let (codec, body) = version_and_codec(raw, VECTOR_ROW_VERSION, "document vector")?;
  if codec != CODEC_TSVECTOR {
    return Err(Error::UnsupportedCodec(codec));
  }
  Ok(TsVector::decode(body)?)
}

/// Encodes one document row with explicit insertion generation metadata.
pub(crate) fn encode_doc_with_gen(doc_len: u32, insert_gen: u32, handle: &Handle) -> Vec<u8> {
  let mut out = vec![DOC_ROW_VERSION];
  out.extend_from_slice(&doc_len.to_be_bytes());
  out.extend_from_slice(&insert_gen.to_be_bytes());
  out.extend_from_slice(&encode_handle(handle));
  out
}

/// Decodes one document row together with its insertion generation metadata.
pub(crate) fn decode_doc_with_gen(raw: &[u8]) -> Result<(u32, u32, Handle)> {
  let (&version, rest) = raw.split_first().ok_or(Error::CorruptRow("document row"))?;
  if version != DOC_ROW_VERSION {
    return Err(Error::CorruptRow("document row version"));
  }
  let (len_raw, rest) = rest
    .split_first_chunk::<4>()
    .ok_or(Error::CorruptRow("document row length"))?;
  let (gen_raw, body) = rest
    .split_first_chunk::<4>()
    .ok_or(Error::CorruptRow("document row generation"))?;
  Ok((
    u32::from_be_bytes(*len_raw),
    u32::from_be_bytes(*gen_raw),
    decode_handle(body)?,
  ))
}

/// Encodes one document row: version, inlined length and required handle.
pub fn encode_doc(doc_len: u32, handle: &Handle) -> Vec<u8> {
  encode_doc_with_gen(doc_len, 0, handle)
}

/// Decodes one document row.
pub fn decode_doc(raw: &[u8]) -> Result<(u32, Handle)> {
  let (doc_len, _, handle) = decode_doc_with_gen(raw)?;
  Ok((doc_len, handle))
}

/// Number of indexed positions of one tokenized vector.
pub fn doc_len(vector: &TsVector) -> u32 {
  vector.lexeme_li().iter().fold(0_u32, |total, lexeme| {
    let f = lexeme.position_cnt().min(u32::MAX as usize) as u32;
    total.saturating_add(f.max(1))
  })
}

/// Delta value byte marking a live posting.
pub const DELTA_INSERT: u8 = 0x01;
/// Delta value byte marking a tombstoned posting.
pub const DELTA_DELETE: u8 = 0x00;

/// Encodes one delta row value from its single operation byte.
pub fn encode_delta(op: i8) -> Vec<u8> {
  vec![[DELTA_DELETE, DELTA_INSERT][usize::from(op == DELTA_LIVE)]]
}

/// Decodes one delta row value into whether it inserts a live posting.
pub fn decode_delta(raw: &[u8]) -> Result<bool> {
  match raw {
    [DELTA_INSERT] => Ok(true),
    [DELTA_DELETE] => Ok(false),
    [_] => Err(Error::CorruptRow("delta operation")),
    _ => Err(Error::CorruptRow("delta value length")),
  }
}

fn version_and_codec<'a>(
  raw: &'a [u8],
  expected_version: u8,
  row: &'static str,
) -> Result<(u8, &'a [u8])> {
  let (&version, rest) = raw.split_first().ok_or(Error::CorruptRow(row))?;
  let ok = version == expected_version;
  let rest = ok.then_some(rest).ok_or(Error::CorruptRow(row))?;
  let (&codec, body) = rest.split_first().ok_or(Error::CorruptRow(row))?;
  Ok((codec, body))
}

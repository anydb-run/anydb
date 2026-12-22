//! Versioned value codecs of the sharded GIN rows.
//!
//! Every posting shard, document row and stored vector starts with an explicit
//! version byte, and the two large payloads also carry a codec tag. A reader
//! therefore never has to guess how a row was produced and can reject an
//! unknown encoding instead of mis-decoding it.

use anydb_fts_core::TsVector;
use anydb_index::Handle;
use eliasfano::{EliasFano, EliasFanoRef};
use roaring::RoaringBitmap;

use crate::{
  error::{Error, Result},
  key::{CHUNK_DOC_CNT, DELTA_LIVE, decode_handle, encode_handle},
};

/// Current on-disk version of every GIN value row.
pub const ROW_VERSION: u8 = 1;

/// Codec tag of a plain `roaring` posting shard.
pub const CODEC_ROARING: u8 = 0;
/// Codec tag of a posting shard that also carries term frequencies.
pub const CODEC_ROARING_TF: u8 = 1;
/// Codec tag of a block-max posting shard.
pub const CODEC_BLOCK_MAX: u8 = 2;
/// Codec tag of a sparse `eliasfano`-compressed posting shard.
pub const CODEC_ELIAS_FANO: u8 = 3;
/// Upper cardinality considered for exact `eliasfano` vs `roaring` size selection.
const MAX_ELIAS_FANO_CARD: u64 = 2_048;

/// Encodes one compressed posting shard, choosing `eliasfano` deterministically
/// when it is strictly smaller than the serialized `roaring` representation.
pub fn encode_chunk(bitmap: &RoaringBitmap) -> Result<Vec<u8>> {
  let roaring_size = bitmap.serialized_size();
  let card = bitmap.len();
  if card > 0 && card <= MAX_ELIAS_FANO_CARD {
    let sorted: Vec<u64> = bitmap.iter().map(u64::from).collect();
    let ef =
      EliasFano::from_sorted(&sorted).map_err(|_| Error::CorruptRow("eliasfano encode input"))?;
    if ef.bytes() < roaring_size {
      let mut out = Vec::with_capacity(2 + ef.bytes());
      out.push(ROW_VERSION);
      out.push(CODEC_ELIAS_FANO);
      ef.encode_to(&mut out);
      return Ok(out);
    }
  }
  let mut out = Vec::with_capacity(2 + roaring_size);
  out.push(ROW_VERSION);
  out.push(CODEC_ROARING);
  bitmap.serialize_into(&mut out)?;
  Ok(out)
}

/// Decodes one compressed posting shard.
pub fn decode_chunk(raw: &[u8]) -> Result<RoaringBitmap> {
  match posting(raw)? {
    Posting::Bitmap(bitmap) => Ok(bitmap),
    Posting::Sparse(ef) => Ok(ef.iter().map(|doc| doc as u32).collect()),
  }
}

enum Posting<'a> {
  Bitmap(RoaringBitmap),
  Sparse(EliasFanoRef<'a>),
}

/// Validate the full row even when only one offset will be probed.
fn posting(raw: &[u8]) -> Result<Posting<'_>> {
  let (codec, body) = version_and_codec(raw, "posting shard")?;
  match codec {
    CODEC_ROARING => {
      let mut rest = body;
      let bitmap = RoaringBitmap::deserialize_from(&mut rest)?;
      if !rest.is_empty() {
        return Err(Error::CorruptRow("posting shard trailing bytes"));
      }
      check_offset(bitmap.max().map(u64::from))?;
      Ok(Posting::Bitmap(bitmap))
    }
    CODEC_ELIAS_FANO => {
      let ef =
        EliasFanoRef::from_bytes(body).map_err(|_| Error::CorruptRow("eliasfano posting shard"))?;
      // from_bytes validates monotonicity, so the last offset bounds every cast.
      check_offset(ef.max_val())?;
      Ok(Posting::Sparse(ef))
    }
    _ => Err(Error::UnsupportedCodec(codec)),
  }
}

fn check_offset(max: Option<u64>) -> Result<()> {
  if max.is_some_and(|offset| offset >= CHUNK_DOC_CNT) {
    return Err(Error::CorruptRow("posting shard document offset"));
  }
  Ok(())
}

/// Intersect a stored shard without expanding sparse postings into a second bitmap.
pub(crate) fn intersect_chunk(candidate: &mut RoaringBitmap, raw: &[u8]) -> Result<()> {
  match posting(raw)? {
    Posting::Bitmap(bitmap) => *candidate &= bitmap,
    Posting::Sparse(ef) => *candidate = intersect_sparse(candidate, ef),
  }
  Ok(())
}

fn intersect_sparse(candidate: &RoaringBitmap, ef: EliasFanoRef<'_>) -> RoaringBitmap {
  // A select-index seek costs several sequential comparisons. Use it only
  // when there are enough postings to skip per surviving candidate.
  const SEEK_RATIO: u64 = 8;
  let count = candidate.len();
  let len = ef.len() as u64;
  if count > len {
    return ef
      .iter()
      .map(|x| x as u32)
      .filter(|&x| candidate.contains(x))
      .collect();
  }
  let mut out = RoaringBitmap::new();
  let mut it = candidate.iter();
  if count <= len / SEEK_RATIO {
    while let Some(x) = it.next() {
      let Some((_, next)) = ef.next_geq(u64::from(x)) else {
        break;
      };
      if next == u64::from(x) {
        out.insert(x);
      } else {
        it.advance_to(next as u32);
      }
    }
  } else {
    let mut current = it.next();
    for doc in ef.iter() {
      let x = doc as u32;
      while current.is_some_and(|v| v < x) {
        current = it.next();
      }
      let Some(v) = current else { break };
      if v == x {
        out.insert(x);
        current = it.next();
      }
    }
  }
  out
}

/// Encodes one stored `tsvector`.
pub fn encode_vector(vector: &TsVector) -> Result<Vec<u8>> {
  let body = vector.encode()?;
  let mut out = Vec::with_capacity(2 + body.len());
  out.push(ROW_VERSION);
  out.push(CODEC_ROARING);
  out.extend_from_slice(&body);
  Ok(out)
}

/// Decodes one stored `tsvector`.
pub fn decode_vector(raw: &[u8]) -> Result<TsVector> {
  let (codec, body) = version_and_codec(raw, "document vector")?;
  if codec != CODEC_ROARING {
    return Err(Error::UnsupportedCodec(codec));
  }
  Ok(TsVector::decode(body)?)
}

/// Encodes one document row: version, inlined length and required handle.
pub fn encode_doc(doc_len: u32, handle: &Handle) -> Vec<u8> {
  let handle_raw = encode_handle(handle);
  let mut out = Vec::with_capacity(5 + handle_raw.len());
  out.push(ROW_VERSION);
  out.extend_from_slice(&doc_len.to_be_bytes());
  out.extend_from_slice(&handle_raw);
  out
}

/// Decodes one document row.
pub fn decode_doc(raw: &[u8]) -> Result<(u32, Handle)> {
  let (&version, rest) = raw.split_first().ok_or(Error::CorruptRow("document row"))?;
  if version != ROW_VERSION {
    return Err(Error::CorruptRow("document row version"));
  }
  let len_raw: [u8; 4] = rest
    .get(..4)
    .and_then(|slice| slice.try_into().ok())
    .ok_or(Error::CorruptRow("document row length"))?;
  let body = rest
    .get(4..)
    .ok_or(Error::CorruptRow("document row handle"))?;
  Ok((u32::from_be_bytes(len_raw), decode_handle(body)?))
}

/// Number of indexed positions of one tokenized vector.
pub fn doc_len(vector: &TsVector) -> u32 {
  vector.lexeme_li().iter().fold(0_u32, |total, lexeme| {
    let freq = u32::try_from(lexeme.position_cnt())
      .unwrap_or(u32::MAX)
      .max(1);
    total.saturating_add(freq)
  })
}

/// Delta value byte marking a live posting.
pub const DELTA_INSERT: u8 = 0x01;
/// Delta value byte marking a tombstoned posting.
pub const DELTA_DELETE: u8 = 0x00;

/// Encodes one delta row value.
///
/// The generation, lexeme, shard and shard-local offset already live in the
/// delta key, so the value carries only the single operation byte.
pub fn encode_delta(op: i8) -> Vec<u8> {
  vec![if op == DELTA_LIVE {
    DELTA_INSERT
  } else {
    DELTA_DELETE
  }]
}

/// Decodes one delta row value into whether it inserts a live posting.
///
/// The value must be exactly one known operation byte; a missing, trailing or
/// unknown byte is rejected instead of being guessed.
pub fn decode_delta(raw: &[u8]) -> Result<bool> {
  match raw {
    [DELTA_INSERT] => Ok(true),
    [DELTA_DELETE] => Ok(false),
    [_] => Err(Error::CorruptRow("delta operation")),
    _ => Err(Error::CorruptRow("delta value length")),
  }
}

/// Splits one versioned value into its codec tag and payload.
fn version_and_codec<'a>(raw: &'a [u8], row: &'static str) -> Result<(u8, &'a [u8])> {
  let (&version, rest) = raw.split_first().ok_or(Error::CorruptRow(row))?;
  if version != ROW_VERSION {
    return Err(Error::CorruptRow(row));
  }
  let (&codec, body) = rest.split_first().ok_or(Error::CorruptRow(row))?;
  Ok((codec, body))
}

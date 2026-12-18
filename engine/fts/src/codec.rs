//! Versioned value codecs of the sharded GIN rows.
//!
//! Every posting shard, document row and stored vector starts with an explicit
//! version byte, and the two large payloads also carry a codec tag. A reader
//! therefore never has to guess how a row was produced and can reject an
//! unknown encoding instead of mis-decoding it.

use std::io::Cursor;

use anydb_fts_core::TsVector;
use anydb_index::Handle;
use roaring::RoaringBitmap;

use crate::{
  error::{Error, Result},
  key::{DELTA_LIVE, decode_handle, encode_handle},
};

/// Current on-disk version of every GIN value row.
pub const ROW_VERSION: u8 = 1;

/// Codec tag of a plain `roaring` posting shard.
pub const CODEC_ROARING: u8 = 0;
/// Codec tag of a posting shard that also carries term frequencies.
pub const CODEC_ROARING_TF: u8 = 1;
/// Codec tag of a block-max posting shard.
pub const CODEC_BLOCK_MAX: u8 = 2;

/// Encodes one compressed posting shard.
pub fn encode_chunk(bitmap: &RoaringBitmap) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(2 + bitmap.serialized_size());
  out.push(ROW_VERSION);
  out.push(CODEC_ROARING);
  bitmap.serialize_into(&mut out)?;
  Ok(out)
}

/// Decodes one compressed posting shard.
pub fn decode_chunk(raw: &[u8]) -> Result<RoaringBitmap> {
  let (codec, body) = version_and_codec(raw, "posting shard")?;
  match codec {
    CODEC_ROARING => Ok(RoaringBitmap::deserialize_from(body)?),
    CODEC_ROARING_TF | CODEC_BLOCK_MAX => Err(Error::UnsupportedCodec(codec)),
    _ => Err(Error::UnsupportedCodec(codec)),
  }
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

/// Encodes one document row: version, inlined length and optional handle.
///
/// A direct-int index derives the handle from the document number, so it omits
/// the handle bytes and keeps only the length.
pub fn encode_doc(doc_len: u32, handle: Option<&Handle>) -> Vec<u8> {
  let mut out = Vec::with_capacity(5 + 9);
  out.push(ROW_VERSION);
  out.extend_from_slice(&doc_len.to_be_bytes());
  if let Some(handle) = handle {
    out.extend_from_slice(&encode_handle(handle));
  }
  out
}

/// Decodes one document row.
pub fn decode_doc(raw: &[u8]) -> Result<(u32, Option<Handle>)> {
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
  let handle = if body.is_empty() {
    None
  } else {
    Some(decode_handle(body)?)
  };
  Ok((u32::from_be_bytes(len_raw), handle))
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

/// Live and dead document offsets carried by one delta row.
///
/// A delta row belongs to exactly one `(generation, lexeme, shard)`, so the
/// key already names those coordinates and the value holds only the two offset
/// bitmaps that row contributes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeltaChunk {
  /// Document offsets inserted by this delta.
  pub live: RoaringBitmap,
  /// Document offsets tombstoned by this delta.
  pub dead: RoaringBitmap,
}

impl DeltaChunk {
  /// Records one live or dead document offset.
  ///
  /// The opposite set is cleared so a re-inserted direct document number is
  /// not shadowed by its earlier tombstone in the same generation.
  pub fn record(&mut self, op: i8, offset: u32) {
    if op == DELTA_LIVE {
      self.dead.remove(offset);
      self.live.insert(offset);
    } else {
      self.live.remove(offset);
      self.dead.insert(offset);
    }
  }

  /// Overlays the delta onto one shard bitmap; a tombstone always wins.
  pub fn apply(&self, bitmap: &mut RoaringBitmap) {
    *bitmap |= &self.live;
    *bitmap -= &self.dead;
  }

  /// Merges a newer generation of the same key into this one.
  ///
  /// A newer live offset resurrects an older tombstone and a newer tombstone
  /// kills an older live offset, so a delete followed by a re-insert of the
  /// same direct document number resolves to the newest operation.
  pub fn merge(&mut self, newer: &Self) {
    self.live |= &newer.live;
    self.live -= &newer.dead;
    self.dead |= &newer.dead;
    self.dead -= &newer.live;
  }

  /// Encodes `version | u32_le(live_len) | live | dead`.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let live_len = u32::try_from(self.live.serialized_size())
      .map_err(|_| Error::CorruptRow("delta live length"))?;
    let mut out = Vec::with_capacity(5 + self.live.serialized_size() + self.dead.serialized_size());
    out.push(ROW_VERSION);
    out.extend_from_slice(&live_len.to_le_bytes());
    self.live.serialize_into(&mut out)?;
    self.dead.serialize_into(&mut out)?;
    Ok(out)
  }

  /// Decodes one delta value.
  ///
  /// The live bitmap carries its own byte length, so an out-of-range length and
  /// a trailing byte after the dead bitmap are both rejected instead of being
  /// silently truncated.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let (&version, rest) = raw.split_first().ok_or(Error::CorruptRow("delta value"))?;
    if version != ROW_VERSION {
      return Err(Error::CorruptRow("delta value version"));
    }
    let len_raw: [u8; 4] = rest
      .get(..4)
      .and_then(|slice| slice.try_into().ok())
      .ok_or(Error::CorruptRow("delta live length"))?;
    let live_len = usize::try_from(u32::from_le_bytes(len_raw))
      .map_err(|_| Error::CorruptRow("delta live length"))?;
    let body = rest.get(4..).ok_or(Error::CorruptRow("delta body"))?;
    let (live_raw, dead_raw) = body
      .split_at_checked(live_len)
      .ok_or(Error::CorruptRow("delta live length"))?;
    Ok(Self {
      live: decode_bitmap(live_raw, "delta live bitmap")?,
      dead: decode_bitmap(dead_raw, "delta dead bitmap")?,
    })
  }
}

/// Decodes one bitmap that must consume its slice exactly.
fn decode_bitmap(raw: &[u8], row: &'static str) -> Result<RoaringBitmap> {
  let mut cursor = Cursor::new(raw);
  let bitmap = RoaringBitmap::deserialize_from(&mut cursor)?;
  if cursor.position() != raw.len() as u64 {
    return Err(Error::CorruptRow(row));
  }
  Ok(bitmap)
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

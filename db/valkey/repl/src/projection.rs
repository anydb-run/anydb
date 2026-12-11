//! Value projections shared by the outbound CDC encoder.
//!
//! JSON documents, HyperLogLog sketches and stream identifiers use private
//! store or engine representations that Valkey clients do not understand.
//! Every projection here renders the canonical wire form and rejects an
//! unknown encoding instead of forwarding opaque bytes.

use core::mem::size_of;

use anydb_base::JsonbRef;
use anydb_valkey_proto::{RespFrame, RespVersion, encode_vec};
use anydb_valkey_store::{HLL_DENSE_BYTES, HLL_ENC_DENSE, HLL_ENC_SPARSE, HLL_REG_CNT, ValkeyMeta};
use itoa::Buffer;

use crate::error::{Error, Result};

/// Largest register value of one HyperLogLog sketch.
const HLL_REG_MAX: u8 = 63;
/// Magic prefix of the Valkey dense HyperLogLog string form.
const HLL_MAGIC: &[u8; 4] = b"HYLL";
/// Dense encoding tag of the Valkey HyperLogLog string form.
const HLL_DENSE_TAG: u8 = 0;
/// Header width of the Valkey HyperLogLog string form.
const HLL_WIRE_HEADER_LEN: usize = 16;
/// High bit of the little-endian cached-cardinality word marking it invalid.
const HLL_CACHE_INVALID: u64 = 1_u64 << 63;
/// Width of one decimal stream identifier text (`ms-seq`).
pub(crate) const STREAM_ID_TEXT_MAX: usize = 41;

/// Encodes one command and appends it to the outbound frame list.
pub(crate) fn push_command(
  frame_li: &mut Vec<Vec<u8>>,
  arg_li: &[&[u8]],
  version: RespVersion,
) -> Result<()> {
  let element_li = arg_li
    .iter()
    .map(|arg| RespFrame::Bulk(Some(*arg)))
    .collect();
  let frame = RespFrame::Array(Some(element_li));
  frame_li.push(encode_vec(&frame, version)?);
  Ok(())
}

/// Renders one unsigned integer as decimal bytes.
pub(crate) fn decimal(value: u64) -> Vec<u8> {
  let mut text = Buffer::new();
  text.format(value).as_bytes().to_vec()
}

/// Renders one signed integer as decimal bytes.
pub(crate) fn decimal_i64(value: i64) -> Vec<u8> {
  let mut text = Buffer::new();
  text.format(value).as_bytes().to_vec()
}

/// Renders one binary JSONB document as canonical UTF-8 JSON text.
pub(crate) fn json_text(raw: &[u8]) -> Result<Vec<u8>> {
  let doc = JsonbRef::from_bytes(raw).ok_or(Error::Corrupt)?;
  let mut text = String::with_capacity(raw.len());
  doc.write_json_string(&mut text);
  Ok(text.into_bytes())
}

/// Renders one inline HyperLogLog sketch as the Valkey 9 dense string form.
///
/// The wire form starts with the 16-byte `HYLL` header and continues with the
/// 12,288-byte packed six-bit register array. A sparse sketch is expanded to
/// the same dense register array first, so a subscriber always receives the
/// standard representation.
pub(crate) fn hll_wire(meta: &ValkeyMeta) -> Result<Vec<u8>> {
  let dense = match meta.encoding_tag() {
    HLL_ENC_DENSE => {
      if meta.ext_header.len() != HLL_DENSE_BYTES {
        return Err(Error::Corrupt);
      }
      meta.ext_header.clone()
    }
    HLL_ENC_SPARSE => hll_sparse_dense(&meta.ext_header)?,
    _ => return Err(Error::Corrupt),
  };
  let mut wire = Vec::with_capacity(HLL_WIRE_HEADER_LEN + HLL_DENSE_BYTES);
  wire.extend_from_slice(HLL_MAGIC);
  wire.push(HLL_DENSE_TAG);
  wire.extend_from_slice(&[0_u8; 3]);
  wire.extend_from_slice(&HLL_CACHE_INVALID.to_le_bytes());
  wire.extend_from_slice(&dense);
  Ok(wire)
}

/// Expands one sparse HyperLogLog sketch into packed dense registers.
fn hll_sparse_dense(raw: &[u8]) -> Result<Vec<u8>> {
  let cnt_raw: [u8; 4] = raw
    .get(..4)
    .ok_or(Error::Corrupt)?
    .try_into()
    .map_err(|_| Error::Corrupt)?;
  let cnt = usize::try_from(u32::from_be_bytes(cnt_raw)).map_err(|_| Error::Corrupt)?;
  let expected = cnt
    .checked_mul(3)
    .and_then(|value| value.checked_add(4))
    .ok_or(Error::Corrupt)?;
  if raw.len() != expected {
    return Err(Error::Corrupt);
  }
  let mut register = vec![0_u8; HLL_REG_CNT];
  let mut prior = None;
  for chunk in raw.get(4..).ok_or(Error::Corrupt)?.as_chunks::<3>().0 {
    let index = u16::from_be_bytes([chunk[0], chunk[1]]);
    let value = chunk[2];
    if usize::from(index) >= HLL_REG_CNT || value == 0 || value > HLL_REG_MAX {
      return Err(Error::Corrupt);
    }
    if prior.is_some_and(|prior: u16| prior >= index) {
      return Err(Error::Corrupt);
    }
    prior = Some(index);
    register[usize::from(index)] = value;
  }
  Ok(hll_pack_dense(&register))
}

/// Packs one register array into six-bit dense HyperLogLog bytes.
fn hll_pack_dense(register: &[u8]) -> Vec<u8> {
  let mut out = vec![0_u8; HLL_DENSE_BYTES];
  for (index, &value) in register.iter().enumerate() {
    if value != 0 {
      hll_dense_set(&mut out, index, value);
    }
  }
  out
}

/// Writes one six-bit dense HyperLogLog register.
fn hll_dense_set(raw: &mut [u8], index: usize, value: u8) {
  let bit = index * 6;
  let byte = bit / 8;
  let shift = bit % 8;
  let value = u16::from(value & 0x3F);
  if let Some(slot) = raw.get_mut(byte) {
    *slot &= !((0x3F_u16 << shift) as u8);
    *slot |= (value << shift) as u8;
  }
  let high = 8 - shift;
  if let Some(slot) = raw.get_mut(byte + 1) {
    *slot &= !((0x3F_u16 >> high) as u8);
    *slot |= (value >> high) as u8;
  }
}

/// Renders one 16-byte ordered stream identifier as `ms-seq` text.
///
/// The caller supplies the 41-byte stack buffer, so a maximal identifier never
/// truncates and formatting never allocates.
pub(crate) fn stream_id_text<'a>(
  payload: &[u8],
  buf: &'a mut [u8; STREAM_ID_TEXT_MAX],
) -> Result<&'a [u8]> {
  if payload.len() != 2 * size_of::<u64>() {
    return Err(Error::Corrupt);
  }
  let (ms_raw, seq_raw) = payload.split_at(size_of::<u64>());
  let mut text = Buffer::new();
  let ms = text.format(read_be_u64(ms_raw)?);
  let mut len = ms.len();
  buf
    .get_mut(..len)
    .ok_or(Error::Corrupt)?
    .copy_from_slice(ms.as_bytes());
  *buf.get_mut(len).ok_or(Error::Corrupt)? = b'-';
  len += 1;
  let seq = text.format(read_be_u64(seq_raw)?);
  let end = len.checked_add(seq.len()).ok_or(Error::Corrupt)?;
  buf
    .get_mut(len..end)
    .ok_or(Error::Corrupt)?
    .copy_from_slice(seq.as_bytes());
  Ok(&buf[..end])
}

/// Reads one big-endian 64-bit integer.
pub(crate) fn read_be_u64(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw
    .try_into()
    .map_err(|_| Error::Protocol("truncated 64-bit row field"))?;
  Ok(u64::from_be_bytes(bytes))
}

/// Reads one big-endian 32-bit integer.
pub(crate) fn read_be_u32(raw: &[u8]) -> Result<u32> {
  let bytes: [u8; 4] = raw
    .try_into()
    .map_err(|_| Error::Protocol("truncated 32-bit row field"))?;
  Ok(u32::from_be_bytes(bytes))
}

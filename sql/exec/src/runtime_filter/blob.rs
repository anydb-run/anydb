//! Serialized runtime-filter and sorted-run digest blob codecs.

use xor_filter::{Bf8Ref, FastLocalBloomRef, RangeDigest, RangeDigestRef};

use super::{BLOB_BF8, BLOB_BLOOM, BLOB_RANGE, ByteSink};

/// Probes a serialized filter blob; `None` means the blob is unusable.
///
/// The caller must verify the enclosing CRC32 first: the borrowed `Ref` types
/// validate layout only, not fingerprint integrity.
pub fn probe_blob(blob: &[u8], hash: u64) -> Option<bool> {
  let tag = *blob.first()?;
  let rest = blob.get(1..)?;
  match tag {
    BLOB_BLOOM => {
      let seed = read_u64(rest, 0)?;
      let block_n = read_u32(rest, 8)?;
      let len = read_u32(rest, 12)? as usize;
      let end = 16usize.checked_add(len)?;
      let data = rest.get(16..end)?;
      let filter = FastLocalBloomRef::from_parts(seed, block_n, data).ok()?;
      Some(filter.contains(hash))
    }
    BLOB_BF8 => {
      let n = read_u32(rest, 0)?;
      let seed = read_u64(rest, 4)?;
      let seg_len = read_u32(rest, 12)?;
      let seg_count_len = read_u32(rest, 16)?;
      let len = read_u32(rest, 20)? as usize;
      let end = 24usize.checked_add(len)?;
      let data = rest.get(24..end)?;
      let filter = Bf8Ref::from_parts(n, seed, seg_len, seg_count_len, data).ok()?;
      Some(filter.contains(hash))
    }
    _ => None,
  }
}

/// Probes a serialized sorted-run digest with one memcomparable key prefix.
pub fn probe_range_blob(blob: &[u8], key: &[u8]) -> Option<bool> {
  if *blob.first()? != BLOB_RANGE {
    return None;
  }
  let rest = blob.get(1..)?;
  let max_len = *rest.first()?;
  let seed = read_u64(rest, 1)?;
  let block_n = read_u32(rest, 9)?;
  let len = read_u32(rest, 13)? as usize;
  let end = 17usize.checked_add(len)?;
  let data = rest.get(17..end)?;
  let digest = RangeDigestRef::from_parts(seed, block_n, max_len, data).ok()?;
  Some(digest.contains_prefix(key))
}

/// Serializes a sorted-run digest for one sealed spill run.
pub fn range_blob(digest: &RangeDigest) -> Vec<u8> {
  let desc = digest.desc();
  let data = digest.as_bytes();
  let mut out = Vec::with_capacity(17 + data.len());
  out.push_byte(BLOB_RANGE);
  out.push_byte(digest.max_len());
  out.push_slice(&desc.seed.to_le_bytes());
  out.push_slice(&desc.block_n.to_le_bytes());
  out.push_slice(&(data.len() as u32).to_le_bytes());
  out.push_slice(data);
  out
}

fn read_u32(raw: &[u8], offset: usize) -> Option<u32> {
  raw
    .get(offset..offset + 4)
    .and_then(|slice| <[u8; 4]>::try_from(slice).ok())
    .map(u32::from_le_bytes)
}

fn read_u64(raw: &[u8], offset: usize) -> Option<u64> {
  raw
    .get(offset..offset + 8)
    .and_then(|slice| <[u8; 8]>::try_from(slice).ok())
    .map(u64::from_le_bytes)
}

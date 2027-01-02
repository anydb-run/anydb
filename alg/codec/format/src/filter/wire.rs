//! Zero-copy, zero-allocation CRC32C-verified wire encoding and decoding for chunked `AFLT` filters.

use core::{cmp::Ordering, mem::size_of};

use xor_filter::{DEFAULT_BITS_PER_KEY, Desc, FastLocalBloomBuilder, RangeDigestRef};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U16, U32},
};

use super::{
  FilterKeyDomain, FilterPolicy, SMALL_FILTER_KEY_LIMIT, SstFilterBuilder,
  section::{
    FilterKind, OwnedChunk, decode_filter_section, decode_filter_section_owned,
    decode_range_digest, decode_range_digest_owned, encode_filter_section, encode_range_digest,
  },
};
use crate::{
  codec::{checked_u32, crc32c},
  error::{FormatErr, FormatResult},
  sst::FORMAT_VER,
};

/// Explicit SST filter frame magic bytes (`AFLT`).
pub const FILTER_MAGIC: [u8; 4] = *b"AFLT";
/// Fixed filter header length (`magic(4) + ver(2) + flags(1) + key_domain(1) + chunk_cnt(4)`).
pub const FILTER_HEADER_LEN: usize = 12;

pub(crate) const FLAG_HAS_BOUNDS: u8 = 1 << 0;
pub(crate) const FLAG_HAS_RANGE_DIGEST: u8 = 1 << 1;
pub(crate) const FLAG_OMITTED: u8 = 1 << 2;
const KNOWN_FLAGS: u8 = FLAG_HAS_BOUNDS | FLAG_HAS_RANGE_DIGEST | FLAG_OMITTED;
const FILTER_CRC_LEN: usize = 4;

/// Zero-copy, zero-allocation view over a CRC32C-verified, uncompressed SST filter frame.
#[derive(Debug, Clone, Copy)]
pub struct SstFilterRef<'a> {
  raw: &'a [u8],
  body_end: usize,
  chunk_cnt: usize,
  has_bounds: bool,
  has_range: bool,
  omitted: bool,
  key_domain: FilterKeyDomain,
}

const _: () = assert!(size_of::<SstFilterRef<'_>>() <= 48);

pub(crate) struct DecodedFilterOwned {
  pub(crate) omitted: bool,
  pub(crate) has_bounds: bool,
  pub(crate) has_range: bool,
  pub(crate) key_domain: FilterKeyDomain,
  pub(crate) chunk_li: Vec<OwnedChunk>,
}

struct ChunkBounds<'a> {
  first_key: &'a [u8],
  last_key: &'a [u8],
  sec_off: usize,
}

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct FilterHeader {
  magic: [u8; 4],
  ver: U16,
  flags: u8,
  key_domain: u8,
  chunk_cnt: U32,
}

const _: () = assert!(size_of::<FilterHeader>() == FILTER_HEADER_LEN);

struct ParsedHeader {
  body_end: usize,
  chunk_cnt: usize,
  data_start: usize,
  has_bounds: bool,
  has_range: bool,
  omitted: bool,
  key_domain: FilterKeyDomain,
}

fn parse_header_fields(hdr_bytes: &[u8]) -> FormatResult<(u8, FilterKeyDomain, usize)> {
  let Ok((hdr, _)) = FilterHeader::ref_from_prefix(hdr_bytes) else {
    return Err(FormatErr::Truncated);
  };
  if hdr.magic != FILTER_MAGIC {
    return Err(FormatErr::BadMagic);
  }
  let ver = hdr.ver.get();
  if ver != FORMAT_VER {
    return Err(FormatErr::UnsupportedVer(ver));
  }
  if hdr.flags & !KNOWN_FLAGS != 0 {
    return Err(FormatErr::InvalidBlock(
      format!("unknown filter flags {:#x}", hdr.flags).into(),
    ));
  }
  let key_domain = FilterKeyDomain::from_tag(hdr.key_domain)?;
  let chunk_cnt = hdr.chunk_cnt.get() as usize;
  Ok((hdr.flags, key_domain, chunk_cnt))
}

/// Validates an `AFLT` header prefix (`>= FILTER_HEADER_LEN` bytes) and returns its [`FilterKeyDomain`].
pub fn parse_filter_header_key_domain(hdr: &[u8]) -> FormatResult<FilterKeyDomain> {
  let (_, key_domain, _) = parse_header_fields(hdr)?;
  Ok(key_domain)
}

fn parse_header(raw: &[u8], verify_crc: bool) -> FormatResult<ParsedHeader> {
  let Some((body, crc_tail)) = raw.split_last_chunk::<FILTER_CRC_LEN>() else {
    return Err(FormatErr::Truncated);
  };
  if body.len() < FILTER_HEADER_LEN {
    return Err(FormatErr::Truncated);
  }
  let body_end = body.len();
  if verify_crc {
    let expected = u32::from_le_bytes(*crc_tail);
    let actual = crc32c(body);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
  }
  let (flags, key_domain, chunk_cnt) = parse_header_fields(raw)?;
  let has_bounds = flags & FLAG_HAS_BOUNDS != 0;
  let has_range = flags & FLAG_HAS_RANGE_DIGEST != 0;
  let omitted = flags & FLAG_OMITTED != 0;
  if omitted && chunk_cnt != 0 {
    return Err(FormatErr::InvalidBlock(Box::from(
      "omitted filter must contain zero chunks",
    )));
  }
  let table_bytes = chunk_cnt
    .checked_mul(4)
    .ok_or_else(|| FormatErr::InvalidBlock(Box::from("filter chunk table overflow")))?;
  let data_start = FILTER_HEADER_LEN
    .checked_add(table_bytes)
    .ok_or(FormatErr::Truncated)?;
  if data_start > body_end {
    return Err(FormatErr::Truncated);
  }
  if chunk_cnt == 0 && data_start != body_end {
    return Err(FormatErr::InvalidBlock(Box::from(
      "trailing bytes in empty filter frame",
    )));
  }
  Ok(ParsedHeader {
    body_end,
    chunk_cnt,
    data_start,
    has_bounds,
    has_range,
    omitted,
    key_domain,
  })
}

fn chunk_span(
  raw: &[u8],
  body_end: usize,
  chunk_cnt: usize,
  idx: usize,
) -> FormatResult<(usize, usize)> {
  if idx >= chunk_cnt {
    return Err(FormatErr::InvalidBlock(Box::from(
      "filter chunk index out of range",
    )));
  }
  let min_off = FILTER_HEADER_LEN + chunk_cnt * 4;
  let table_bytes = raw
    .get(FILTER_HEADER_LEN..min_off)
    .ok_or(FormatErr::Truncated)?;
  let Ok(table) = <[U32]>::ref_from_bytes(table_bytes) else {
    return Err(FormatErr::Truncated);
  };
  let off = table[idx].get() as usize;
  let end = if idx + 1 < chunk_cnt {
    table[idx + 1].get() as usize
  } else {
    body_end
  };
  if off < min_off || off > end || end > body_end {
    return Err(FormatErr::InvalidBlock(Box::from(
      "invalid filter chunk offset table",
    )));
  }
  Ok((off, end))
}

fn validate_chunk_bounds(
  key_domain: FilterKeyDomain,
  prev_last: Option<&[u8]>,
  fk: &[u8],
  lk: &[u8],
) -> FormatResult<()> {
  if key_domain == FilterKeyDomain::UserKeyPrefix && (fk.len() < 13 || lk.len() < 13) {
    return Err(FormatErr::InvalidBlock(Box::from(
      "UserKeyPrefix filter chunk bound shorter than 13-byte MVCC trailer",
    )));
  }
  if key_domain.cmp_keys(fk, lk) == Ordering::Greater {
    return Err(FormatErr::InvalidBlock(Box::from(
      "filter chunk bounds out of order",
    )));
  }
  if let Some(prev) = prev_last
    && key_domain.cmp_keys(prev, fk) != Ordering::Less
  {
    return Err(FormatErr::InvalidBlock(Box::from(
      "filter chunk ranges overlap or are unsorted",
    )));
  }
  Ok(())
}

impl<'a> SstFilterRef<'a> {
  /// Verifies CRC32C FIRST, then validates chunk offset table and sections with zero heap allocs.
  pub fn decode(raw: &'a [u8]) -> FormatResult<Self> {
    let hdr = parse_header(raw, true)?;
    let mut prev_last: Option<&'a [u8]> = None;
    let mut expected_off = hdr.data_start;
    for idx in 0..hdr.chunk_cnt {
      let (off, end) = chunk_span(raw, hdr.body_end, hdr.chunk_cnt, idx)?;
      if off != expected_off {
        return Err(FormatErr::InvalidBlock(Box::from(
          "non-contiguous filter chunk offset table",
        )));
      }
      expected_off = end;
      let chunk = &raw[off..end];
      let mut pos = 0_usize;
      if hdr.has_bounds {
        let fk = read_len_prefixed(chunk, &mut pos)?;
        let lk = read_len_prefixed(chunk, &mut pos)?;
        validate_chunk_bounds(hdr.key_domain, prev_last, fk, lk)?;
        prev_last = Some(lk);
      }
      let _ = decode_filter_section(chunk, &mut pos)?;
      if hdr.has_range {
        let _ = decode_range_digest(chunk, &mut pos)?;
      }
      if pos != chunk.len() {
        return Err(FormatErr::InvalidBlock(Box::from(
          "trailing bytes in filter chunk",
        )));
      }
    }
    Ok(Self {
      raw,
      body_end: hdr.body_end,
      chunk_cnt: hdr.chunk_cnt,
      has_bounds: hdr.has_bounds,
      has_range: hdr.has_range,
      omitted: hdr.omitted,
      key_domain: hdr.key_domain,
    })
  }

  /// Creates a zero-allocation view over a frame already validated at cache admission.
  #[inline]
  pub fn from_verified(raw: &'a [u8]) -> FormatResult<Self> {
    let hdr = parse_header(raw, false)?;
    Ok(Self {
      raw,
      body_end: hdr.body_end,
      chunk_cnt: hdr.chunk_cnt,
      has_bounds: hdr.has_bounds,
      has_range: hdr.has_range,
      omitted: hdr.omitted,
      key_domain: hdr.key_domain,
    })
  }

  /// Returns `true` when this filter was intentionally omitted for a small SST.
  #[inline]
  pub const fn is_omitted(&self) -> bool {
    self.omitted
  }

  /// Returns the self-describing point-hash key domain recorded in the `AFLT` header.
  #[inline]
  pub const fn key_domain(&self) -> FilterKeyDomain {
    self.key_domain
  }

  /// Number of independent filter chunks in this frame.
  #[inline]
  pub const fn chunk_cnt(&self) -> usize {
    self.chunk_cnt
  }

  #[inline]
  fn chunk_slice(&self, idx: usize) -> Option<&'a [u8]> {
    let (off, end) = chunk_span(self.raw, self.body_end, self.chunk_cnt, idx).ok()?;
    self.raw.get(off..end)
  }

  #[inline]
  fn chunk_bounds_and_sec_off(&self, idx: usize) -> FormatResult<ChunkBounds<'a>> {
    let chunk = self
      .chunk_slice(idx)
      .ok_or_else(|| FormatErr::InvalidBlock(Box::from("filter chunk index out of range")))?;
    if !self.has_bounds {
      return Ok(ChunkBounds {
        first_key: &[],
        last_key: &[],
        sec_off: 0,
      });
    }
    let mut pos = 0_usize;
    let first_key = read_len_prefixed(chunk, &mut pos)?;
    let last_key = read_len_prefixed(chunk, &mut pos)?;
    Ok(ChunkBounds {
      first_key,
      last_key,
      sec_off: pos,
    })
  }

  #[inline]
  fn chunk_sec_may_contain(&self, idx: usize, sec_off: usize, hash: u64) -> bool {
    let Some(chunk) = self.chunk_slice(idx) else {
      return true;
    };
    let mut pos = sec_off;
    let Ok(inner) = decode_filter_section(chunk, &mut pos) else {
      return true;
    };
    inner.may_contain_hash(hash)
  }

  /// Returns the algorithm tag of the first chunk, or [`FilterKind::Empty`] when empty/omitted.
  #[inline]
  pub fn kind(&self) -> FilterKind {
    self.chunk_kind(0).unwrap_or(FilterKind::Empty)
  }

  /// Returns the algorithm tag of chunk `idx`.
  #[inline]
  pub fn chunk_kind(&self, idx: usize) -> Option<FilterKind> {
    let chunk = self.chunk_slice(idx)?;
    let mut pos = self.chunk_bounds_and_sec_off(idx).ok()?.sec_off;
    let inner = decode_filter_section(chunk, &mut pos).ok()?;
    Some(inner.kind())
  }

  /// Returns the zero-copy [`RangeDigestRef`] attached to chunk `idx`, if present.
  #[inline]
  pub fn chunk_range_digest(&self, idx: usize) -> Option<RangeDigestRef<'a>> {
    if !self.has_range {
      return None;
    }
    let chunk = self.chunk_slice(idx)?;
    let mut pos = self.chunk_bounds_and_sec_off(idx).ok()?.sec_off;
    let _ = decode_filter_section(chunk, &mut pos).ok()?;
    decode_range_digest(chunk, &mut pos).ok()?
  }

  /// Probes a precomputed `ihash::hash64` value with zero false negatives.
  #[inline]
  pub fn may_contain_hash(&self, hash: u64) -> bool {
    if self.omitted {
      return true;
    }
    for idx in 0..self.chunk_cnt {
      let Ok(bounds) = self.chunk_bounds_and_sec_off(idx) else {
        return true;
      };
      if self.chunk_sec_may_contain(idx, bounds.sec_off, hash) {
        return true;
      }
    }
    false
  }

  /// Probes a raw key using `self.key_domain` hashing and `O(log C)` chunk narrowing.
  #[inline]
  pub fn may_contain(&self, key: &[u8]) -> bool {
    if self.omitted {
      return true;
    }
    if self.chunk_cnt == 0 {
      return false;
    }
    let hash = self.key_domain.hash_key(key);
    if !self.has_bounds {
      return self.may_contain_hash(hash);
    }
    let mut lo = 0_usize;
    let mut hi = self.chunk_cnt;
    while lo < hi {
      let mid = lo + (hi - lo) / 2;
      let Ok(bounds) = self.chunk_bounds_and_sec_off(mid) else {
        return true;
      };
      if self.key_domain.cmp_keys(key, bounds.first_key) == Ordering::Less {
        hi = mid;
      } else if self.key_domain.cmp_keys(key, bounds.last_key) == Ordering::Greater {
        lo = mid + 1;
      } else {
        return self.chunk_sec_may_contain(mid, bounds.sec_off, hash);
      }
    }
    false
  }

  /// Probes whether any chunk overlapping `[prefix, end)` may contain `prefix` (`hash64(prefix)`).
  ///
  /// Uses `O(log C)` binary search on chunk `last_key >= prefix` when bounds are present.
  #[inline]
  pub fn may_contain_prefix_hash(&self, prefix: &[u8], end: &[u8], prefix_hash: u64) -> bool {
    if self.omitted {
      return true;
    }
    if self.chunk_cnt == 0 {
      return false;
    }
    if !self.has_bounds {
      return self.may_contain_hash(prefix_hash);
    }
    let mut lo = 0_usize;
    let mut hi = self.chunk_cnt;
    while lo < hi {
      let mid = lo + (hi - lo) / 2;
      let Ok(bounds) = self.chunk_bounds_and_sec_off(mid) else {
        return true;
      };
      if self.key_domain.split_key(bounds.last_key) < prefix {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    for idx in lo..self.chunk_cnt {
      let Ok(bounds) = self.chunk_bounds_and_sec_off(idx) else {
        return true;
      };
      if !end.is_empty() && self.key_domain.split_key(bounds.first_key) >= end {
        break;
      }
      if self.chunk_sec_may_contain(idx, bounds.sec_off, prefix_hash) {
        return true;
      }
    }
    false
  }

  /// Probes whether any chunk may contain keys starting with `prefix`.
  pub fn may_contain_prefix(&self, prefix: &[u8]) -> bool {
    if self.omitted {
      return true;
    }
    if self.chunk_cnt == 0 {
      return false;
    }
    for idx in 0..self.chunk_cnt {
      let matches = match self.chunk_range_digest(idx) {
        Some(digest) => digest.contains_prefix(prefix),
        None => true,
      };
      if matches {
        return true;
      }
    }
    false
  }

  /// Probes whether any chunk may contain keys in inclusive `[lo, hi]`.
  pub fn may_have_range(&self, lo: &[u8], hi: &[u8]) -> bool {
    self.omitted
      || self.key_domain.may_have_range(
        lo,
        hi,
        self.chunk_cnt,
        |idx| {
          if !self.has_bounds {
            return None;
          }
          let bounds = self.chunk_bounds_and_sec_off(idx).ok()?;
          Some((bounds.first_key, bounds.last_key))
        },
        |idx| self.chunk_range_digest(idx),
      )
  }
}

pub(crate) fn encode_filter_frame(
  omitted: bool,
  has_bounds: bool,
  has_range: bool,
  key_domain: FilterKeyDomain,
  chunks: &[OwnedChunk],
) -> FormatResult<Vec<u8>> {
  let mut flags = 0_u8;
  if omitted {
    flags |= FLAG_OMITTED;
  }
  if has_bounds {
    flags |= FLAG_HAS_BOUNDS;
  }
  if has_range {
    flags |= FLAG_HAS_RANGE_DIGEST;
  }
  let chunk_cnt = checked_u32(chunks.len())?;
  let table_start = FILTER_HEADER_LEN;
  let data_start = table_start + chunks.len() * 4;
  let hdr = FilterHeader {
    magic: FILTER_MAGIC,
    ver: U16::new(FORMAT_VER),
    flags,
    key_domain: key_domain as u8,
    chunk_cnt: U32::new(chunk_cnt),
  };
  let mut out = Vec::with_capacity(data_start + 64);
  out.extend_from_slice(hdr.as_bytes());
  out.resize(data_start, 0);

  for (idx, chunk) in chunks.iter().enumerate() {
    let chunk_off = checked_u32(out.len())?;
    let slot = table_start + idx * 4;
    out[slot..slot + 4].copy_from_slice(&chunk_off.to_le_bytes());
    if has_bounds {
      write_len_prefixed(&mut out, &chunk.first_key)?;
      write_len_prefixed(&mut out, &chunk.last_key)?;
    }
    encode_filter_section(&mut out, &chunk.inner)?;
    if has_range {
      encode_range_digest(&mut out, chunk.range_digest.as_ref())?;
    }
  }
  let sum = crc32c(&out);
  out.extend_from_slice(&sum.to_le_bytes());
  Ok(out)
}

pub(crate) fn decode_filter_frame_owned(raw: &[u8]) -> FormatResult<DecodedFilterOwned> {
  let hdr = parse_header(raw, true)?;
  let mut chunk_li = Vec::with_capacity(hdr.chunk_cnt.min(1024));
  let mut expected_off = hdr.data_start;
  let mut prev_last: Option<&[u8]> = None;

  for idx in 0..hdr.chunk_cnt {
    let (off, end) = chunk_span(raw, hdr.body_end, hdr.chunk_cnt, idx)?;
    if off != expected_off {
      return Err(FormatErr::InvalidBlock(Box::from(
        "non-contiguous filter chunk offset table",
      )));
    }
    expected_off = end;
    let chunk = &raw[off..end];
    let mut pos = 0_usize;
    let (first_key, last_key) = if hdr.has_bounds {
      let fk = read_len_prefixed(chunk, &mut pos)?;
      let lk = read_len_prefixed(chunk, &mut pos)?;
      validate_chunk_bounds(hdr.key_domain, prev_last, fk, lk)?;
      prev_last = Some(lk);
      (fk.to_vec(), lk.to_vec())
    } else {
      (Vec::new(), Vec::new())
    };
    let inner = decode_filter_section_owned(chunk, &mut pos)?;
    let range_digest = if hdr.has_range {
      decode_range_digest_owned(chunk, &mut pos)?
    } else {
      None
    };
    if pos != chunk.len() {
      return Err(FormatErr::InvalidBlock(Box::from(
        "trailing bytes in filter chunk",
      )));
    }
    chunk_li.push(OwnedChunk {
      first_key,
      last_key,
      inner,
      range_digest,
    });
  }
  Ok(DecodedFilterOwned {
    omitted: hdr.omitted,
    has_bounds: hdr.has_bounds,
    has_range: hdr.has_range,
    key_domain: hdr.key_domain,
    chunk_li,
  })
}

fn write_len_prefixed(out: &mut Vec<u8>, bytes: &[u8]) -> FormatResult<()> {
  let len = checked_u32(bytes.len())?;
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(bytes);
  Ok(())
}

fn read_len_prefixed<'a>(buf: &'a [u8], pos: &mut usize) -> FormatResult<&'a [u8]> {
  let rest = buf.get(*pos..).ok_or(FormatErr::Truncated)?;
  let Ok((len_le, after_len)) = U32::ref_from_prefix(rest) else {
    return Err(FormatErr::Truncated);
  };
  let len = len_le.get() as usize;
  let Some((slice, _)) = after_len.split_at_checked(len) else {
    return Err(FormatErr::Truncated);
  };
  *pos += 4 + len;
  Ok(slice)
}

impl SstFilterBuilder {
  /// Returns an O(1), never-underestimating upper bound on the encoded `AFLT`
  /// frame bytes after appending one more key of `key_len` bytes and finishing.
  pub fn projected_encoded_bytes(&self, key_len: usize) -> u64 {
    let empty_frame = (FILTER_HEADER_LEN + FILTER_CRC_LEN) as u64;
    if matches!(self.policy, FilterPolicy::Omit) {
      return empty_frame;
    }
    let new_chunk_keys = self.hash_buf.len().saturating_add(1);
    if self.small_sst_omit
      && self.chunks.is_empty()
      && new_chunk_keys < self.chunk_keys
      && new_chunk_keys < SMALL_FILTER_KEY_LIMIT
    {
      return empty_frame;
    }

    let first_key_len = if self.has_chunk_key {
      self.chunk_first.len()
    } else {
      key_len
    };
    let total_chunks = self.chunks.len().saturating_add(1);
    let header_and_table = (FILTER_HEADER_LEN as u64)
      .saturating_add((total_chunks as u64).saturating_mul(4))
      .saturating_add(FILTER_CRC_LEN as u64);
    let bounds_bytes = 4_u64
      .saturating_add(first_key_len as u64)
      .saturating_add(4)
      .saturating_add(key_len as u64);
    let sec_bytes = worst_case_section_bytes(self.policy, new_chunk_keys);
    let range_bytes = if self.range_max_len == 0 {
      0_u64
    } else {
      let limit = key_len.min(self.range_max_len as usize);
      let added_prefixes = if limit == 0 {
        usize::from(!self.has_chunk_key)
      } else {
        (usize::BITS - limit.leading_zeros()) as usize
      };
      let max_hashes = self.prefix_hashes.len().saturating_add(added_prefixes);
      if max_hashes == 0 {
        1
      } else {
        let bloom_bytes = FastLocalBloomBuilder::byte_len_for_keys(max_hashes, DEFAULT_BITS_PER_KEY)
          .unwrap_or(usize::MAX) as u64;
        18_u64.saturating_add(bloom_bytes)
      }
    };

    header_and_table
      .saturating_add(self.chunks_body_bytes as u64)
      .saturating_add(bounds_bytes)
      .saturating_add(sec_bytes)
      .saturating_add(range_bytes)
  }
}

fn worst_case_section_bytes(policy: FilterPolicy, key_cnt: usize) -> u64 {
  let bloom_bits = match policy {
    FilterPolicy::FastLocalBloom { bits_per_key }
    | FilterPolicy::Bf8 {
      fallback_bits_per_key: bits_per_key,
    } => bits_per_key,
    FilterPolicy::Omit | FilterPolicy::Ribbon { .. } => DEFAULT_BITS_PER_KEY,
  };
  let bloom_len =
    FastLocalBloomBuilder::byte_len_for_keys(key_cnt, bloom_bits).unwrap_or(usize::MAX) as u64;
  let bloom_sec = 17_u64.saturating_add(bloom_len);
  if key_cnt < SMALL_FILTER_KEY_LIMIT {
    return bloom_sec;
  }
  match policy {
    FilterPolicy::Omit => 1,
    FilterPolicy::FastLocalBloom { .. } => bloom_sec,
    FilterPolicy::Bf8 { .. } => {
      let fp_len = Desc::for_size(key_cnt).map_or(usize::MAX, |d| d.fingerprint_len()) as u64;
      25_u64.saturating_add(fp_len).max(bloom_sec)
    }
    FilterPolicy::Ribbon { result_bits } => {
      let slot_n = (key_cnt as u64).saturating_add((key_cnt as u64 >> 3).max(64));
      let data_len = slot_n.saturating_mul(u64::from(result_bits)).div_ceil(8);
      18_u64.saturating_add(data_len).max(bloom_sec)
    }
  }
}

//! Zero-copy CRC32C-verified wire encoding and decoding for chunked `xor_filter` frames.

use core::cmp::Ordering;

use ihash::hash64;
use xor_filter::{
  Bf8, Bf8Ref, FastLocalBloom, FastLocalBloomRef, RangeDigest, RangeDigestRef, Ribbon, RibbonRef,
};

use crate::{
  codec::{checked_u32, crc32c, read_u16_le, read_u32_le, read_u64_le},
  error::{FormatErr, FormatResult},
  sst::FORMAT_VER,
};

/// Explicit SST filter frame magic bytes (`AFLT`).
pub const FILTER_MAGIC: [u8; 4] = *b"AFLT";
/// Fixed filter header length (`magic(4) + ver(2) + flags(1) + reserved(1) + chunk_cnt(4)`).
pub const FILTER_HEADER_LEN: usize = 12;

pub(crate) const FLAG_HAS_BOUNDS: u8 = 1 << 0;
pub(crate) const FLAG_HAS_RANGE_DIGEST: u8 = 1 << 1;
pub(crate) const FLAG_OMITTED: u8 = 1 << 2;
const KNOWN_FLAGS: u8 = FLAG_HAS_BOUNDS | FLAG_HAS_RANGE_DIGEST | FLAG_OMITTED;

/// Explicit on-disk algorithm tag inside an SST filter frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FilterKind {
  /// Empty filter (matches nothing) or omitted marker (matches everything; see `is_omitted`).
  Empty = 0,
  /// Single-pass 64 B cache-line Bloom filter (`fearless_simd`).
  FastLocalBloom = 1,
  /// 8-bit Binary Fuse static filter (~9.04 bits/key, ~0.40% FPR).
  Bf8 = 2,
  /// Compact Ribbon filter (~7.1 bits/key at default 7-bit result).
  Ribbon = 3,
}

#[derive(Debug, Clone)]
pub(crate) enum FilterInner {
  Empty,
  Bloom(FastLocalBloom),
  Bf8(Bf8),
  Ribbon(Ribbon),
}

impl FilterInner {
  pub(crate) const fn kind(&self) -> FilterKind {
    match self {
      Self::Empty => FilterKind::Empty,
      Self::Bloom(_) => FilterKind::FastLocalBloom,
      Self::Bf8(_) => FilterKind::Bf8,
      Self::Ribbon(_) => FilterKind::Ribbon,
    }
  }

  #[inline]
  pub(crate) fn may_contain_hash(&self, hash: u64) -> bool {
    match self {
      Self::Empty => false,
      Self::Bloom(f) => f.contains(hash),
      Self::Bf8(f) => f.contains(hash),
      Self::Ribbon(f) => f.contains(hash),
    }
  }
}

#[derive(Debug, Clone)]
pub(crate) struct OwnedRangeDigest {
  pub(crate) seed: u64,
  pub(crate) block_n: u32,
  pub(crate) max_len: u8,
  pub(crate) data: Box<[u8]>,
}

impl OwnedRangeDigest {
  pub(crate) fn from_digest(digest: &RangeDigest) -> Self {
    let desc = digest.desc();
    Self {
      seed: desc.seed,
      block_n: desc.block_n,
      max_len: digest.max_len(),
      data: digest.as_bytes().into(),
    }
  }

  pub(crate) fn from_parts(
    seed: u64,
    block_n: u32,
    max_len: u8,
    data: Box<[u8]>,
  ) -> FormatResult<Self> {
    let _ = RangeDigestRef::from_parts(seed, block_n, max_len, &data)
      .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid RangeDigest layout")))?;
    Ok(Self {
      seed,
      block_n,
      max_len,
      data,
    })
  }

  #[inline]
  pub(crate) fn as_ref(&self) -> FormatResult<RangeDigestRef<'_>> {
    RangeDigestRef::from_parts(self.seed, self.block_n, self.max_len, &self.data)
      .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid RangeDigest layout")))
  }
}

#[derive(Debug, Clone)]
pub(crate) struct OwnedChunk {
  pub(crate) first_key: Vec<u8>,
  pub(crate) last_key: Vec<u8>,
  pub(crate) inner: FilterInner,
  pub(crate) range_digest: Option<OwnedRangeDigest>,
}

#[derive(Debug, Clone, Copy)]
enum FilterRefInner<'a> {
  Empty,
  Bloom(FastLocalBloomRef<'a>),
  Bf8(Bf8Ref<'a>),
  Ribbon(RibbonRef<'a>),
}

impl FilterRefInner<'_> {
  const fn kind(self) -> FilterKind {
    match self {
      Self::Empty => FilterKind::Empty,
      Self::Bloom(_) => FilterKind::FastLocalBloom,
      Self::Bf8(_) => FilterKind::Bf8,
      Self::Ribbon(_) => FilterKind::Ribbon,
    }
  }

  #[inline]
  fn may_contain_hash(self, hash: u64) -> bool {
    match self {
      Self::Empty => false,
      Self::Bloom(f) => f.contains(hash),
      Self::Bf8(f) => f.contains(hash),
      Self::Ribbon(f) => f.contains(hash),
    }
  }
}

#[derive(Debug, Clone, Copy)]
struct ChunkRef<'a> {
  first_key: &'a [u8],
  last_key: &'a [u8],
  inner: FilterRefInner<'a>,
  range_digest: Option<RangeDigestRef<'a>>,
}

/// Zero-copy view over a CRC32C-verified, uncompressed SST filter frame.
#[derive(Debug, Clone)]
pub struct SstFilterRef<'a> {
  has_bounds: bool,
  omitted: bool,
  chunk_li: Vec<ChunkRef<'a>>,
}

impl<'a> SstFilterRef<'a> {
  /// Verifies CRC32C FIRST, then parses chunk descriptors using zero-copy `*Ref::from_parts`.
  pub fn decode(raw: &'a [u8]) -> FormatResult<Self> {
    if raw.len() < FILTER_HEADER_LEN + 4 {
      return Err(FormatErr::Truncated);
    }
    let crc_off = raw.len() - 4;
    let expected = read_u32_le(raw, crc_off)?;
    let actual = crc32c(&raw[..crc_off]);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
    if raw[0..4] != FILTER_MAGIC {
      return Err(FormatErr::BadMagic);
    }
    let ver = read_u16_le(raw, 4)?;
    if ver != FORMAT_VER {
      return Err(FormatErr::UnsupportedVer(ver));
    }
    let flags = raw[6];
    if flags & !KNOWN_FLAGS != 0 {
      return Err(FormatErr::InvalidBlock(
        format!("unknown filter flags {flags:#x}").into(),
      ));
    }
    if raw[7] != 0 {
      return Err(FormatErr::InvalidBlock(Box::from(
        "filter header reserved byte must be zero",
      )));
    }
    let has_bounds = flags & FLAG_HAS_BOUNDS != 0;
    let has_range = flags & FLAG_HAS_RANGE_DIGEST != 0;
    let omitted = flags & FLAG_OMITTED != 0;
    let chunk_cnt = read_u32_le(raw, 8)? as usize;

    let body = &raw[..crc_off];
    if omitted && chunk_cnt != 0 {
      return Err(FormatErr::InvalidBlock(Box::from(
        "omitted filter must contain zero chunks",
      )));
    }
    let mut pos = FILTER_HEADER_LEN;
    let mut chunk_li = Vec::with_capacity(chunk_cnt.min(1024));
    for _ in 0..chunk_cnt {
      let (first_key, last_key) = if has_bounds {
        let fk = read_len_prefixed(body, &mut pos)?;
        let lk = read_len_prefixed(body, &mut pos)?;
        if fk > lk {
          return Err(FormatErr::InvalidBlock(Box::from(
            "filter chunk bounds out of order",
          )));
        }
        (fk, lk)
      } else {
        (&[][..], &[][..])
      };
      let inner = decode_filter_section(body, &mut pos)?;
      let range_digest = if has_range {
        decode_range_digest(body, &mut pos)?
      } else {
        None
      };
      chunk_li.push(ChunkRef {
        first_key,
        last_key,
        inner,
        range_digest,
      });
    }
    if pos != body.len() {
      return Err(FormatErr::InvalidBlock(Box::from(
        "trailing bytes in filter frame",
      )));
    }
    if has_bounds {
      for pair in chunk_li.windows(2) {
        if pair[0].last_key >= pair[1].first_key {
          return Err(FormatErr::InvalidBlock(Box::from(
            "filter chunk ranges overlap or are unsorted",
          )));
        }
      }
    }
    Ok(Self {
      has_bounds,
      omitted,
      chunk_li,
    })
  }

  /// Returns `true` when this filter was intentionally omitted for a small SST.
  #[inline]
  pub const fn is_omitted(&self) -> bool {
    self.omitted
  }

  /// Number of independent filter chunks in this frame.
  #[inline]
  pub fn chunk_cnt(&self) -> usize {
    self.chunk_li.len()
  }

  /// Returns the algorithm tag of the first chunk, or [`FilterKind::Empty`] when empty/omitted.
  #[inline]
  pub fn kind(&self) -> FilterKind {
    self
      .chunk_li
      .first()
      .map_or(FilterKind::Empty, |c| c.inner.kind())
  }

  /// Returns the algorithm tag of chunk `idx`.
  #[inline]
  pub fn chunk_kind(&self, idx: usize) -> Option<FilterKind> {
    self.chunk_li.get(idx).map(|c| c.inner.kind())
  }

  /// Returns the zero-copy [`RangeDigestRef`] attached to chunk `idx`, if present.
  #[inline]
  pub fn chunk_range_digest(&self, idx: usize) -> Option<RangeDigestRef<'a>> {
    self.chunk_li.get(idx).and_then(|c| c.range_digest)
  }

  /// Probes a precomputed `ihash::hash64` value with zero false negatives.
  #[inline]
  pub fn may_contain_hash(&self, hash: u64) -> bool {
    if self.omitted {
      return true;
    }
    self.chunk_li.iter().any(|c| c.inner.may_contain_hash(hash))
  }

  /// Probes a raw key by hashing once with `ihash::hash64` and narrowing by chunk bounds.
  #[inline]
  pub fn may_contain(&self, key: &[u8]) -> bool {
    if self.omitted {
      return true;
    }
    if self.chunk_li.is_empty() {
      return false;
    }
    let hash = hash64(key);
    if self.has_bounds {
      let idx = self.chunk_li.binary_search_by(|c| {
        if key < c.first_key {
          Ordering::Greater
        } else if key > c.last_key {
          Ordering::Less
        } else {
          Ordering::Equal
        }
      });
      return idx
        .ok()
        .is_some_and(|i| self.chunk_li[i].inner.may_contain_hash(hash));
    }
    self.may_contain_hash(hash)
  }

  /// Probes whether any chunk may contain keys starting with `prefix`.
  pub fn may_contain_prefix(&self, prefix: &[u8]) -> bool {
    if self.omitted {
      return true;
    }
    if self.chunk_li.is_empty() {
      return false;
    }
    self.chunk_li.iter().any(|c| match c.range_digest {
      Some(digest) => digest.contains_prefix(prefix),
      None => true,
    })
  }

  /// Probes whether any chunk may contain keys in `[lo, hi]`.
  pub fn may_have_range(&self, lo: &[u8], hi: &[u8]) -> bool {
    if self.omitted {
      return true;
    }
    if self.chunk_li.is_empty() {
      return false;
    }
    self.chunk_li.iter().any(|c| {
      if self.has_bounds && (c.last_key < lo || c.first_key > hi) {
        return false;
      }
      match c.range_digest {
        Some(digest) => digest.may_have_range(lo, hi),
        None => true,
      }
    })
  }
}

pub(crate) fn encode_filter_frame(
  omitted: bool,
  has_bounds: bool,
  has_range: bool,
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
  let mut out = Vec::new();
  out.extend_from_slice(&FILTER_MAGIC);
  out.extend_from_slice(&FORMAT_VER.to_le_bytes());
  out.push(flags);
  out.push(0);
  out.extend_from_slice(&chunk_cnt.to_le_bytes());

  for chunk in chunks {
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

fn write_len_prefixed(out: &mut Vec<u8>, bytes: &[u8]) -> FormatResult<()> {
  let len = checked_u32(bytes.len())?;
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(bytes);
  Ok(())
}

fn read_len_prefixed<'a>(buf: &'a [u8], pos: &mut usize) -> FormatResult<&'a [u8]> {
  let len = read_u32_le(buf, *pos)? as usize;
  let start = pos.checked_add(4).ok_or(FormatErr::Truncated)?;
  let end = start.checked_add(len).ok_or(FormatErr::Truncated)?;
  let slice = buf.get(start..end).ok_or(FormatErr::Truncated)?;
  *pos = end;
  Ok(slice)
}

fn encode_filter_section(out: &mut Vec<u8>, inner: &FilterInner) -> FormatResult<()> {
  match inner {
    FilterInner::Empty => {
      out.push(FilterKind::Empty as u8);
      out.extend_from_slice(&0_u32.to_le_bytes());
    }
    FilterInner::Bloom(f) => {
      let desc = f.desc();
      let data = f.as_bytes();
      let data_len = checked_u32(data.len())?;
      let sec_len = checked_u32(
        16_usize
          .checked_add(data.len())
          .ok_or(FormatErr::InvalidBlock(Box::from("bloom section overflow")))?,
      )?;
      out.push(FilterKind::FastLocalBloom as u8);
      out.extend_from_slice(&sec_len.to_le_bytes());
      out.extend_from_slice(&desc.seed.to_le_bytes());
      out.extend_from_slice(&desc.block_n.to_le_bytes());
      out.extend_from_slice(&data_len.to_le_bytes());
      out.extend_from_slice(data);
    }
    FilterInner::Bf8(f) => {
      let desc = f.desc();
      let fp = f.fingerprint_li();
      let n = checked_u32(f.len())?;
      let fp_len = checked_u32(fp.len())?;
      let sec_len = checked_u32(
        24_usize
          .checked_add(fp.len())
          .ok_or(FormatErr::InvalidBlock(Box::from("bf8 section overflow")))?,
      )?;
      out.push(FilterKind::Bf8 as u8);
      out.extend_from_slice(&sec_len.to_le_bytes());
      out.extend_from_slice(&n.to_le_bytes());
      out.extend_from_slice(&desc.seed.to_le_bytes());
      out.extend_from_slice(&desc.seg_len.to_le_bytes());
      out.extend_from_slice(&desc.seg_count_len.to_le_bytes());
      out.extend_from_slice(&fp_len.to_le_bytes());
      out.extend_from_slice(fp);
    }
    FilterInner::Ribbon(f) => {
      let desc = f.desc();
      let data = f.as_bytes();
      let data_len = checked_u32(data.len())?;
      let sec_len = checked_u32(17_usize.checked_add(data.len()).ok_or(
        FormatErr::InvalidBlock(Box::from("ribbon section overflow")),
      )?)?;
      out.push(FilterKind::Ribbon as u8);
      out.extend_from_slice(&sec_len.to_le_bytes());
      out.extend_from_slice(&desc.slot_n.to_le_bytes());
      out.extend_from_slice(&desc.seed.to_le_bytes());
      out.push(desc.bits);
      out.extend_from_slice(&data_len.to_le_bytes());
      out.extend_from_slice(data);
    }
  }
  Ok(())
}

fn decode_filter_section<'a>(buf: &'a [u8], pos: &mut usize) -> FormatResult<FilterRefInner<'a>> {
  let &tag = buf.get(*pos).ok_or(FormatErr::Truncated)?;
  let sec_len = read_u32_le(buf, pos.checked_add(1).ok_or(FormatErr::Truncated)?)? as usize;
  let start = pos.checked_add(5).ok_or(FormatErr::Truncated)?;
  let end = start.checked_add(sec_len).ok_or(FormatErr::Truncated)?;
  let sec = buf.get(start..end).ok_or(FormatErr::Truncated)?;
  *pos = end;

  match tag {
    0 => {
      if !sec.is_empty() {
        return Err(FormatErr::InvalidBlock(Box::from(
          "empty filter has trailing bytes",
        )));
      }
      Ok(FilterRefInner::Empty)
    }
    1 => {
      if sec.len() < 16 {
        return Err(FormatErr::Truncated);
      }
      let seed = read_u64_le(sec, 0)?;
      let block_n = read_u32_le(sec, 8)?;
      let byte_len = read_u32_le(sec, 12)? as usize;
      let payload = &sec[16..];
      if payload.len() != byte_len {
        return Err(FormatErr::InvalidBlock(Box::from(
          "bloom filter byte length mismatch",
        )));
      }
      let view = FastLocalBloomRef::from_parts(seed, block_n, payload)
        .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid FastLocalBloom layout")))?;
      Ok(FilterRefInner::Bloom(view))
    }
    2 => {
      if sec.len() < 24 {
        return Err(FormatErr::Truncated);
      }
      let n = read_u32_le(sec, 0)?;
      let seed = read_u64_le(sec, 4)?;
      let seg_len = read_u32_le(sec, 12)?;
      let seg_count_len = read_u32_le(sec, 16)?;
      let fp_len = read_u32_le(sec, 20)? as usize;
      let payload = &sec[24..];
      if payload.len() != fp_len {
        return Err(FormatErr::InvalidBlock(Box::from(
          "bf8 fingerprint length mismatch",
        )));
      }
      let view = Bf8Ref::from_parts(n, seed, seg_len, seg_count_len, payload)
        .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid Bf8 layout")))?;
      Ok(FilterRefInner::Bf8(view))
    }
    3 => {
      if sec.len() < 17 {
        return Err(FormatErr::Truncated);
      }
      let slot_n = read_u32_le(sec, 0)?;
      let seed = read_u64_le(sec, 4)?;
      let bits = sec[12];
      let byte_len = read_u32_le(sec, 13)? as usize;
      let payload = &sec[17..];
      if payload.len() != byte_len {
        return Err(FormatErr::InvalidBlock(Box::from(
          "ribbon byte length mismatch",
        )));
      }
      let view = RibbonRef::from_parts(seed, slot_n, bits, payload)
        .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid Ribbon layout")))?;
      Ok(FilterRefInner::Ribbon(view))
    }
    other => Err(FormatErr::InvalidBlock(
      format!("unknown filter kind {other}").into(),
    )),
  }
}

fn encode_range_digest(out: &mut Vec<u8>, digest: Option<&OwnedRangeDigest>) -> FormatResult<()> {
  let Some(d) = digest else {
    out.push(0);
    return Ok(());
  };
  let byte_len = checked_u32(d.data.len())?;
  out.push(1);
  out.push(d.max_len);
  out.extend_from_slice(&d.seed.to_le_bytes());
  out.extend_from_slice(&d.block_n.to_le_bytes());
  out.extend_from_slice(&byte_len.to_le_bytes());
  out.extend_from_slice(&d.data);
  Ok(())
}

fn decode_range_digest<'a>(
  buf: &'a [u8],
  pos: &mut usize,
) -> FormatResult<Option<RangeDigestRef<'a>>> {
  let &present = buf.get(*pos).ok_or(FormatErr::Truncated)?;
  *pos = pos.checked_add(1).ok_or(FormatErr::Truncated)?;
  match present {
    0 => Ok(None),
    1 => {
      let header_end = pos.checked_add(17).ok_or(FormatErr::Truncated)?;
      if header_end > buf.len() {
        return Err(FormatErr::Truncated);
      }
      let max_len = buf[*pos];
      let seed = read_u64_le(buf, *pos + 1)?;
      let block_n = read_u32_le(buf, *pos + 9)?;
      let byte_len = read_u32_le(buf, *pos + 13)? as usize;
      let data_end = header_end
        .checked_add(byte_len)
        .ok_or(FormatErr::Truncated)?;
      let data = buf.get(header_end..data_end).ok_or(FormatErr::Truncated)?;
      *pos = data_end;
      let view = RangeDigestRef::from_parts(seed, block_n, max_len, data)
        .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid RangeDigest layout")))?;
      Ok(Some(view))
    }
    other => Err(FormatErr::InvalidBlock(
      format!("invalid range digest tag {other}").into(),
    )),
  }
}

//! Binary section codecs shared by borrowed and owned chunked SST filters.

use xor_filter::{
  Bf8, Bf8Ref, FastLocalBloom, FastLocalBloomRef, RangeDigest, RangeDigestRef, Ribbon, RibbonRef,
};

use crate::{
  codec::{checked_u32, read_u32_le, read_u64_le},
  error::{FormatErr, FormatResult},
};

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
pub(crate) enum FilterRefInner<'a> {
  Empty,
  Bloom(FastLocalBloomRef<'a>),
  Bf8(Bf8Ref<'a>),
  Ribbon(RibbonRef<'a>),
}

impl FilterRefInner<'_> {
  pub(crate) const fn kind(self) -> FilterKind {
    match self {
      Self::Empty => FilterKind::Empty,
      Self::Bloom(_) => FilterKind::FastLocalBloom,
      Self::Bf8(_) => FilterKind::Bf8,
      Self::Ribbon(_) => FilterKind::Ribbon,
    }
  }

  #[inline]
  pub(crate) fn may_contain_hash(self, hash: u64) -> bool {
    match self {
      Self::Empty => false,
      Self::Bloom(f) => f.contains(hash),
      Self::Bf8(f) => f.contains(hash),
      Self::Ribbon(f) => f.contains(hash),
    }
  }
}

enum SectionParts<'a> {
  Empty,
  Bloom {
    seed: u64,
    block_n: u32,
    payload: &'a [u8],
  },
  Bf8 {
    n: u32,
    seed: u64,
    seg_len: u32,
    seg_count_len: u32,
    payload: &'a [u8],
  },
  Ribbon {
    seed: u64,
    slot_n: u32,
    bits: u8,
    payload: &'a [u8],
  },
}

struct RangeDigestParts<'a> {
  seed: u64,
  block_n: u32,
  max_len: u8,
  data: &'a [u8],
}

fn parse_section_parts<'a>(buf: &'a [u8], pos: &mut usize) -> FormatResult<SectionParts<'a>> {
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
      Ok(SectionParts::Empty)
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
      Ok(SectionParts::Bloom {
        seed,
        block_n,
        payload,
      })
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
      Ok(SectionParts::Bf8 {
        n,
        seed,
        seg_len,
        seg_count_len,
        payload,
      })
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
      Ok(SectionParts::Ribbon {
        seed,
        slot_n,
        bits,
        payload,
      })
    }
    other => Err(FormatErr::InvalidBlock(
      format!("unknown filter kind {other}").into(),
    )),
  }
}

pub(crate) fn decode_filter_section<'a>(
  buf: &'a [u8],
  pos: &mut usize,
) -> FormatResult<FilterRefInner<'a>> {
  match parse_section_parts(buf, pos)? {
    SectionParts::Empty => Ok(FilterRefInner::Empty),
    SectionParts::Bloom {
      seed,
      block_n,
      payload,
    } => FastLocalBloomRef::from_parts(seed, block_n, payload)
      .map(FilterRefInner::Bloom)
      .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid FastLocalBloom layout"))),
    SectionParts::Bf8 {
      n,
      seed,
      seg_len,
      seg_count_len,
      payload,
    } => Bf8Ref::from_parts(n, seed, seg_len, seg_count_len, payload)
      .map(FilterRefInner::Bf8)
      .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid Bf8 layout"))),
    SectionParts::Ribbon {
      seed,
      slot_n,
      bits,
      payload,
    } => RibbonRef::from_parts(seed, slot_n, bits, payload)
      .map(FilterRefInner::Ribbon)
      .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid Ribbon layout"))),
  }
}

pub(crate) fn decode_filter_section_owned(
  buf: &[u8],
  pos: &mut usize,
) -> FormatResult<FilterInner> {
  match parse_section_parts(buf, pos)? {
    SectionParts::Empty => Ok(FilterInner::Empty),
    SectionParts::Bloom {
      seed,
      block_n,
      payload,
    } => FastLocalBloom::from_parts(seed, block_n, payload.into())
      .map(FilterInner::Bloom)
      .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid FastLocalBloom layout"))),
    SectionParts::Bf8 {
      n,
      seed,
      seg_len,
      seg_count_len,
      payload,
    } => Bf8::from_parts(n, seed, seg_len, seg_count_len, payload.into())
      .map(FilterInner::Bf8)
      .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid Bf8 layout"))),
    SectionParts::Ribbon {
      seed,
      slot_n,
      bits,
      payload,
    } => Ribbon::from_parts(seed, slot_n, bits, payload.into())
      .map(FilterInner::Ribbon)
      .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid Ribbon layout"))),
  }
}

fn parse_range_digest_parts<'a>(
  buf: &'a [u8],
  pos: &mut usize,
) -> FormatResult<Option<RangeDigestParts<'a>>> {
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
      Ok(Some(RangeDigestParts {
        seed,
        block_n,
        max_len,
        data,
      }))
    }
    other => Err(FormatErr::InvalidBlock(
      format!("invalid range digest tag {other}").into(),
    )),
  }
}

pub(crate) fn decode_range_digest<'a>(
  buf: &'a [u8],
  pos: &mut usize,
) -> FormatResult<Option<RangeDigestRef<'a>>> {
  match parse_range_digest_parts(buf, pos)? {
    Some(p) => RangeDigestRef::from_parts(p.seed, p.block_n, p.max_len, p.data)
      .map(Some)
      .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid RangeDigest layout"))),
    None => Ok(None),
  }
}

pub(crate) fn decode_range_digest_owned(
  buf: &[u8],
  pos: &mut usize,
) -> FormatResult<Option<OwnedRangeDigest>> {
  match parse_range_digest_parts(buf, pos)? {
    Some(p) => OwnedRangeDigest::from_parts(p.seed, p.block_n, p.max_len, p.data.into()).map(Some),
    None => Ok(None),
  }
}

pub(crate) fn encode_range_digest(
  out: &mut Vec<u8>,
  digest: Option<&OwnedRangeDigest>,
) -> FormatResult<()> {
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

pub(crate) fn encode_filter_section(out: &mut Vec<u8>, inner: &FilterInner) -> FormatResult<()> {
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

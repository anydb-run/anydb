//! Binary section codecs shared by borrowed and owned chunked SST filters.

use core::mem::size_of;

use xor_filter::{
  Bf8, Bf8Ref, FastLocalBloom, FastLocalBloomRef, RangeDigest, RangeDigestRef, Ribbon, RibbonRef,
};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U32, U64},
};

use crate::{
  codec::checked_u32,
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

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct BloomSecHdr {
  seed: U64,
  block_n: U32,
  byte_len: U32,
}

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct Bf8SecHdr {
  n: U32,
  seed: U64,
  seg_len: U32,
  seg_count_len: U32,
  fp_len: U32,
}

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct RibbonSecHdr {
  slot_n: U32,
  seed: U64,
  bits: u8,
  byte_len: U32,
}

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct RangeDigestSecHdr {
  max_len: u8,
  seed: U64,
  block_n: U32,
  byte_len: U32,
}

const _: () = {
  assert!(size_of::<BloomSecHdr>() == 16);
  assert!(size_of::<Bf8SecHdr>() == 24);
  assert!(size_of::<RibbonSecHdr>() == 17);
  assert!(size_of::<RangeDigestSecHdr>() == 17);
};

#[inline]
fn take_hdr<'a, H: FromBytes + Immutable + KnownLayout>(src: &mut &'a [u8]) -> FormatResult<&'a H> {
  let Ok((hdr, tail)) = H::ref_from_prefix(src) else {
    return Err(FormatErr::Truncated);
  };
  *src = tail;
  Ok(hdr)
}

#[inline]
fn take_u8(src: &mut &[u8]) -> FormatResult<u8> {
  let (head, tail) = src.split_first().ok_or(FormatErr::Truncated)?;
  *src = tail;
  Ok(*head)
}

#[inline]
fn take_slice<'a>(src: &mut &'a [u8], len: usize) -> FormatResult<&'a [u8]> {
  let (head, tail) = src.split_at_checked(len).ok_or(FormatErr::Truncated)?;
  *src = tail;
  Ok(head)
}

fn parse_section_parts<'a>(buf: &'a [u8], pos: &mut usize) -> FormatResult<SectionParts<'a>> {
  let mut cur = buf.get(*pos..).ok_or(FormatErr::Truncated)?;
  let tag = take_u8(&mut cur)?;
  let parts = match tag {
    0 => SectionParts::Empty,
    1 => {
      let hdr = take_hdr::<BloomSecHdr>(&mut cur)?;
      let byte_len = hdr.byte_len.get() as usize;
      let payload = take_slice(&mut cur, byte_len)?;
      SectionParts::Bloom {
        seed: hdr.seed.get(),
        block_n: hdr.block_n.get(),
        payload,
      }
    }
    2 => {
      let hdr = take_hdr::<Bf8SecHdr>(&mut cur)?;
      let fp_len = hdr.fp_len.get() as usize;
      let payload = take_slice(&mut cur, fp_len)?;
      SectionParts::Bf8 {
        n: hdr.n.get(),
        seed: hdr.seed.get(),
        seg_len: hdr.seg_len.get(),
        seg_count_len: hdr.seg_count_len.get(),
        payload,
      }
    }
    3 => {
      let hdr = take_hdr::<RibbonSecHdr>(&mut cur)?;
      let byte_len = hdr.byte_len.get() as usize;
      let payload = take_slice(&mut cur, byte_len)?;
      SectionParts::Ribbon {
        seed: hdr.seed.get(),
        slot_n: hdr.slot_n.get(),
        bits: hdr.bits,
        payload,
      }
    }
    other => {
      return Err(FormatErr::InvalidBlock(
        format!("unknown filter kind {other}").into(),
      ));
    }
  };
  *pos = buf.len() - cur.len();
  Ok(parts)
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
  let mut cur = buf.get(*pos..).ok_or(FormatErr::Truncated)?;
  let present = take_u8(&mut cur)?;
  match present {
    0 => {
      *pos = buf.len() - cur.len();
      Ok(None)
    }
    1 => {
      let hdr = take_hdr::<RangeDigestSecHdr>(&mut cur)?;
      let byte_len = hdr.byte_len.get() as usize;
      let data = take_slice(&mut cur, byte_len)?;
      *pos = buf.len() - cur.len();
      Ok(Some(RangeDigestParts {
        seed: hdr.seed.get(),
        block_n: hdr.block_n.get(),
        max_len: hdr.max_len,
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
  let hdr = RangeDigestSecHdr {
    max_len: d.max_len,
    seed: U64::new(d.seed),
    block_n: U32::new(d.block_n),
    byte_len: U32::new(byte_len),
  };
  out.extend_from_slice(hdr.as_bytes());
  out.extend_from_slice(&d.data);
  Ok(())
}

pub(crate) fn encode_filter_section(out: &mut Vec<u8>, inner: &FilterInner) -> FormatResult<()> {
  match inner {
    FilterInner::Empty => {
      out.push(FilterKind::Empty as u8);
    }
    FilterInner::Bloom(f) => {
      let desc = f.desc();
      let data = f.as_bytes();
      let data_len = checked_u32(data.len())?;
      out.push(FilterKind::FastLocalBloom as u8);
      let hdr = BloomSecHdr {
        seed: U64::new(desc.seed),
        block_n: U32::new(desc.block_n),
        byte_len: U32::new(data_len),
      };
      out.extend_from_slice(hdr.as_bytes());
      out.extend_from_slice(data);
    }
    FilterInner::Bf8(f) => {
      let desc = f.desc();
      let fp = f.fingerprint_li();
      let n = checked_u32(f.len())?;
      let fp_len = checked_u32(fp.len())?;
      out.push(FilterKind::Bf8 as u8);
      let hdr = Bf8SecHdr {
        n: U32::new(n),
        seed: U64::new(desc.seed),
        seg_len: U32::new(desc.seg_len),
        seg_count_len: U32::new(desc.seg_count_len),
        fp_len: U32::new(fp_len),
      };
      out.extend_from_slice(hdr.as_bytes());
      out.extend_from_slice(fp);
    }
    FilterInner::Ribbon(f) => {
      let desc = f.desc();
      let data = f.as_bytes();
      let data_len = checked_u32(data.len())?;
      out.push(FilterKind::Ribbon as u8);
      let hdr = RibbonSecHdr {
        slot_n: U32::new(desc.slot_n),
        seed: U64::new(desc.seed),
        bits: desc.bits,
        byte_len: U32::new(data_len),
      };
      out.extend_from_slice(hdr.as_bytes());
      out.extend_from_slice(data);
    }
  }
  Ok(())
}

pub(crate) fn encoded_section_bytes(inner: &FilterInner) -> usize {
  match inner {
    FilterInner::Empty => 1,
    FilterInner::Bloom(f) => 1 + size_of::<BloomSecHdr>() + f.as_bytes().len(),
    FilterInner::Bf8(f) => 1 + size_of::<Bf8SecHdr>() + f.fingerprint_li().len(),
    FilterInner::Ribbon(f) => 1 + size_of::<RibbonSecHdr>() + f.as_bytes().len(),
  }
}

pub(crate) fn encoded_range_digest_bytes(digest: Option<&OwnedRangeDigest>) -> usize {
  match digest {
    None => 1,
    Some(d) => 1 + size_of::<RangeDigestSecHdr>() + d.data.len(),
  }
}

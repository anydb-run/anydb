//! Binary section codecs shared by borrowed and owned chunked SST filters.

use core::mem::size_of;

use xor_filter::{
  Bf8, Bf8Ref, FastLocalBloom, FastLocalBloomRef, RangeDigest, RangeDigestRef, Ribbon, RibbonRef,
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

#[repr(C, packed)]
struct BloomSecHdr {
  seed: [u8; 8],
  block_n: [u8; 4],
  byte_len: [u8; 4],
}

#[repr(C, packed)]
struct Bf8SecHdr {
  n: [u8; 4],
  seed: [u8; 8],
  seg_len: [u8; 4],
  seg_count_len: [u8; 4],
  fp_len: [u8; 4],
}

#[repr(C, packed)]
struct RibbonSecHdr {
  slot_n: [u8; 4],
  seed: [u8; 8],
  bits: u8,
  byte_len: [u8; 4],
}

#[repr(C, packed)]
struct RangeDigestSecHdr {
  max_len: u8,
  seed: [u8; 8],
  block_n: [u8; 4],
  byte_len: [u8; 4],
}

const _: () = {
  assert!(size_of::<BloomSecHdr>() == 16);
  assert!(size_of::<Bf8SecHdr>() == 24);
  assert!(size_of::<RibbonSecHdr>() == 17);
  assert!(size_of::<RangeDigestSecHdr>() == 17);
};

#[inline]
fn take_bytes<const N: usize>(src: &mut &[u8]) -> FormatResult<[u8; N]> {
  let (head, tail) = src.split_first_chunk::<N>().ok_or(FormatErr::Truncated)?;
  *src = tail;
  Ok(*head)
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

impl BloomSecHdr {
  fn write_to(&self, out: &mut Vec<u8>) {
    out.extend_from_slice(&self.seed);
    out.extend_from_slice(&self.block_n);
    out.extend_from_slice(&self.byte_len);
  }

  fn read_from(src: &mut &[u8]) -> FormatResult<Self> {
    Ok(Self {
      seed: take_bytes::<8>(src)?,
      block_n: take_bytes::<4>(src)?,
      byte_len: take_bytes::<4>(src)?,
    })
  }
}

impl Bf8SecHdr {
  fn write_to(&self, out: &mut Vec<u8>) {
    out.extend_from_slice(&self.n);
    out.extend_from_slice(&self.seed);
    out.extend_from_slice(&self.seg_len);
    out.extend_from_slice(&self.seg_count_len);
    out.extend_from_slice(&self.fp_len);
  }

  fn read_from(src: &mut &[u8]) -> FormatResult<Self> {
    Ok(Self {
      n: take_bytes::<4>(src)?,
      seed: take_bytes::<8>(src)?,
      seg_len: take_bytes::<4>(src)?,
      seg_count_len: take_bytes::<4>(src)?,
      fp_len: take_bytes::<4>(src)?,
    })
  }
}

impl RibbonSecHdr {
  fn write_to(&self, out: &mut Vec<u8>) {
    out.extend_from_slice(&self.slot_n);
    out.extend_from_slice(&self.seed);
    out.push(self.bits);
    out.extend_from_slice(&self.byte_len);
  }

  fn read_from(src: &mut &[u8]) -> FormatResult<Self> {
    Ok(Self {
      slot_n: take_bytes::<4>(src)?,
      seed: take_bytes::<8>(src)?,
      bits: take_u8(src)?,
      byte_len: take_bytes::<4>(src)?,
    })
  }
}

impl RangeDigestSecHdr {
  fn write_to(&self, out: &mut Vec<u8>) {
    out.push(self.max_len);
    out.extend_from_slice(&self.seed);
    out.extend_from_slice(&self.block_n);
    out.extend_from_slice(&self.byte_len);
  }

  fn read_from(src: &mut &[u8]) -> FormatResult<Self> {
    Ok(Self {
      max_len: take_u8(src)?,
      seed: take_bytes::<8>(src)?,
      block_n: take_bytes::<4>(src)?,
      byte_len: take_bytes::<4>(src)?,
    })
  }
}

fn parse_section_parts<'a>(buf: &'a [u8], pos: &mut usize) -> FormatResult<SectionParts<'a>> {
  let mut cur = buf.get(*pos..).ok_or(FormatErr::Truncated)?;
  let tag = take_u8(&mut cur)?;
  let parts = match tag {
    0 => SectionParts::Empty,
    1 => {
      let hdr = BloomSecHdr::read_from(&mut cur)?;
      let byte_len = u32::from_le_bytes(hdr.byte_len) as usize;
      let payload = take_slice(&mut cur, byte_len)?;
      SectionParts::Bloom {
        seed: u64::from_le_bytes(hdr.seed),
        block_n: u32::from_le_bytes(hdr.block_n),
        payload,
      }
    }
    2 => {
      let hdr = Bf8SecHdr::read_from(&mut cur)?;
      let fp_len = u32::from_le_bytes(hdr.fp_len) as usize;
      let payload = take_slice(&mut cur, fp_len)?;
      SectionParts::Bf8 {
        n: u32::from_le_bytes(hdr.n),
        seed: u64::from_le_bytes(hdr.seed),
        seg_len: u32::from_le_bytes(hdr.seg_len),
        seg_count_len: u32::from_le_bytes(hdr.seg_count_len),
        payload,
      }
    }
    3 => {
      let hdr = RibbonSecHdr::read_from(&mut cur)?;
      let byte_len = u32::from_le_bytes(hdr.byte_len) as usize;
      let payload = take_slice(&mut cur, byte_len)?;
      SectionParts::Ribbon {
        seed: u64::from_le_bytes(hdr.seed),
        slot_n: u32::from_le_bytes(hdr.slot_n),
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
      let hdr = RangeDigestSecHdr::read_from(&mut cur)?;
      let byte_len = u32::from_le_bytes(hdr.byte_len) as usize;
      let data = take_slice(&mut cur, byte_len)?;
      *pos = buf.len() - cur.len();
      Ok(Some(RangeDigestParts {
        seed: u64::from_le_bytes(hdr.seed),
        block_n: u32::from_le_bytes(hdr.block_n),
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
  RangeDigestSecHdr {
    max_len: d.max_len,
    seed: d.seed.to_le_bytes(),
    block_n: d.block_n.to_le_bytes(),
    byte_len: byte_len.to_le_bytes(),
  }
  .write_to(out);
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
      BloomSecHdr {
        seed: desc.seed.to_le_bytes(),
        block_n: desc.block_n.to_le_bytes(),
        byte_len: data_len.to_le_bytes(),
      }
      .write_to(out);
      out.extend_from_slice(data);
    }
    FilterInner::Bf8(f) => {
      let desc = f.desc();
      let fp = f.fingerprint_li();
      let n = checked_u32(f.len())?;
      let fp_len = checked_u32(fp.len())?;
      out.push(FilterKind::Bf8 as u8);
      Bf8SecHdr {
        n: n.to_le_bytes(),
        seed: desc.seed.to_le_bytes(),
        seg_len: desc.seg_len.to_le_bytes(),
        seg_count_len: desc.seg_count_len.to_le_bytes(),
        fp_len: fp_len.to_le_bytes(),
      }
      .write_to(out);
      out.extend_from_slice(fp);
    }
    FilterInner::Ribbon(f) => {
      let desc = f.desc();
      let data = f.as_bytes();
      let data_len = checked_u32(data.len())?;
      out.push(FilterKind::Ribbon as u8);
      RibbonSecHdr {
        slot_n: desc.slot_n.to_le_bytes(),
        seed: desc.seed.to_le_bytes(),
        bits: desc.bits,
        byte_len: data_len.to_le_bytes(),
      }
      .write_to(out);
      out.extend_from_slice(data);
    }
  }
  Ok(())
}

//! Shared dictionary wrappers and low-level LZ4/Zstd buffer helpers for `LocalTierCodec`.

use std::rc::Rc;

use lz4_flex::block::{
  CompressTable, compress_into_with_table, decompress_into, get_maximum_output_size,
};
use mzstd::{
  Compressor, DecodeLimits, DecoderConfig, Decompressor, EncoderConfig, Level,
  dictionary::{DecodeDictionary, DictionaryBuilder, DictionaryContent, PreparedDictionary},
};

use crate::{
  entropy::probe_entropy,
  error::CodecError,
  policy::{CodecKind, CodecPolicy, TierProfile},
};

/// Prepared Zstandard encoder dictionary bound to a segment `dict_id`.
#[derive(Debug, Clone)]
pub struct PreparedDict {
  dict_id: u32,
  pub(crate) inner: Rc<PreparedDictionary>,
}

impl PreparedDict {
  /// Builds an encoder dictionary from raw or Zstandard-formatted bytes.
  pub fn new(dict_id: u32, bytes: &[u8]) -> Result<Self, CodecError> {
    let inner = Rc::new(
      DictionaryBuilder::new(bytes)
        .build()
        .map_err(|_| CodecError::InvalidDict)?,
    );
    Ok(Self { dict_id, inner })
  }

  /// Identifier of this shared dictionary.
  #[inline]
  pub const fn dict_id(&self) -> u32 {
    self.dict_id
  }
}

/// Parsed Zstandard decoder dictionary bound to a segment `dict_id`.
#[derive(Debug, Clone)]
pub struct DecodeDict {
  dict_id: u32,
  pub(crate) inner: Rc<DecodeDictionary>,
}

impl DecodeDict {
  /// Parses a decoder dictionary from raw or Zstandard-formatted bytes.
  pub fn new(dict_id: u32, bytes: &[u8]) -> Result<Self, CodecError> {
    let inner = Rc::new(
      DecodeDictionary::new(bytes, DictionaryContent::Auto).map_err(|_| CodecError::InvalidDict)?,
    );
    Ok(Self { dict_id, inner })
  }

  /// Identifier of this shared dictionary.
  #[inline]
  pub const fn dict_id(&self) -> u32 {
    self.dict_id
  }
}

pub(crate) struct CompressSpec<'a> {
  pub(crate) target: CodecKind,
  pub(crate) zstd_level: i32,
  pub(crate) dict: Option<&'a PreparedDict>,
  pub(crate) missing_dict_id: u32,
}

#[inline]
pub(crate) fn max_compressed_bound(target: CodecKind, raw_len: usize) -> usize {
  match target {
    CodecKind::Raw => raw_len,
    CodecKind::Lz4Fast => get_maximum_output_size(raw_len),
    CodecKind::MzstdFrame | CodecKind::MzstdSolidSubBlock => {
      raw_len.saturating_add(raw_len / 128).saturating_add(512)
    }
  }
}

#[inline]
pub(crate) fn build_decode_cfg(
  max_frame_raw_bytes: usize,
  max_window_log: u8,
) -> Result<DecoderConfig, CodecError> {
  let limits = DecodeLimits::default()
    .with_max_window_log(max_window_log)
    .map_err(|_| CodecError::InvalidWindowLog(max_window_log))?
    .with_max_output_bytes(Some(max_frame_raw_bytes as u64));
  Ok(DecoderConfig::default().with_limits(limits))
}

#[inline]
pub(crate) fn get_or_init_comp(
  slot: &mut Option<Compressor>,
  level: i32,
) -> Result<&mut Compressor, CodecError> {
  if let Some(comp) = slot.as_mut() {
    return Ok(comp);
  }
  let lvl = Level::try_from(level).map_err(|_| CodecError::InvalidLevel(level))?;
  let comp = Compressor::new(EncoderConfig::default().with_level(lvl))
    .map_err(|_| CodecError::InvalidLevel(level))?;
  Ok(slot.insert(comp))
}

#[inline]
pub(crate) fn get_or_init_decomp(
  slot: &mut Option<Decompressor>,
  max_frame_raw_bytes: usize,
  max_window_log: u8,
) -> Result<&mut Decompressor, CodecError> {
  if let Some(dec) = slot.as_mut() {
    return Ok(dec);
  }
  let cfg = build_decode_cfg(max_frame_raw_bytes, max_window_log)?;
  Ok(slot.insert(Decompressor::new(cfg)))
}

#[inline]
pub(crate) fn trim_scratch(buf: &mut Vec<u8>, retain: usize) {
  if buf.capacity() > retain {
    buf.clear();
    buf.shrink_to(retain);
  }
}

fn ensure_zstd_level<'a>(
  zstd_comp: &'a mut Option<Compressor>,
  cur_level: &mut i32,
  level: i32,
) -> Result<&'a mut Compressor, CodecError> {
  if zstd_comp.is_none() {
    *cur_level = level;
    return get_or_init_comp(zstd_comp, level);
  }
  if *cur_level != level {
    let lvl = Level::try_from(level).map_err(|_| CodecError::InvalidLevel(level))?;
    if let Some(comp) = zstd_comp.as_mut() {
      comp
        .reconfigure(EncoderConfig::default().with_level(lvl))
        .map_err(|_| CodecError::InvalidLevel(level))?;
    }
    *cur_level = level;
  }
  get_or_init_comp(zstd_comp, level)
}

pub(crate) fn compress_into_buf(
  lz4_table: &mut CompressTable,
  zstd_comp: &mut Option<Compressor>,
  cur_level: &mut i32,
  data: &[u8],
  dst: &mut [u8],
  spec: CompressSpec<'_>,
) -> Result<usize, CodecError> {
  match spec.target {
    CodecKind::Raw => {
      if dst.len() < data.len() {
        return Err(CodecError::OutputTooSmall);
      }
      dst[..data.len()].copy_from_slice(data);
      Ok(data.len())
    }
    CodecKind::Lz4Fast => {
      compress_into_with_table(data, dst, lz4_table).map_err(|_| CodecError::OutputTooSmall)
    }
    CodecKind::MzstdFrame | CodecKind::MzstdSolidSubBlock => {
      if spec.target == CodecKind::MzstdSolidSubBlock && spec.dict.is_none() {
        return Err(CodecError::DictRequired(spec.missing_dict_id));
      }
      let comp = ensure_zstd_level(zstd_comp, cur_level, spec.zstd_level)?;
      let res = match spec.dict {
        Some(d) => comp.compress_with_dictionary_to_slice(&d.inner, data, dst),
        None => comp.compress_to_slice(data, dst),
      };
      res.map_err(|_| CodecError::OutputTooSmall)
    }
  }
}

fn resolve_dict(
  codec: CodecKind,
  dict: Option<&DecodeDict>,
) -> Result<Option<&DecodeDict>, CodecError> {
  if codec == CodecKind::MzstdSolidSubBlock && dict.is_none() {
    return Err(CodecError::DictRequired(0));
  }
  Ok(dict)
}

pub(crate) fn decompress_zstd_into(
  zstd_decomp: &mut Decompressor,
  codec: CodecKind,
  src: &[u8],
  raw_len: usize,
  out: &mut Vec<u8>,
  dict: Option<&DecodeDict>,
) -> Result<(), CodecError> {
  let dict = resolve_dict(codec, dict)?;
  out.reserve(raw_len);
  let range = if let Some(d) = dict {
    zstd_decomp
      .decompress_with_dictionary_into(d.inner.as_ref(), src, out)
      .map_err(|_| CodecError::CorruptInput)?
  } else {
    zstd_decomp
      .decompress_into(src, out)
      .map_err(|_| CodecError::CorruptInput)?
  };
  if range.len() != raw_len {
    out.clear();
    return Err(CodecError::DecompressLenMismatch {
      expected: raw_len,
      actual: range.len(),
    });
  }
  Ok(())
}

pub(crate) fn decode_lz4_or_raw(
  codec: CodecKind,
  src: &[u8],
  raw_len: usize,
  out: &mut [u8],
) -> Result<(), CodecError> {
  if out.len() != raw_len {
    return Err(CodecError::OutputTooSmall);
  }
  match codec {
    CodecKind::Raw => {
      if src.len() != raw_len {
        return Err(CodecError::DecompressLenMismatch {
          expected: raw_len,
          actual: src.len(),
        });
      }
      out.copy_from_slice(src);
      Ok(())
    }
    CodecKind::Lz4Fast => {
      let actual = decompress_into(src, out).map_err(|_| CodecError::CorruptInput)?;
      if actual != raw_len {
        return Err(CodecError::DecompressLenMismatch {
          expected: raw_len,
          actual,
        });
      }
      Ok(())
    }
    _ => Err(CodecError::CorruptInput),
  }
}

pub(crate) fn decode_into_buf(
  zstd_decomp: &mut Decompressor,
  codec: CodecKind,
  src: &[u8],
  raw_len: usize,
  out: &mut [u8],
  dict: Option<&DecodeDict>,
) -> Result<(), CodecError> {
  if matches!(codec, CodecKind::Raw | CodecKind::Lz4Fast) {
    return decode_lz4_or_raw(codec, src, raw_len, out);
  }
  if out.len() != raw_len {
    return Err(CodecError::OutputTooSmall);
  }
  let actual = if let Some(d) = resolve_dict(codec, dict)? {
    zstd_decomp
      .decompress_with_dictionary_to_slice(d.inner.as_ref(), src, out)
      .map_err(|_| CodecError::CorruptInput)?
  } else {
    zstd_decomp
      .decompress_to_slice(src, out)
      .map_err(|_| CodecError::CorruptInput)?
  };
  if actual != raw_len {
    return Err(CodecError::DecompressLenMismatch {
      expected: raw_len,
      actual,
    });
  }
  Ok(())
}

pub(crate) fn select_codec_or_bypass(
  data: &[u8],
  tier: TierProfile,
  inherited_high_entropy: bool,
  policy: &impl CodecPolicy,
) -> Result<CodecKind, bool> {
  if inherited_high_entropy {
    return Err(true);
  }
  let target = policy.select_codec(data.len(), tier);
  if target == CodecKind::Raw {
    return Err(false);
  }
  if probe_entropy(data).high_entropy {
    return Err(true);
  }
  Ok(target)
}

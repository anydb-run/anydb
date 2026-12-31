//! Single-core `!Send` tiered compressor/decompressor reusing LZ4 and Zstd state.

use core::marker::PhantomData;

use lz4_flex::block::{CompressTable, decompress as lz4_decompress};
use mzstd::{Compressor, Decompressor};

use crate::{
  backend::{
    CompressSpec, DecodeDict, PreparedDict, build_decode_cfg, compress_into_buf, decode_into_buf,
    decode_lz4_or_raw, decompress_zstd_into, get_or_init_decomp, max_compressed_bound,
    select_codec_or_bypass, trim_scratch,
  },
  error::CodecError,
  policy::{
    CodecKind, CodecPolicy, DEFAULT_MAX_FRAME_RAW_BYTES, DEFAULT_MAX_WINDOW_LOG,
    DEFAULT_SCRATCH_RETAIN_BYTES, DefaultCodecPolicy, TierProfile,
  },
};

/// Borrowed output produced by [`LocalTierCodec::encode_ref`] with zero payload allocation.
///
/// On bypass paths (`Raw`, magic header, high entropy, or insufficient savings), `payload`
/// borrows directly from the caller input slice with zero copy. Otherwise it borrows from
/// `LocalTierCodec`'s reusable scratch buffer until the next mutable call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncodedRef<'a> {
  /// Actual codec selected after entropy screening and savings fallback.
  pub codec: CodecKind,
  /// Encoded payload bytes (borrows caller input on `Raw` bypass, else internal scratch).
  pub payload: &'a [u8],
  /// Original uncompressed byte length.
  pub raw_len: usize,
  /// Whether entropy probing or upstream inheritance marked this payload incompressible.
  pub high_entropy_hint: bool,
  /// Shared dictionary id used (`0` when standalone).
  pub dict_id: u32,
}

/// Owned output produced by [`LocalTierCodec::encode`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedFrame {
  /// Actual codec selected after entropy screening and savings fallback.
  pub codec: CodecKind,
  /// Encoded payload bytes (raw bytes when `codec == CodecKind::Raw`).
  pub payload: Vec<u8>,
  /// Original uncompressed byte length.
  pub raw_len: usize,
  /// Whether entropy probing or upstream inheritance marked this payload incompressible.
  pub high_entropy_hint: bool,
  /// Shared dictionary id used (`0` when standalone).
  pub dict_id: u32,
}

/// Metadata returned when encoding directly into a caller-provided slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncodedSlice {
  /// Actual codec selected after entropy screening and savings fallback.
  pub codec: CodecKind,
  /// Number of bytes written into the destination slice.
  pub stored_len: usize,
  /// Whether entropy probing or upstream inheritance marked this payload incompressible.
  pub high_entropy_hint: bool,
  /// Shared dictionary id used (`0` when standalone).
  pub dict_id: u32,
}

/// Compression tier, entropy hint, policy, and optional shared dictionary for
/// [`LocalTierCodec::encode_into`].
pub struct EncodeOpts<'a, P: ?Sized> {
  /// Target storage tier compression profile.
  pub tier: TierProfile,
  /// Upstream hint indicating the payload is already incompressible.
  pub inherited_high_entropy: bool,
  /// Policy governing codec selection, limits, and savings gates.
  pub policy: &'a P,
  /// Optional shared Zstandard dictionary.
  pub dict: Option<&'a PreparedDict>,
}

impl<P: ?Sized> Clone for EncodeOpts<'_, P> {
  #[inline]
  fn clone(&self) -> Self {
    *self
  }
}

impl<P: ?Sized> Copy for EncodeOpts<'_, P> {}

impl<'a, P: ?Sized> EncodeOpts<'a, P> {
  /// Creates encode options with `inherited_high_entropy = false` and no shared dictionary.
  #[inline]
  pub const fn new(tier: TierProfile, policy: &'a P) -> Self {
    Self {
      tier,
      inherited_high_entropy: false,
      policy,
      dict: None,
    }
  }
}

/// Per-core `!Send` tiered codec lazily allocating heavy Zstd and large-LZ4 tables,
/// with bounded scratch retention to cap steady-state RAM per core.
pub struct LocalTierCodec {
  lz4_small: CompressTable,
  lz4_large: Option<CompressTable>,
  zstd_comp: Option<Compressor>,
  zstd_decomp: Option<Decompressor>,
  zstd_level: i32,
  scratch: Vec<u8>,
  decode_scratch: Vec<u8>,
  scratch_retain_bytes: usize,
  max_frame_raw_bytes: usize,
  max_window_log: u8,
  _not_send: PhantomData<*const ()>,
}

impl LocalTierCodec {
  /// Creates a per-core codec context with default safety bounds (64 MiB frame, 16 MiB window).
  pub fn new() -> Result<Self, CodecError> {
    Self::with_limits(DEFAULT_MAX_FRAME_RAW_BYTES, DEFAULT_MAX_WINDOW_LOG)
  }

  /// Creates a per-core codec context enforcing explicit decompression bomb limits without
  /// eagerly allocating Zstd or large-LZ4 working tables.
  pub fn with_limits(max_frame_raw_bytes: usize, max_window_log: u8) -> Result<Self, CodecError> {
    let _ = build_decode_cfg(max_frame_raw_bytes, max_window_log)?;
    Ok(Self {
      lz4_small: CompressTable::small(),
      lz4_large: None,
      zstd_comp: None,
      zstd_decomp: None,
      zstd_level: 3,
      scratch: Vec::new(),
      decode_scratch: Vec::new(),
      scratch_retain_bytes: DEFAULT_SCRATCH_RETAIN_BYTES,
      max_frame_raw_bytes,
      max_window_log,
      _not_send: PhantomData,
    })
  }

  /// Maximum uncompressed payload length permitted by this decoder.
  #[inline]
  pub const fn max_frame_raw_bytes(&self) -> usize {
    self.max_frame_raw_bytes
  }

  /// Maximum Zstandard window log enforced by this decoder.
  #[inline]
  pub const fn max_window_log(&self) -> u8 {
    self.max_window_log
  }

  /// Steady-state byte cap retained by each internal scratch buffer.
  #[inline]
  pub const fn scratch_retain_bytes(&self) -> usize {
    self.scratch_retain_bytes
  }

  /// Updates the steady-state scratch retention cap and trims oversized buffers immediately.
  pub fn set_scratch_retain_bytes(&mut self, bytes: usize) {
    self.scratch_retain_bytes = bytes;
    trim_scratch(&mut self.scratch, bytes);
    trim_scratch(&mut self.decode_scratch, bytes);
  }

  /// Releases both internal scratch buffers immediately for idle or memory-pressure hooks.
  pub fn shrink_scratch(&mut self) {
    self.scratch.clear();
    self.scratch.shrink_to_fit();
    self.decode_scratch.clear();
    self.decode_scratch.shrink_to_fit();
  }

  /// Reconfigures decompression bomb limits in place without allocating unused decoders.
  pub fn set_limits(
    &mut self,
    max_frame_raw_bytes: usize,
    max_window_log: u8,
  ) -> Result<(), CodecError> {
    let cfg = build_decode_cfg(max_frame_raw_bytes, max_window_log)?;
    if let Some(dec) = self.zstd_decomp.as_mut() {
      dec.reconfigure(cfg);
    }
    self.max_frame_raw_bytes = max_frame_raw_bytes;
    self.max_window_log = max_window_log;
    Ok(())
  }

  /// Encodes `data` under `tier` using [`DefaultCodecPolicy`], borrowing the output payload.
  pub fn encode_ref<'a>(
    &'a mut self,
    data: &'a [u8],
    tier: TierProfile,
    inherited_high_entropy: bool,
  ) -> Result<EncodedRef<'a>, CodecError> {
    let policy = DefaultCodecPolicy::new();
    self.encode_ref_with_policy(data, tier, inherited_high_entropy, &policy, None)
  }

  /// Encodes `data` under a caller-supplied [`CodecPolicy`] and optional shared dictionary,
  /// returning a borrowed slice into either `data` (on bypass) or reusable scratch memory.
  pub fn encode_ref_with_policy<'a, P: CodecPolicy>(
    &'a mut self,
    data: &'a [u8],
    tier: TierProfile,
    inherited_high_entropy: bool,
    policy: &P,
    dict: Option<&PreparedDict>,
  ) -> Result<EncodedRef<'a>, CodecError> {
    let raw_len = data.len();
    let target = match select_codec_or_bypass(data, tier, inherited_high_entropy, policy) {
      Ok(target) => target,
      Err(high_entropy_hint) => {
        return Ok(EncodedRef {
          codec: CodecKind::Raw,
          payload: data,
          raw_len,
          high_entropy_hint,
          dict_id: 0,
        });
      }
    };
    self.encode_selected_ref(data, tier, target, policy, dict)
  }

  /// Compresses `data` with the pre-selected `target` codec under `policy`, bypassing codec
  /// selection. A `CodecKind::Raw` target returns the caller slice untouched without
  /// touching internal scratch state.
  pub(crate) fn encode_selected_ref<'a, P: CodecPolicy>(
    &'a mut self,
    data: &'a [u8],
    tier: TierProfile,
    target: CodecKind,
    policy: &P,
    dict: Option<&PreparedDict>,
  ) -> Result<EncodedRef<'a>, CodecError> {
    let raw_len = data.len();
    if target == CodecKind::Raw {
      return Ok(EncodedRef {
        codec: CodecKind::Raw,
        payload: data,
        raw_len,
        high_entropy_hint: false,
        dict_id: 0,
      });
    }

    let dict_id = dict.map_or(0, PreparedDict::dict_id);
    let bound = max_compressed_bound(target, raw_len);
    if bound <= self.scratch_retain_bytes {
      trim_scratch(&mut self.scratch, self.scratch_retain_bytes);
    }
    if self.scratch.len() < bound {
      self.scratch.resize(bound, 0);
    }

    let spec = CompressSpec {
      target,
      zstd_level: policy.zstd_level(tier),
      dict,
      missing_dict_id: policy.dict_id(tier),
    };
    let lz4_table = if raw_len < usize::from(u16::MAX) {
      &mut self.lz4_small
    } else {
      self.lz4_large.get_or_insert_with(CompressTable::large)
    };
    let written = compress_into_buf(
      lz4_table,
      &mut self.zstd_comp,
      &mut self.zstd_level,
      data,
      &mut self.scratch[..bound],
      spec,
    )?;

    if !policy.accepts_compressed(raw_len, written) {
      trim_scratch(&mut self.scratch, self.scratch_retain_bytes);
      return Ok(EncodedRef {
        codec: CodecKind::Raw,
        payload: data,
        raw_len,
        high_entropy_hint: false,
        dict_id: 0,
      });
    }

    Ok(EncodedRef {
      codec: target,
      payload: &self.scratch[..written],
      raw_len,
      high_entropy_hint: false,
      dict_id: if target == CodecKind::MzstdSolidSubBlock || dict.is_some() {
        dict_id
      } else {
        0
      },
    })
  }

  /// Encodes `data` under `tier` using [`DefaultCodecPolicy`].
  pub fn encode(
    &mut self,
    data: &[u8],
    tier: TierProfile,
    inherited_high_entropy: bool,
  ) -> Result<EncodedFrame, CodecError> {
    let policy = DefaultCodecPolicy::new();
    self.encode_with_policy(data, tier, inherited_high_entropy, &policy, None)
  }

  /// Encodes `data` under a caller-supplied [`CodecPolicy`] and optional shared dictionary.
  pub fn encode_with_policy<P: CodecPolicy>(
    &mut self,
    data: &[u8],
    tier: TierProfile,
    inherited_high_entropy: bool,
    policy: &P,
    dict: Option<&PreparedDict>,
  ) -> Result<EncodedFrame, CodecError> {
    let encoded = self.encode_ref_with_policy(data, tier, inherited_high_entropy, policy, dict)?;
    let out = EncodedFrame {
      codec: encoded.codec,
      payload: encoded.payload.to_vec(),
      raw_len: encoded.raw_len,
      high_entropy_hint: encoded.high_entropy_hint,
      dict_id: encoded.dict_id,
    };
    trim_scratch(&mut self.scratch, self.scratch_retain_bytes);
    Ok(out)
  }

  /// Encodes `data` directly into caller-owned `dst` when `dst` covers the worst-case bound,
  /// or via reusable scratch memory with a single copy when `dst` is tight (`>= data.len()`).
  pub fn encode_into<P: CodecPolicy>(
    &mut self,
    data: &[u8],
    dst: &mut [u8],
    opts: EncodeOpts<'_, P>,
  ) -> Result<EncodedSlice, CodecError> {
    let EncodeOpts {
      tier,
      inherited_high_entropy,
      policy,
      dict,
    } = opts;
    let raw_len = data.len();
    if dst.len() < raw_len {
      return Err(CodecError::OutputTooSmall);
    }
    let target = match select_codec_or_bypass(data, tier, inherited_high_entropy, policy) {
      Ok(target) => target,
      Err(high_entropy_hint) => {
        dst[..raw_len].copy_from_slice(data);
        return Ok(EncodedSlice {
          codec: CodecKind::Raw,
          stored_len: raw_len,
          high_entropy_hint,
          dict_id: 0,
        });
      }
    };

    let dict_id = dict.map_or(0, PreparedDict::dict_id);
    let bound = max_compressed_bound(target, raw_len);
    let spec = CompressSpec {
      target,
      zstd_level: policy.zstd_level(tier),
      dict,
      missing_dict_id: policy.dict_id(tier),
    };

    let lz4_table = if raw_len < usize::from(u16::MAX) {
      &mut self.lz4_small
    } else {
      self.lz4_large.get_or_insert_with(CompressTable::large)
    };
    let used_direct = dst.len() >= bound;
    let out_buf = if used_direct {
      &mut dst[..bound]
    } else {
      if self.scratch.len() < bound {
        self.scratch.resize(bound, 0);
      }
      &mut self.scratch[..bound]
    };
    let written = compress_into_buf(
      lz4_table,
      &mut self.zstd_comp,
      &mut self.zstd_level,
      data,
      out_buf,
      spec,
    )?;

    if !policy.accepts_compressed(raw_len, written) {
      dst[..raw_len].copy_from_slice(data);
      if !used_direct {
        trim_scratch(&mut self.scratch, self.scratch_retain_bytes);
      }
      return Ok(EncodedSlice {
        codec: CodecKind::Raw,
        stored_len: raw_len,
        high_entropy_hint: false,
        dict_id: 0,
      });
    }
    if !used_direct {
      dst[..written].copy_from_slice(&self.scratch[..written]);
      trim_scratch(&mut self.scratch, self.scratch_retain_bytes);
    }
    Ok(EncodedSlice {
      codec: target,
      stored_len: written,
      high_entropy_hint: false,
      dict_id: if target == CodecKind::MzstdSolidSubBlock || dict.is_some() {
        dict_id
      } else {
        0
      },
    })
  }

  /// Decodes `src` with an optional shared dictionary, returning a borrowed slice into `src`
  /// on `Raw` or reusable internal scratch storage otherwise, avoiding full zero-fill on Zstd
  /// and cold/growing LZ4 buffers.
  pub fn decode_ref<'a>(
    &'a mut self,
    codec: CodecKind,
    src: &'a [u8],
    raw_len: usize,
    dict: Option<&DecodeDict>,
  ) -> Result<&'a [u8], CodecError> {
    if raw_len > self.max_frame_raw_bytes {
      return Err(CodecError::RawLenExceeded {
        raw_len,
        max_raw_bytes: self.max_frame_raw_bytes,
      });
    }
    if codec == CodecKind::Raw {
      if src.len() != raw_len {
        return Err(CodecError::DecompressLenMismatch {
          expected: raw_len,
          actual: src.len(),
        });
      }
      return Ok(src);
    }
    if raw_len <= self.scratch_retain_bytes {
      trim_scratch(&mut self.decode_scratch, self.scratch_retain_bytes);
    }
    if codec == CodecKind::Lz4Fast {
      if self.decode_scratch.capacity() < raw_len {
        self.decode_scratch = decode_lz4_new(src, raw_len)?;
      } else {
        if self.decode_scratch.len() < raw_len {
          self.decode_scratch.resize(raw_len, 0);
        }
        decode_lz4_or_raw(codec, src, raw_len, &mut self.decode_scratch[..raw_len])?;
      }
      return Ok(&self.decode_scratch[..raw_len]);
    }
    let dec = get_or_init_decomp(
      &mut self.zstd_decomp,
      self.max_frame_raw_bytes,
      self.max_window_log,
    )?;
    self.decode_scratch.clear();
    decompress_zstd_into(dec, codec, src, raw_len, &mut self.decode_scratch, dict)?;
    Ok(&self.decode_scratch[..raw_len])
  }

  /// Decodes `src` with an optional shared dictionary into caller-owned reusable `out`,
  /// clearing existing contents and avoiding full zero-fill on `Raw`, `Mzstd`, and cold/growing LZ4 buffers.
  pub fn decode_to_vec(
    &mut self,
    codec: CodecKind,
    src: &[u8],
    raw_len: usize,
    out: &mut Vec<u8>,
    dict: Option<&DecodeDict>,
  ) -> Result<(), CodecError> {
    if raw_len > self.max_frame_raw_bytes {
      return Err(CodecError::RawLenExceeded {
        raw_len,
        max_raw_bytes: self.max_frame_raw_bytes,
      });
    }
    match codec {
      CodecKind::Raw => {
        if src.len() != raw_len {
          return Err(CodecError::DecompressLenMismatch {
            expected: raw_len,
            actual: src.len(),
          });
        }
        out.clear();
        out.extend_from_slice(src);
        Ok(())
      }
      CodecKind::Lz4Fast => {
        if out.capacity() < raw_len {
          *out = decode_lz4_new(src, raw_len)?;
          return Ok(());
        }
        if out.len() < raw_len {
          out.resize(raw_len, 0);
        } else {
          out.truncate(raw_len);
        }
        match decode_lz4_or_raw(codec, src, raw_len, out) {
          Ok(()) => Ok(()),
          Err(err) => {
            out.clear();
            Err(err)
          }
        }
      }
      CodecKind::MzstdFrame | CodecKind::MzstdSolidSubBlock => {
        let dec = get_or_init_decomp(
          &mut self.zstd_decomp,
          self.max_frame_raw_bytes,
          self.max_window_log,
        )?;
        out.clear();
        decompress_zstd_into(dec, codec, src, raw_len, out, dict)
      }
    }
  }

  /// Decodes `src` into caller-provided `out` slice of length `raw_len`.
  pub fn decode_into(
    &mut self,
    codec: CodecKind,
    src: &[u8],
    raw_len: usize,
    out: &mut [u8],
    dict: Option<&DecodeDict>,
  ) -> Result<(), CodecError> {
    if raw_len > self.max_frame_raw_bytes {
      return Err(CodecError::RawLenExceeded {
        raw_len,
        max_raw_bytes: self.max_frame_raw_bytes,
      });
    }
    if matches!(codec, CodecKind::MzstdFrame | CodecKind::MzstdSolidSubBlock) {
      let dec = get_or_init_decomp(
        &mut self.zstd_decomp,
        self.max_frame_raw_bytes,
        self.max_window_log,
      )?;
      return decode_into_buf(dec, codec, src, raw_len, out, dict);
    }
    decode_lz4_or_raw(codec, src, raw_len, out)
  }
}

fn decode_lz4_new(src: &[u8], raw_len: usize) -> Result<Vec<u8>, CodecError> {
  let out = lz4_decompress(src, raw_len).map_err(|_| CodecError::CorruptInput)?;
  if out.len() != raw_len {
    return Err(CodecError::DecompressLenMismatch {
      expected: raw_len,
      actual: out.len(),
    });
  }
  Ok(out)
}

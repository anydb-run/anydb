//! Media/archive magic detection and FearlessSIMD entropy fast-screening.

use fearless_simd::{Level, Simd, SimdBase, SimdMask, dispatch, u8x32};

/// Minimum input length (4 KiB) that triggers SIMD byte-distribution sampling.
pub const ENTROPY_PROBE_MIN_BYTES: usize = 4096;

/// Sample window size (4 KiB) inspected across large inputs.
pub const ENTROPY_SAMPLE_BYTES: usize = 4096;

/// Stage-1 early-exit prefix size (512 B) screened before inspecting the full 4 KiB sample.
const ENTROPY_FAST_STAGE_BYTES: usize = 512;

/// Per-window sample size (1 KiB) used across head, middle, and tail for inputs > 4 KiB.
const ENTROPY_MULTI_WINDOW_BYTES: usize = ENTROPY_SAMPLE_BYTES / 4;

/// Outcome of magic-byte and SIMD entropy probing on an input payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntropyReport {
  /// True when magic headers or SIMD byte distribution indicate incompressible data.
  pub high_entropy: bool,
  /// True when a known compressed media or archive magic header matched.
  pub magic_bypass: bool,
  /// Number of distinct byte values observed in the sampled prefix (`0..=256`).
  pub unique_bytes: u16,
  /// Highest single-byte frequency in the sampled prefix.
  pub max_freq: u16,
}

/// Checks leading bytes for well-known pre-compressed media and archive formats
/// (JPEG, PNG, WebP, MP4/HEIC/AVIF, GZIP, ZSTD, ZIP, XZ, BZIP2, LZ4, OGG, FLAC).
#[inline]
pub fn has_incompressible_magic(data: &[u8]) -> bool {
  if data.len() < 3 {
    return false;
  }
  // JPEG: FF D8 FF
  if data[0] == 0xFF && data[1] == 0xD8 && data[2] == 0xFF {
    return true;
  }
  // GZIP: 1F 8B 08
  if data[0] == 0x1F && data[1] == 0x8B && data[2] == 0x08 {
    return true;
  }
  // BZIP2: BZh
  if data[0] == b'B' && data[1] == b'Z' && data[2] == b'h' {
    return true;
  }
  if data.len() < 4 {
    return false;
  }
  let head4 = [data[0], data[1], data[2], data[3]];
  // ZSTD frame magic: 28 B5 2F FD
  if head4 == [0x28, 0xB5, 0x2F, 0xFD]
    // LZ4 frame magic: 04 22 4D 18
    || head4 == [0x04, 0x22, 0x4D, 0x18]
    // ZIP local file header: PK\x03\x04
    || head4 == [0x50, 0x4B, 0x03, 0x04]
    // OGG / FLAC
    || head4 == *b"OggS"
    || head4 == *b"fLaC"
  {
    return true;
  }
  if data.len() >= 6 && data[..6] == [0xFD, 0x37, 0x7A, 0x58, 0x5A, 0x00] {
    return true;
  }
  if data.len() >= 8 {
    // PNG: 89 50 4E 47 0D 0A 1A 0A
    if data[..8] == [0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A] {
      return true;
    }
    // ISO Base Media (MP4 / HEIC / HEIF / AVIF): bytes 4..8 == "ftyp"
    if data[4..8] == *b"ftyp" {
      return true;
    }
  }
  // WebP: RIFF....WEBP
  data.len() >= 12 && data[..4] == *b"RIFF" && data[8..12] == *b"WEBP"
}

#[inline(always)]
fn simd_scan_range<S: Simd>(
  simd: S,
  sample: &[u8],
  start_off: usize,
  end_off: usize,
  hist: &mut [u16; 256],
) -> usize {
  let mut same_adj = 0_usize;
  let mut off = start_off;
  if off == 0
    && end_off >= 32
    && let Some((first, _)) = sample.split_first_chunk::<32>()
  {
    let mut shifted = [0_u8; 32];
    shifted[0] = first[0] ^ 1;
    shifted[1..].copy_from_slice(&first[..31]);
    let v0 = u8x32::load_array_ref(simd, first);
    let p0 = u8x32::load_array_ref(simd, &shifted);
    same_adj += v0.simd_eq(p0).to_bitmask().count_ones() as usize;
    for &b in first {
      hist[usize::from(b)] += 1;
    }
    off = 32;
  }

  while off + 32 <= end_off {
    if let (Some((chunk, _)), Some((prev_arr, _))) = (
      sample[off..].split_first_chunk::<32>(),
      sample[off - 1..].split_first_chunk::<32>(),
    ) {
      let v = u8x32::load_array_ref(simd, chunk);
      let prev_v = u8x32::load_array_ref(simd, prev_arr);
      same_adj += v.simd_eq(prev_v).to_bitmask().count_ones() as usize;
      for &b in chunk {
        hist[usize::from(b)] += 1;
      }
    }
    off += 32;
  }

  while off < end_off {
    let b = sample[off];
    if off > 0 && b == sample[off - 1] {
      same_adj += 1;
    }
    hist[usize::from(b)] += 1;
    off += 1;
  }
  same_adj
}

#[inline]
fn hist_stats(hist: &[u16; 256]) -> (u16, u16) {
  let mut unique_bytes = 0_u16;
  let mut max_freq = 0_u16;
  for &cnt in hist {
    if cnt > 0 {
      unique_bytes += 1;
      if cnt > max_freq {
        max_freq = cnt;
      }
    }
  }
  (unique_bytes, max_freq)
}

/// Probes `data` for media/archive headers and high-entropy byte distributions.
///
/// Inputs shorter than [`ENTROPY_PROBE_MIN_BYTES`] skip statistical sampling
/// and only check incompressible magic headers. Large inputs run a 512 B SIMD
/// Stage-1 fast exit before scanning either the remaining prefix (for inputs
/// up to [`ENTROPY_SAMPLE_BYTES`]) or four evenly spaced 1 KiB windows across
/// head, middle, and tail totaling [`ENTROPY_SAMPLE_BYTES`].
pub fn probe_entropy(data: &[u8]) -> EntropyReport {
  if has_incompressible_magic(data) {
    return EntropyReport {
      high_entropy: true,
      magic_bypass: true,
      unique_bytes: 0,
      max_freq: 0,
    };
  }
  if data.len() < ENTROPY_PROBE_MIN_BYTES {
    return EntropyReport {
      high_entropy: false,
      magic_bypass: false,
      unique_bytes: 0,
      max_freq: 0,
    };
  }

  let mut hist = [0_u16; 256];
  let level = Level::try_detect().unwrap_or_else(Level::baseline);

  let same_adj_1 = dispatch!(
    level,
    simd => simd_scan_range(
      simd,
      &data[..ENTROPY_FAST_STAGE_BYTES],
      0,
      ENTROPY_FAST_STAGE_BYTES,
      &mut hist,
    )
  );
  let (unique_1, max_freq_1) = hist_stats(&hist);
  if unique_1 < 180 || same_adj_1 >= 24 {
    return EntropyReport {
      high_entropy: false,
      magic_bypass: false,
      unique_bytes: unique_1,
      max_freq: max_freq_1,
    };
  }

  let (sample_len, same_adj_rest) = if data.len() <= ENTROPY_SAMPLE_BYTES {
    let sample_len = data.len();
    let rest = dispatch!(
      level,
      simd => simd_scan_range(
        simd,
        &data[..sample_len],
        ENTROPY_FAST_STAGE_BYTES,
        sample_len,
        &mut hist,
      )
    );
    (sample_len, rest)
  } else {
    // Sample 4 non-overlapping 1 KiB windows (head, mid1, mid2, tail) totaling 4096 B
    // so an incompressible prefix followed by a compressible body does not bypass compression.
    let win = ENTROPY_MULTI_WINDOW_BYTES;
    let span = data.len() - win;
    let step = span / 3;
    let head = &data[..win];
    let mid1 = &data[step..step + win];
    let mid2 = &data[step * 2..step * 2 + win];
    let tail = &data[span..];
    let rest = dispatch!(level, simd => {
      simd_scan_range(simd, head, ENTROPY_FAST_STAGE_BYTES, win, &mut hist)
        + simd_scan_range(simd, mid1, 0, win, &mut hist)
        + simd_scan_range(simd, mid2, 0, win, &mut hist)
        + simd_scan_range(simd, tail, 0, win, &mut hist)
    });
    (ENTROPY_SAMPLE_BYTES, rest)
  };

  let same_adj = same_adj_1 + same_adj_rest;
  let (unique_bytes, max_freq) = hist_stats(&hist);

  // Uniform random 4 KiB bytes have ~255-256 unique symbols, max_freq ~ 32 (< 85),
  // and ~16 adjacent equal bytes (< 256).
  let high_entropy = usize::from(unique_bytes) >= 232
    && usize::from(max_freq).saturating_mul(48) <= sample_len
    && same_adj.saturating_mul(16) <= sample_len;

  EntropyReport {
    high_entropy,
    magic_bypass: false,
    unique_bytes,
    max_freq,
  }
}

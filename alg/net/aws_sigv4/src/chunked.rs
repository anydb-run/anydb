use core::{
  fmt,
  mem::{replace, take},
  str::from_utf8,
};

use crc32c_simd::Crc32IeeeHasher as Crc32Hasher;
use sha1::Sha1;
use sha2::{Digest as _, Sha256};

use crate::{
  Error, Result,
  crypto::{
    Crc32cHasher, EMPTY_SHA256_HEX, ct_eq, encode_hex_32, hmac_sha256_parts, parse_sha256_hex,
    sha256_hex, wipe_bytes,
  },
  uri::collapse_ows,
};

const CHUNK_HDR_MAX_BYTES: usize = 16 * 1024;
const TRAILER_MAX_BYTES: usize = 64 * 1024;

/// Supported `aws-chunked` streaming signature modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamingKind {
  /// `STREAMING-AWS4-HMAC-SHA256-PAYLOAD`: signed chunks, no trailers.
  Signed,
  /// `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER`: signed chunks and signed checksum trailers.
  SignedTrailer,
  /// `STREAMING-UNSIGNED-PAYLOAD-TRAILER`: unsigned chunks with verified checksum trailers.
  UnsignedTrailer,
}

/// Supported S3 trailing checksum algorithms in `x-amz-trailer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChecksumAlg {
  /// IEEE CRC32 (`x-amz-checksum-crc32`).
  Crc32,
  /// Castagnoli CRC32C (`x-amz-checksum-crc32c`).
  Crc32c,
  /// SHA-1 (`x-amz-checksum-sha1`).
  Sha1,
  /// SHA-256 (`x-amz-checksum-sha256`).
  Sha256,
}

impl ChecksumAlg {
  /// Parses a lowercase `x-amz-checksum-*` header name into [`ChecksumAlg`].
  #[must_use]
  pub fn from_header_name(lower_name: &str) -> Option<Self> {
    match lower_name {
      "x-amz-checksum-crc32" => Some(Self::Crc32),
      "x-amz-checksum-crc32c" => Some(Self::Crc32c),
      "x-amz-checksum-sha1" => Some(Self::Sha1),
      "x-amz-checksum-sha256" => Some(Self::Sha256),
      _ => None,
    }
  }

  /// Canonical lowercase header name for this checksum algorithm.
  #[must_use]
  pub const fn header_name(self) -> &'static str {
    match self {
      Self::Crc32 => "x-amz-checksum-crc32",
      Self::Crc32c => "x-amz-checksum-crc32c",
      Self::Sha1 => "x-amz-checksum-sha1",
      Self::Sha256 => "x-amz-checksum-sha256",
    }
  }

  /// Expected raw digest byte length.
  #[must_use]
  pub const fn digest_len(self) -> usize {
    match self {
      Self::Crc32 | Self::Crc32c => 4,
      Self::Sha1 => 20,
      Self::Sha256 => 32,
    }
  }
}

enum TrailerHasher {
  Crc32(Crc32Hasher),
  Crc32c(Crc32cHasher),
  Sha1(Sha1),
  Sha256(Sha256),
}

impl TrailerHasher {
  fn new(alg: ChecksumAlg) -> Self {
    match alg {
      ChecksumAlg::Crc32 => Self::Crc32(Crc32Hasher::new()),
      ChecksumAlg::Crc32c => Self::Crc32c(Crc32cHasher::new()),
      ChecksumAlg::Sha1 => Self::Sha1(Sha1::new()),
      ChecksumAlg::Sha256 => Self::Sha256(Sha256::new()),
    }
  }

  fn update(&mut self, data: &[u8]) {
    match self {
      Self::Crc32(h) => h.update(data),
      Self::Crc32c(h) => h.update(data),
      Self::Sha1(h) => h.update(data),
      Self::Sha256(h) => h.update(data),
    }
  }

  fn finalize_raw(self) -> ([u8; 32], usize) {
    let mut out = [0_u8; 32];
    let len = match self {
      Self::Crc32(h) => {
        out[..4].copy_from_slice(&h.finalize().to_be_bytes());
        4
      }
      Self::Crc32c(h) => {
        out[..4].copy_from_slice(&h.finalize().to_be_bytes());
        4
      }
      Self::Sha1(h) => {
        out[..20].copy_from_slice(&h.finalize());
        20
      }
      Self::Sha256(h) => {
        out.copy_from_slice(&h.finalize());
        32
      }
    };
    (out, len)
  }
}

/// Configuration for [`ChunkedDecoder`].
#[derive(Clone, PartialEq, Eq)]
pub struct ChunkedConfig {
  /// Streaming mode (`Signed`, `SignedTrailer`, or `UnsignedTrailer`).
  pub kind: StreamingKind,
  /// Raw `x-amz-trailer` header value when trailer checksums are expected.
  pub trailer_header: Option<String>,
  /// Derived SigV4 signing key (`kSigning`).
  pub k_signing: [u8; 32],
  /// Request `x-amz-date` (`YYYYMMDDTHHMMSSZ`).
  pub amz_date: String,
  /// Credential scope `<YYYYMMDD>/<region>/<service>/aws4_request`.
  pub scope: String,
  /// 32-byte seed signature returned by `verify_request`.
  pub seed_sig: [u8; 32],
}

impl fmt::Debug for ChunkedConfig {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ChunkedConfig")
      .field("kind", &self.kind)
      .field("trailer_header", &self.trailer_header)
      .field("k_signing", &"[REDACTED]")
      .field("amz_date", &self.amz_date)
      .field("scope", &self.scope)
      .finish_non_exhaustive()
  }
}

impl ChunkedConfig {
  /// Creates configuration for `STREAMING-AWS4-HMAC-SHA256-PAYLOAD`.
  #[must_use]
  pub fn signed(
    k_signing: [u8; 32],
    amz_date: impl Into<String>,
    scope: impl Into<String>,
    seed_sig: [u8; 32],
  ) -> Self {
    Self {
      kind: StreamingKind::Signed,
      trailer_header: None,
      k_signing,
      amz_date: amz_date.into(),
      scope: scope.into(),
      seed_sig,
    }
  }

  /// Creates configuration for `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER`.
  #[must_use]
  pub fn signed_trailer(
    trailer_header: impl Into<String>,
    k_signing: [u8; 32],
    amz_date: impl Into<String>,
    scope: impl Into<String>,
    seed_sig: [u8; 32],
  ) -> Self {
    Self {
      kind: StreamingKind::SignedTrailer,
      trailer_header: Some(trailer_header.into()),
      k_signing,
      amz_date: amz_date.into(),
      scope: scope.into(),
      seed_sig,
    }
  }

  /// Creates configuration for `STREAMING-UNSIGNED-PAYLOAD-TRAILER`.
  #[must_use]
  pub fn unsigned_trailer(trailer_header: impl Into<String>) -> Self {
    Self {
      kind: StreamingKind::UnsignedTrailer,
      trailer_header: Some(trailer_header.into()),
      k_signing: [0_u8; 32],
      amz_date: String::new(),
      scope: String::new(),
      seed_sig: [0_u8; 32],
    }
  }
}

/// Output produced by [`ChunkedDecoder::push`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Step {
  /// Plaintext payload bytes extracted from the pushed slice.
  pub plain: Vec<u8>,
  /// `true` once the terminating `0`-length chunk and trailers (including final CRLF) have been verified.
  pub done: bool,
}

/// Verified checksum trailers returned by [`ChunkedDecoder::finish`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct VerifiedTrailers {
  /// Verified `(lowercase_header_name, base64_digest)` entries.
  pub checksum_li: Vec<(String, String)>,
}

impl VerifiedTrailers {
  /// Looks up a verified trailer digest by header name (ASCII case-insensitive).
  #[must_use]
  pub fn get(&self, name: &str) -> Option<&str> {
    self
      .checksum_li
      .iter()
      .find(|(k, _)| k.eq_ignore_ascii_case(name))
      .map(|(_, v)| v.as_str())
  }
}

enum Phase {
  NeedHeader,
  InData {
    rem: usize,
    chunk_hasher: Sha256,
    chunk_sig: Option<String>,
  },
  NeedChunkCrlf {
    chunk_hasher: Sha256,
    chunk_sig: Option<String>,
  },
  InTrailers,
  Done,
  Failed,
}

/// Pure synchronous, runtime-agnostic incremental `aws-chunked` decoder and verifier.
pub struct ChunkedDecoder {
  kind: StreamingKind,
  k_signing: [u8; 32],
  amz_date: String,
  scope: String,
  prev_sig: [u8; 64],
  trailer_hashers: Vec<(String, ChecksumAlg, TrailerHasher)>,
  verified_trailers: VerifiedTrailers,
  buf: Vec<u8>,
  trailer_line_start: usize,
  trailer_scan_off: usize,
  phase: Phase,
}

impl Drop for ChunkedDecoder {
  fn drop(&mut self) {
    wipe_bytes(&mut self.k_signing);
    wipe_bytes(&mut self.prev_sig);
  }
}

impl ChunkedDecoder {
  /// Creates a new `aws-chunked` incremental decoder from `cfg`.
  pub fn new(cfg: ChunkedConfig) -> Result<Self> {
    let mut trailer_hashers: Vec<(String, ChecksumAlg, TrailerHasher)> = Vec::new();
    if matches!(
      cfg.kind,
      StreamingKind::SignedTrailer | StreamingKind::UnsignedTrailer
    ) {
      let Some(raw_decl) = cfg
        .trailer_header
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
      else {
        return Err(Error::InvalidChunked(
          "missing x-amz-trailer header for streaming trailer upload",
        ));
      };
      for item in raw_decl.split(',') {
        let lower = item.trim().to_ascii_lowercase();
        let Some(alg) = ChecksumAlg::from_header_name(&lower) else {
          return Err(Error::InvalidChunked(
            "unsupported or duplicate x-amz-trailer checksum header",
          ));
        };
        if trailer_hashers.iter().any(|(name, ..)| name == &lower) {
          return Err(Error::InvalidChunked(
            "unsupported or duplicate x-amz-trailer checksum header",
          ));
        }
        trailer_hashers.push((lower, alg, TrailerHasher::new(alg)));
      }
    }
    Ok(Self {
      kind: cfg.kind,
      k_signing: cfg.k_signing,
      amz_date: cfg.amz_date,
      scope: cfg.scope,
      prev_sig: encode_hex_32(&cfg.seed_sig),
      trailer_hashers,
      verified_trailers: VerifiedTrailers::default(),
      buf: Vec::new(),
      trailer_line_start: 0,
      trailer_scan_off: 0,
      phase: Phase::NeedHeader,
    })
  }

  /// Feeds raw `aws-chunked` wire bytes into the decoder and returns verified plaintext slices.
  pub fn push(&mut self, bytes: &[u8]) -> Result<Step> {
    if bytes.is_empty() {
      if matches!(self.phase, Phase::Failed) {
        return Err(Error::InvalidChunked("aws-chunked decoder already failed"));
      }
      return Ok(Step {
        plain: Vec::new(),
        done: matches!(self.phase, Phase::Done),
      });
    }

    let mut plain = Vec::new();
    let mut cur = bytes;
    while !cur.is_empty() {
      match replace(&mut self.phase, Phase::Failed) {
        Phase::Failed => {
          return Err(Error::InvalidChunked("aws-chunked decoder already failed"));
        }
        Phase::Done => {
          return Err(Error::InvalidChunked(
            "trailing bytes after aws-chunked terminator",
          ));
        }
        Phase::NeedHeader => {
          let line_owned: Option<Vec<u8>> =
            if !self.buf.is_empty() && self.buf.last() == Some(&b'\r') && cur[0] == b'\n' {
              self.buf.pop();
              cur = &cur[1..];
              let owned = take(&mut self.buf);
              Some(owned)
            } else if let Some(pos) = cur.windows(2).position(|w| w == b"\r\n") {
              if self.buf.len() + pos > CHUNK_HDR_MAX_BYTES {
                return Err(Error::InvalidChunked("oversized aws-chunked header line"));
              }
              if self.buf.is_empty() {
                let line = &cur[..pos];
                cur = &cur[pos + 2..];
                self.enter_chunk_header(line)?;
                continue;
              }
              self.buf.extend_from_slice(&cur[..pos]);
              cur = &cur[pos + 2..];
              let owned = take(&mut self.buf);
              Some(owned)
            } else {
              if self.buf.len() + cur.len() > CHUNK_HDR_MAX_BYTES {
                return Err(Error::InvalidChunked("oversized aws-chunked header line"));
              }
              self.buf.extend_from_slice(cur);
              cur = &[];
              self.phase = Phase::NeedHeader;
              None
            };
          if let Some(line) = line_owned {
            self.enter_chunk_header(&line)?;
          }
        }
        Phase::InData {
          rem,
          mut chunk_hasher,
          chunk_sig,
        } => {
          let take = rem.min(cur.len());
          let slice = &cur[..take];
          chunk_hasher.update(slice);
          for (_, _, h) in &mut self.trailer_hashers {
            h.update(slice);
          }
          plain.extend_from_slice(slice);
          cur = &cur[take..];
          let next_rem = rem - take;
          if next_rem == 0 {
            self.phase = Phase::NeedChunkCrlf {
              chunk_hasher,
              chunk_sig,
            };
          } else {
            self.phase = Phase::InData {
              rem: next_rem,
              chunk_hasher,
              chunk_sig,
            };
          }
        }
        Phase::NeedChunkCrlf {
          chunk_hasher,
          chunk_sig,
        } => {
          let need = 2 - self.buf.len();
          let take = need.min(cur.len());
          self.buf.extend_from_slice(&cur[..take]);
          cur = &cur[take..];
          if self.buf.len() < 2 {
            if self.buf.first() != Some(&b'\r') {
              return Err(Error::InvalidChunked(
                "missing CRLF after aws-chunked chunk",
              ));
            }
            self.phase = Phase::NeedChunkCrlf {
              chunk_hasher,
              chunk_sig,
            };
          } else {
            if self.buf.as_slice() != b"\r\n" {
              return Err(Error::InvalidChunked(
                "missing CRLF after aws-chunked chunk",
              ));
            }
            self.buf.clear();
            let digest_bytes: [u8; 32] = chunk_hasher.finalize().into();
            let digest_hex = encode_hex_32(&digest_bytes);
            self.verify_chunk_sig(&digest_hex, chunk_sig.as_deref())?;
            self.phase = Phase::NeedHeader;
          }
        }
        Phase::InTrailers => {
          if self.kind == StreamingKind::Signed {
            if self.buf.len() + cur.len() > 2 {
              return Err(Error::InvalidChunked(
                "trailing bytes after final aws-chunked terminator",
              ));
            }
            self.buf.extend_from_slice(cur);
            cur = &[];
            if self.buf.len() == 2 {
              if self.buf.as_slice() != b"\r\n" {
                return Err(Error::InvalidChunked(
                  "trailing bytes after final aws-chunked terminator",
                ));
              }
              self.buf.clear();
              self.phase = Phase::Done;
            } else {
              self.phase = Phase::InTrailers;
            }
          } else {
            if self.buf.len() + cur.len() > TRAILER_MAX_BYTES {
              return Err(Error::InvalidChunked(
                "aws-chunked trailers exceed maximum size",
              ));
            }
            self.buf.extend_from_slice(cur);
            cur = &[];
            if let Some(end_off) = scan_trailer_end(
              &self.buf,
              &mut self.trailer_line_start,
              &mut self.trailer_scan_off,
            ) {
              if end_off != self.buf.len() {
                return Err(Error::InvalidChunked(
                  "malformed or trailing bytes after aws-chunked trailers",
                ));
              }
              let trailer_bytes = take(&mut self.buf);
              self.verify_trailers(&trailer_bytes)?;
              self.phase = Phase::Done;
            } else {
              self.phase = Phase::InTrailers;
            }
          }
        }
      }
    }

    Ok(Step {
      plain,
      done: matches!(self.phase, Phase::Done),
    })
  }

  /// Finalizes decoding at EOF and returns verified trailer checksums.
  pub fn finish(mut self) -> Result<VerifiedTrailers> {
    match self.phase {
      Phase::Done => Ok(take(&mut self.verified_trailers)),
      Phase::NeedHeader => Err(Error::InvalidChunked(if self.buf.is_empty() {
        "missing zero-length terminating aws-chunked chunk"
      } else {
        "malformed aws-chunked header line"
      })),
      Phase::InData { .. } => Err(Error::InvalidChunked("truncated aws-chunked chunk payload")),
      Phase::NeedChunkCrlf { .. } => Err(Error::InvalidChunked(
        "missing CRLF after aws-chunked chunk",
      )),
      Phase::InTrailers => Err(Error::InvalidChunked("incomplete aws-chunked trailers")),
      Phase::Failed => Err(Error::InvalidChunked("aws-chunked decoder already failed")),
    }
  }

  fn enter_chunk_header(&mut self, raw_line: &[u8]) -> Result<()> {
    let line =
      from_utf8(raw_line).map_err(|_| Error::InvalidChunked("non-UTF-8 aws-chunked header"))?;
    let (len_hex, chunk_sig) = match line.split_once(';') {
      Some((len_s, ext)) => {
        let mut sig: Option<&str> = None;
        for param in ext.split(';') {
          if let Some(val) = param.trim().strip_prefix("chunk-signature=") {
            if sig.is_some() {
              return Err(Error::InvalidChunked("duplicate chunk-signature extension"));
            }
            sig = Some(val.trim());
          }
        }
        (len_s.trim(), sig)
      }
      None => (line.trim(), None),
    };
    if len_hex.is_empty() || !len_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
      return Err(Error::InvalidChunked("invalid aws-chunked chunk size"));
    }
    let chunk_len = usize::from_str_radix(len_hex, 16)
      .map_err(|_| Error::InvalidChunked("invalid aws-chunked chunk size"))?;
    let chunk_sig_owned = chunk_sig.map(str::to_owned);

    if chunk_len == 0 {
      self.verify_chunk_sig(EMPTY_SHA256_HEX.as_bytes(), chunk_sig_owned.as_deref())?;
      self.trailer_line_start = 0;
      self.trailer_scan_off = 0;
      self.phase = Phase::InTrailers;
      return Ok(());
    }

    if chunk_len
      .checked_add(2)
      .is_none_or(|n| n > isize::MAX as usize)
    {
      return Err(Error::InvalidChunked("aws-chunked chunk size overflow"));
    }
    if matches!(
      self.kind,
      StreamingKind::Signed | StreamingKind::SignedTrailer
    ) && chunk_sig_owned.is_none()
    {
      return Err(Error::SignatureDoesNotMatch(
        "missing aws-chunked chunk-signature",
      ));
    }
    self.phase = Phase::InData {
      rem: chunk_len,
      chunk_hasher: Sha256::new(),
      chunk_sig: chunk_sig_owned,
    };
    Ok(())
  }

  fn verify_chunk_sig(&mut self, digest_hex: &[u8], provided: Option<&str>) -> Result<()> {
    if !matches!(
      self.kind,
      StreamingKind::Signed | StreamingKind::SignedTrailer
    ) {
      return Ok(());
    }
    let Some(provided_sig) = provided else {
      return Err(Error::SignatureDoesNotMatch(
        "missing aws-chunked chunk-signature",
      ));
    };
    let Some(provided_bytes) = parse_sha256_hex(provided_sig) else {
      return Err(Error::SignatureDoesNotMatch(
        "aws-chunked chunk signature mismatch",
      ));
    };
    let expected_bytes = hmac_sha256_parts(
      &self.k_signing,
      &[
        b"AWS4-HMAC-SHA256-PAYLOAD\n",
        self.amz_date.as_bytes(),
        b"\n",
        self.scope.as_bytes(),
        b"\n",
        &self.prev_sig,
        b"\n",
        EMPTY_SHA256_HEX.as_bytes(),
        b"\n",
        digest_hex,
      ],
    );
    if !ct_eq(&expected_bytes, &provided_bytes) {
      return Err(Error::SignatureDoesNotMatch(
        "aws-chunked chunk signature mismatch",
      ));
    }
    self.prev_sig = encode_hex_32(&expected_bytes);
    Ok(())
  }

  fn verify_trailers(&mut self, trailer_bytes: &[u8]) -> Result<()> {
    let mut cur = trailer_bytes;
    let mut parsed: Vec<(String, String)> = Vec::new();
    let mut trailer_sig: Option<String> = None;
    let mut saw_end = false;
    while let Some(crlf) = cur.windows(2).position(|w| w == b"\r\n") {
      let line_bytes = &cur[..crlf];
      cur = &cur[crlf + 2..];
      if line_bytes.is_empty() {
        saw_end = true;
        break;
      }
      let line = from_utf8(line_bytes)
        .map_err(|_| Error::InvalidChunked("non-UTF-8 aws-chunked trailer"))?;
      let Some((raw_k, raw_v)) = line.split_once(':') else {
        return Err(Error::InvalidChunked(
          "malformed aws-chunked trailer header line",
        ));
      };
      let name = raw_k.trim().to_ascii_lowercase();
      let val = collapse_ows(raw_v);
      if name == "x-amz-trailer-signature" {
        if self.kind != StreamingKind::SignedTrailer || trailer_sig.is_some() {
          return Err(Error::InvalidChunked(
            "unexpected or duplicate x-amz-trailer-signature",
          ));
        }
        trailer_sig = Some(val);
      } else if self.trailer_hashers.iter().any(|(decl, ..)| decl == &name)
        && !parsed.iter().any(|(k, _)| k == &name)
      {
        parsed.push((name, val));
      } else {
        return Err(Error::InvalidChunked(
          "undeclared or duplicate aws-chunked trailer header",
        ));
      }
    }
    if !saw_end || !cur.is_empty() {
      return Err(Error::InvalidChunked(
        "malformed or trailing bytes after aws-chunked trailers",
      ));
    }
    if parsed.len() != self.trailer_hashers.len() {
      return Err(Error::InvalidChunked(
        "missing declared checksum in aws-chunked trailers",
      ));
    }

    let hashers = take(&mut self.trailer_hashers);
    for (name, alg, hasher) in hashers {
      let Some((_, val)) = parsed.iter().find(|(k, _)| k == &name) else {
        return Err(Error::InvalidChunked(
          "missing declared checksum in aws-chunked trailers",
        ));
      };
      let provided_raw = byte_b64::decode(val.as_bytes())
        .map_err(|_| Error::InvalidChunked("invalid base64 trailer digest"))?;
      if provided_raw.len() != alg.digest_len() {
        return Err(Error::InvalidChunked("invalid base64 trailer digest"));
      }
      let (expected_raw, expected_len) = hasher.finalize_raw();
      if !ct_eq(&expected_raw[..expected_len], &provided_raw) {
        return Err(Error::TrailerDigestMismatch(
          "aws-chunked trailer checksum mismatch",
        ));
      }
    }

    if self.kind == StreamingKind::SignedTrailer {
      let Some(sig) = trailer_sig else {
        return Err(Error::SignatureDoesNotMatch(
          "missing x-amz-trailer-signature",
        ));
      };
      let Some(provided_sig) = parse_sha256_hex(&sig) else {
        return Err(Error::SignatureDoesNotMatch(
          "aws-chunked trailer signature mismatch",
        ));
      };
      parsed.sort_by(|a, b| a.0.cmp(&b.0));
      let mut canon = String::new();
      for (k, v) in &parsed {
        canon.push_str(k);
        canon.push(':');
        canon.push_str(v);
        canon.push('\n');
      }
      let trailer_hash = sha256_hex(canon.as_bytes());
      let expected = hmac_sha256_parts(
        &self.k_signing,
        &[
          b"AWS4-HMAC-SHA256-TRAILER\n",
          self.amz_date.as_bytes(),
          b"\n",
          self.scope.as_bytes(),
          b"\n",
          &self.prev_sig,
          b"\n",
          trailer_hash.as_bytes(),
        ],
      );
      if !ct_eq(&expected, &provided_sig) {
        return Err(Error::SignatureDoesNotMatch(
          "aws-chunked trailer signature mismatch",
        ));
      }
    }

    self.verified_trailers = VerifiedTrailers {
      checksum_li: parsed,
    };
    Ok(())
  }
}

fn scan_trailer_end(buf: &[u8], line_start: &mut usize, scan_off: &mut usize) -> Option<usize> {
  while *scan_off < buf.len() {
    if let Some(rel) = buf[*scan_off..].windows(2).position(|w| w == b"\r\n") {
      let crlf_pos = *scan_off + rel;
      let next_line = crlf_pos + 2;
      let is_empty_line = crlf_pos == *line_start;
      *line_start = next_line;
      *scan_off = next_line;
      if is_empty_line {
        return Some(next_line);
      }
    } else {
      *scan_off = buf.len().saturating_sub(1);
      break;
    }
  }
  None
}

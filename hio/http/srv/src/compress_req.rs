//! Bounded request-body `Content-Encoding` decoding with off-core offload.

use core::mem::swap;

use hio_buf::LocalBuf;
use hio_compress::{
  BuiltinCodec, BuiltinDecoder, CompressError, DEFAULT_CHUNK_CAP, DecodeLimit, Encoding,
  StreamDecoder, codec::CHAIN_BUF_RETAIN_MAX, parse_content_encoding_field_li,
};
use hio_exec::try_spawn_blocking;

use crate::{
  compress::{COMPRESS_OFFLOAD_MIN_LEN, CompressCfg, codec},
  h1::RequestHead,
  http::StatusCode,
  req_body::ReqBody,
};

/// Largest number of nested request codings this server accepts.
const MAX_REQ_LAYER_CNT: u8 = 2;

/// Largest decoder sliding window, in bytes.
const MAX_WINDOW_BYTE: usize = 8 * 1024 * 1024;

/// Compressed request size above which decoding offloads immediately off-core.
const DECOMPRESS_OFFLOAD_MIN_LEN: usize = 16 * 1024;

/// Probe chunk size used to detect high-expansion payloads on small inputs.
const DECODE_PROBE_CHUNK: usize = 1024;

/// Why a request body could not be decoded.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DecompressErr {
  /// A coding is unknown, malformed or nested too deeply.
  Unsupported,
  /// The decoded body would pass `max_body_len`.
  TooLarge,
  /// The compressed frame is truncated or corrupt.
  Corrupt,
  /// Offloading decompression to the blocking pool failed.
  Busy,
}

impl DecompressErr {
  /// Status code the server answers this failure with.
  pub(crate) fn status(self) -> StatusCode {
    match self {
      Self::Unsupported => StatusCode::UNSUPPORTED_MEDIA_TYPE,
      Self::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
      Self::Corrupt => StatusCode::BAD_REQUEST,
      Self::Busy => StatusCode::SERVICE_UNAVAILABLE,
    }
  }
}

/// Returns whether request decompression may be needed for `head`.
#[cfg(feature = "h2")]
#[inline]
pub(crate) fn needs_req_decompress(head: &RequestHead, cfg: CompressCfg) -> bool {
  cfg.enabled && cfg.req_decompress && head.header_all("content-encoding").next().is_some()
}

/// Decodes a request body according to its `Content-Encoding` field list.
///
/// Layers are applied in reverse order, `identity` costs nothing, and a body
/// that expands past `max_body_len` stops at the limit instead of being fully
/// materialised. `raw` is returned untouched when decoding is disabled or the
/// field list is empty/identity. Large and high-expansion payloads offload to
/// the blocking pool so the protocol event loop keeps serving other requests.
pub(crate) async fn decompress_request_body_async(
  head: &RequestHead,
  raw: LocalBuf,
  cfg: CompressCfg,
  max_body_len: usize,
) -> Result<LocalBuf, DecompressErr> {
  let Some(prep) = prepare_decompress(head, cfg, max_body_len)? else {
    return Ok(raw);
  };
  let mut body = raw;
  for encoding in prep.coding_li[..prep.cnt].iter().rev() {
    if *encoding == Encoding::Identity {
      continue;
    }
    body = decode_one_async(body, *encoding, cfg, prep.limit).await?;
  }
  Ok(body)
}

/// Wraps a streaming request body with the unified `Content-Encoding` decoder.
///
/// Returns `body` untouched when decoding is disabled or the field list is
/// empty/`identity`, and rejects unsupported or over-nested codings before the
/// handler runs so every protocol answers with the same status.
pub(crate) fn decompress_request_body_stream(
  head: &RequestHead,
  body: ReqBody,
  cfg: CompressCfg,
  max_body_len: usize,
) -> Result<ReqBody, DecompressErr> {
  let Some(decoder) = stream_decoder(head, cfg, max_body_len)? else {
    return Ok(body);
  };
  Ok(body.with_decompressor(decoder))
}

/// Builds the layered streaming decoder for a request head.
fn stream_decoder(
  head: &RequestHead,
  cfg: CompressCfg,
  max_body_len: usize,
) -> Result<Option<ReqDecompressor>, DecompressErr> {
  let Some(prep) = prepare_decompress(head, cfg, max_body_len)? else {
    return Ok(None);
  };
  let mut decoders = Vec::with_capacity(prep.cnt);
  for encoding in prep.coding_li[..prep.cnt].iter().rev() {
    if *encoding == Encoding::Identity {
      continue;
    }
    let key = codec(*encoding, cfg).ok_or(DecompressErr::Unsupported)?;
    let decoder: BuiltinDecoder = key.decoder(prep.limit).map_err(map_decode_err)?;
    decoders.push(decoder);
  }
  Ok(Some(ReqDecompressor {
    decoders,
    max_output_byte: max_body_len,
    out_cnt: 0,
    stage_a: Vec::new(),
    stage_b: Vec::new(),
  }))
}

/// Incremental layered decoder behind [`ReqBody`] streaming reads.
///
/// Each layer carries the shared [`DecodeLimit`], so decoded output stays
/// bounded by `max_body_len` without buffering the whole payload.
pub(crate) struct ReqDecompressor {
  /// Decoders in wire-decode order, outermost coding first.
  decoders: Vec<BuiltinDecoder>,
  /// Largest cumulative plaintext size accepted across all chunks.
  max_output_byte: usize,
  /// Plaintext bytes emitted so far.
  out_cnt: usize,
  /// Retained ping-pong staging buffer A for multi-layer chains.
  stage_a: Vec<u8>,
  /// Retained ping-pong staging buffer B for multi-layer chains.
  stage_b: Vec<u8>,
}

impl ReqDecompressor {
  /// Releases oversized staging buffers after a multi-layer burst.
  fn trim_stage_bufs(&mut self) {
    if self.stage_a.capacity() > CHAIN_BUF_RETAIN_MAX {
      self.stage_a = Vec::new();
    }
    if self.stage_b.capacity() > CHAIN_BUF_RETAIN_MAX {
      self.stage_b = Vec::new();
    }
  }

  /// Decodes one compressed chunk, appending plaintext to `dst`.
  pub(crate) fn push(&mut self, src: &[u8], dst: &mut Vec<u8>) -> Result<(), DecompressErr> {
    let before = dst.len();
    {
      let Some((last, rest)) = self.decoders.split_last_mut() else {
        dst.extend_from_slice(src);
        return self.account(dst.len() - before);
      };
      if rest.is_empty() {
        last
          .push_capped(src, dst, DEFAULT_CHUNK_CAP)
          .map_err(map_decode_err)?;
        return self.account(dst.len() - before);
      }
      self.stage_a.clear();
      rest[0]
        .push_capped(src, &mut self.stage_a, DEFAULT_CHUNK_CAP)
        .map_err(map_decode_err)?;
      for decoder in &mut rest[1..] {
        self.stage_b.clear();
        decoder
          .push_capped(&self.stage_a, &mut self.stage_b, DEFAULT_CHUNK_CAP)
          .map_err(map_decode_err)?;
        swap(&mut self.stage_a, &mut self.stage_b);
      }
      last
        .push_capped(&self.stage_a, dst, DEFAULT_CHUNK_CAP)
        .map_err(map_decode_err)?;
      self.trim_stage_bufs();
    }
    self.account(dst.len() - before)
  }

  /// Flushes every layer after the compressed input ended.
  pub(crate) fn finish(&mut self, dst: &mut Vec<u8>) -> Result<(), DecompressErr> {
    let before = dst.len();
    {
      let Some((last, rest)) = self.decoders.split_last_mut() else {
        return Ok(());
      };
      self.stage_a.clear();
      for decoder in rest {
        self.stage_b.clear();
        if !self.stage_a.is_empty() {
          decoder
            .push_capped(&self.stage_a, &mut self.stage_b, DEFAULT_CHUNK_CAP)
            .map_err(map_decode_err)?;
        }
        decoder.finish(&mut self.stage_b).map_err(map_decode_err)?;
        swap(&mut self.stage_a, &mut self.stage_b);
      }
      if !self.stage_a.is_empty() {
        last
          .push_capped(&self.stage_a, dst, DEFAULT_CHUNK_CAP)
          .map_err(map_decode_err)?;
      }
      last.finish(dst).map_err(map_decode_err)?;
      self.stage_a = Vec::new();
      self.stage_b = Vec::new();
    }
    self.account(dst.len() - before)
  }

  /// Adds `produced` plaintext bytes to the cumulative budget.
  fn account(&mut self, produced: usize) -> Result<(), DecompressErr> {
    self.out_cnt = self.out_cnt.saturating_add(produced);
    if self.out_cnt > self.max_output_byte {
      return Err(DecompressErr::TooLarge);
    }
    Ok(())
  }
}

/// Validated coding list and decoder limit parsed from a request head.
struct PreparedDecompress {
  coding_li: [Encoding; MAX_REQ_LAYER_CNT as usize],
  cnt: usize,
  limit: DecodeLimit,
}

/// Parses `Content-Encoding` and validates codecs before touching any payload bytes.
fn prepare_decompress(
  head: &RequestHead,
  cfg: CompressCfg,
  max_body_len: usize,
) -> Result<Option<PreparedDecompress>, DecompressErr> {
  if !cfg.enabled || !cfg.req_decompress {
    return Ok(None);
  }
  let mut coding_li = [Encoding::Identity; MAX_REQ_LAYER_CNT as usize];
  let cnt = parse_content_encoding_field_li(
    head.header_all("content-encoding").map(str::as_bytes),
    &mut coding_li,
  )
  .map_err(|_| DecompressErr::Unsupported)?;
  if cnt == 0 || coding_li[..cnt].iter().all(|c| *c == Encoding::Identity) {
    return Ok(None);
  }
  for encoding in &coding_li[..cnt] {
    if *encoding != Encoding::Identity && codec(*encoding, cfg).is_none() {
      return Err(DecompressErr::Unsupported);
    }
  }
  let limit = DecodeLimit::new()
    .with_max_window_byte(MAX_WINDOW_BYTE)
    .with_max_output_byte(max_body_len)
    .with_max_layer_cnt(MAX_REQ_LAYER_CNT);
  Ok(Some(PreparedDecompress {
    coding_li,
    cnt,
    limit,
  }))
}

/// Decodes one coding layer synchronously into a `Vec`.
fn decode_slice_layer(
  src: &[u8],
  key: BuiltinCodec,
  limit: DecodeLimit,
) -> Result<Vec<u8>, DecompressErr> {
  let mut decoder: BuiltinDecoder = key.decoder(limit).map_err(map_decode_err)?;
  let mut out = Vec::with_capacity(src.len().min(limit.max_output_byte).min(DEFAULT_CHUNK_CAP));
  decoder
    .push_capped(src, &mut out, DEFAULT_CHUNK_CAP)
    .map_err(map_decode_err)?;
  decoder.finish(&mut out).map_err(map_decode_err)?;
  Ok(out)
}

/// Decodes one coding layer asynchronously, offloading large or high-expansion inputs.
pub(crate) async fn decode_one_async(
  raw: LocalBuf,
  encoding: Encoding,
  cfg: CompressCfg,
  limit: DecodeLimit,
) -> Result<LocalBuf, DecompressErr> {
  let key = codec(encoding, cfg).ok_or(DecompressErr::Unsupported)?;
  if raw.len() >= DECOMPRESS_OFFLOAD_MIN_LEN {
    let input = raw.as_slice().to_vec();
    let Ok(handle) = try_spawn_blocking(move || decode_slice_layer(&input, key, limit)) else {
      return Err(DecompressErr::Busy);
    };
    drop(raw);
    let out = handle.await.map_err(|_| DecompressErr::Busy)??;
    return Ok(LocalBuf::from_vec(out));
  }
  let mut decoder: BuiltinDecoder = key.decoder(limit).map_err(map_decode_err)?;
  let mut out = Vec::with_capacity(raw.len().min(limit.max_output_byte).min(DEFAULT_CHUNK_CAP));
  let src = raw.as_slice();
  let mut off = 0usize;
  while off < src.len() {
    let end = (off + DECODE_PROBE_CHUNK).min(src.len());
    decoder
      .push(&src[off..end], &mut out)
      .map_err(map_decode_err)?;
    off = end;
    if out.len() >= COMPRESS_OFFLOAD_MIN_LEN && off < src.len() {
      let rem = src[off..].to_vec();
      let Ok(handle) = try_spawn_blocking(move || {
        decoder
          .push_capped(&rem, &mut out, DEFAULT_CHUNK_CAP)
          .map_err(map_decode_err)?;
        decoder.finish(&mut out).map_err(map_decode_err)?;
        Ok(out)
      }) else {
        return Err(DecompressErr::Busy);
      };
      drop(raw);
      let out = handle.await.map_err(|_| DecompressErr::Busy)??;
      return Ok(LocalBuf::from_vec(out));
    }
  }
  decoder.finish(&mut out).map_err(map_decode_err)?;
  Ok(LocalBuf::from_vec(out))
}

/// Maps a decoder failure onto the HTTP status class.
fn map_decode_err(err: CompressError) -> DecompressErr {
  match err {
    CompressError::OutputLimitExceeded => DecompressErr::TooLarge,
    CompressError::UnsupportedEncoding
    | CompressError::InvalidCoding
    | CompressError::TooManyLayer
    | CompressError::InvalidCfg => DecompressErr::Unsupported,
    _ => DecompressErr::Corrupt,
  }
}

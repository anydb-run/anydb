//! gRPC framing on top of [`crate::h2`].
//!
//! A message is a five-byte prefix (`0` compression flag plus a big-endian
//! length) followed by the encoded `prost` payload. Encoding writes straight
//! into a [`LocalBufMut`] through [`ProstBuf`], so no intermediate `Vec` is
//! allocated. Large frames may be gzip-compressed when the connection
//! configuration asks for it, with a per-frame fallback to identity encoding
//! when compression would not shrink the payload.

use std::{future::Future, str::from_utf8_unchecked, time::Instant};

use anydb_base::TimeoutBudget;
use hio::{
  buf::{AsyncReadRent, AsyncWriteRentVec, IoBufMut, LocalBuf, LocalBufMut},
  time::timeout_at,
};
use hio_compress::{
  CompressError, DecodeLimit, OneShotEncoder, StreamDecoder,
  deflate::DeflateDecoder,
  gzip::{GzipCfg, GzipDecoder, GzipOneShot, HTTP_GZIP_MAX_LEVEL},
};
use itoa::Buffer;
use prost::{
  Message,
  bytes::{BufMut, buf::UninitSlice},
};

use crate::{
  error::{GrpcError, STATUS_OK},
  h2::{EndStatus, GrpcReceiver, GrpcSender, H2Cfg, H2CoreConn, H2Event, reset_error},
};

/// Length of the gRPC length prefix.
const PREFIX_LEN: usize = 5;

/// gRPC frame flag for an uncompressed message.
const FLAG_IDENTITY: u8 = 0x00;

/// gRPC frame flag for a compressed message.
const FLAG_COMPRESSED: u8 = 0x01;

/// Default cap of one decompressed response frame: 64 MiB.
const DEFAULT_MAX_DECODE_BYTE_CNT: usize = 64 * 1024 * 1024;

/// Lowest gzip level accepted by `hio_compress`.
const MIN_GZIP_LEVEL: u8 = 1;

/// Highest gzip level accepted by `hio_compress`.
const MAX_GZIP_LEVEL: u8 = HTTP_GZIP_MAX_LEVEL as u8;

/// Largest value expressible in the eight-digit `grpc-timeout` field.
const MAX_TIMEOUT_VALUE: u128 = 99_999_999;

/// Outbound frame compression policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum GrpcCompression {
  /// Send every frame uncompressed.
  #[default]
  None,
  /// gzip-compress frames whose encoded size is at least `min_byte_cnt`.
  Gzip {
    /// gzip level clamped to `1..=9`.
    level: u8,
    /// Smallest encoded frame that may be compressed.
    min_byte_cnt: usize,
  },
}

impl GrpcCompression {
  /// Builds a gzip policy, clamping `level` to the supported range.
  pub fn gzip(level: u8, min_byte_cnt: usize) -> Self {
    Self::Gzip {
      level: level.clamp(MIN_GZIP_LEVEL, MAX_GZIP_LEVEL),
      min_byte_cnt,
    }
  }
}

/// Compression settings of one HTTP/2 connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GrpcCompressionCfg {
  /// Policy applied to outbound request frames.
  pub outbound: GrpcCompression,
  /// Whether responses may be gzip-compressed.
  pub accept_encoding: bool,
  /// Hard cap of one decompressed response frame.
  pub max_decode_byte_cnt: usize,
}

impl Default for GrpcCompressionCfg {
  fn default() -> Self {
    Self {
      outbound: GrpcCompression::None,
      accept_encoding: true,
      max_decode_byte_cnt: DEFAULT_MAX_DECODE_BYTE_CNT,
    }
  }
}

/// `grpc-encoding` value declared by the response stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub(crate) enum WireEncoding {
  /// Frames are not compressed.
  #[default]
  Identity,
  /// RFC 1952 gzip.
  Gzip,
  /// RFC 1950 zlib; accepted for TiKV clusters configured with `deflate`.
  Deflate,
  /// Any encoding this client does not implement.
  Unsupported,
}

impl WireEncoding {
  /// Parses one `grpc-encoding` header value, ignoring ASCII case.
  pub(crate) fn from_header(val: &str) -> Self {
    if val.eq_ignore_ascii_case("identity") {
      Self::Identity
    } else if val.eq_ignore_ascii_case("gzip") {
      Self::Gzip
    } else if val.eq_ignore_ascii_case("deflate") {
      Self::Deflate
    } else {
      Self::Unsupported
    }
  }
}

/// Units of the `grpc-timeout` value, from finest to coarsest.
const TIMEOUT_UNIT: [u8; 5] = *b"umSMH";

/// Divisors converting each unit into the next coarser one.
const TIMEOUT_DIVISOR: [u128; 4] = [1_000, 1_000, 60, 60];

/// Formats one `grpc-timeout` value into a stack buffer.
///
/// The value is scaled to the coarsest unit whose integer part still fits the
/// eight digits RFC 9110 allows for a gRPC timeout, and `itoa` writes the digits
/// without allocating.
fn format_timeout(deadline: Instant, now: Instant, buf: &mut [u8; 16]) -> &str {
  let mut value = deadline.saturating_duration_since(now).as_micros().max(1);
  let mut unit = 0usize;
  while value > MAX_TIMEOUT_VALUE && unit + 1 < TIMEOUT_UNIT.len() {
    value = value.div_ceil(TIMEOUT_DIVISOR[unit]);
    unit += 1;
  }
  // `value` is capped at `MAX_TIMEOUT_VALUE`, so the cast never truncates.
  let value = value.min(MAX_TIMEOUT_VALUE) as u64;
  let mut ib = Buffer::new();
  let text = ib.format(value);
  let len = text.len();
  buf[..len].copy_from_slice(text.as_bytes());
  buf[len] = TIMEOUT_UNIT[unit];
  // `itoa` writes ASCII digits and the unit byte is ASCII, so the prefix is
  // always valid UTF-8.
  // SAFETY: the buffer contains only ASCII bytes written above.
  unsafe { from_utf8_unchecked(&buf[..len + 1]) }
}

/// One gRPC channel bound to a single HTTP/2 connection.
pub struct GrpcChannel {
  conn: H2CoreConn,
}

impl GrpcChannel {
  /// Connects to `host:port` with plain h2c.
  pub async fn connect(host: &str, port: u16, cfg: H2Cfg) -> Result<Self, GrpcError> {
    Ok(Self {
      conn: H2CoreConn::connect(host, port, cfg).await?,
    })
  }

  /// Wraps an already connected transport split into read and write halves.
  ///
  /// The pumps are spawned on the executor entered on this thread, so the call
  /// must run inside a `hio` runtime.
  pub fn from_split<Rx, Tx>(host: &str, rx: Rx, tx: Tx, cfg: H2Cfg) -> Result<Self, GrpcError>
  where
    Rx: AsyncReadRent + 'static,
    Tx: AsyncWriteRentVec + 'static,
  {
    Ok(Self {
      conn: H2CoreConn::from_split(host, rx, tx, cfg)?,
    })
  }

  /// HTTP/2 configuration of the underlying connection.
  #[inline]
  pub fn cfg(&self) -> H2Cfg {
    self.conn.cfg()
  }

  /// Whether the connection may still carry new streams.
  #[inline]
  pub fn is_usable(&self) -> bool {
    self.conn.is_usable()
  }

  /// Compression settings of the underlying connection.
  #[inline]
  pub(crate) fn compression_cfg(&self) -> GrpcCompressionCfg {
    self.conn.compression_cfg()
  }

  /// Sends one unary request and decodes its single response.
  pub async fn unary<Req, Resp>(
    &self,
    path: &str,
    req: &Req,
    budget: TimeoutBudget,
    now: Instant,
  ) -> Result<Resp, GrpcError>
  where
    Req: Message,
    Resp: Message + Default,
  {
    self.unary_with(path, req, &[], budget, now).await
  }

  /// Sends one unary request with extra borrowed headers.
  async fn unary_with<Req, Resp>(
    &self,
    path: &str,
    req: &Req,
    extra_header_li: &[(&str, &str)],
    budget: TimeoutBudget,
    now: Instant,
  ) -> Result<Resp, GrpcError>
  where
    Req: Message,
    Resp: Message + Default,
  {
    if let Some(kind) = budget.expired_kind(now) {
      return Err(GrpcError::Timeout(kind));
    }
    // Propagate the caller deadline so a stalled link does not leave TiKV
    // executing a DAG or KV request after the client gave up. A bounded stack
    // array keeps the uncontended fast path allocation-free.
    const MAX_UNARY_HEADER: usize = 8;
    if extra_header_li.len() >= MAX_UNARY_HEADER {
      return Err(GrpcError::Protocol("too many unary headers"));
    }
    let mut header_buf: [(&str, &str); MAX_UNARY_HEADER] = [("", ""); MAX_UNARY_HEADER];
    header_buf[..extra_header_li.len()].copy_from_slice(extra_header_li);
    let mut header_cnt = extra_header_li.len();
    let mut timeout_buf = [0u8; 16];
    if let Some(deadline) = budget.effective_deadline() {
      header_buf[header_cnt] = (
        "grpc-timeout",
        format_timeout(deadline, now, &mut timeout_buf),
      );
      header_cnt += 1;
    }
    let inner = self.unary_inner(path, req, &header_buf[..header_cnt]);
    with_deadline(budget, inner).await
  }

  /// Body of [`GrpcChannel::unary_with`] without the deadline wrapper.
  async fn unary_inner<Req, Resp>(
    &self,
    path: &str,
    req: &Req,
    extra_li: &[(&str, &str)],
  ) -> Result<Resp, GrpcError>
  where
    Req: Message,
    Resp: Message + Default,
  {
    let mut stream = self.conn.open(path, extra_li)?;
    let max_decode_byte_cnt = self.conn.compression_cfg().max_decode_byte_cnt;
    let body = encode_msg_with(req, self.conn.compression_cfg())?;
    stream.send_body(body, true).await?;
    // Keep the first DATA buffer zero-copy and only spill when the response
    // spans several chunks.
    let mut first: Option<LocalBuf> = None;
    let mut spill = LocalBufMut::new();
    let mut spilled = false;
    let mut wire = WireEncoding::Identity;
    let status = loop {
      match stream.recv_event().await? {
        H2Event::Head(status) => {
          check_http_status(status)?;
          wire = stream.wire_encoding();
        }
        H2Event::Data(buf, _wire) => {
          let new_len = first.as_ref().map_or(0, LocalBuf::len)
            + if spilled { spill.len() } else { 0 }
            + buf.len();
          if new_len > max_decode_byte_cnt.saturating_add(PREFIX_LEN) {
            return Err(GrpcError::Protocol(
              "response frame exceeds max_decode_byte_cnt",
            ));
          }
          if spilled {
            spill.put_slice(buf.as_slice());
          } else if let Some(prev) = first.take() {
            spill.put_slice(prev.as_slice());
            spill.put_slice(buf.as_slice());
            spilled = true;
          } else {
            first = Some(buf);
          }
        }
        H2Event::End(status) => break status,
        H2Event::Reset(code) => return Err(reset_error(code)),
        H2Event::Closed => return Err(GrpcError::Closed),
      }
    };
    stream.finish();
    let status = match status {
      EndStatus::Status(status) => status,
      EndStatus::Missing => return Err(GrpcError::Protocol("missing grpc-status")),
      EndStatus::Invalid => return Err(GrpcError::Protocol("invalid grpc-status")),
    };
    if status.code != STATUS_OK {
      return Err(GrpcError::status(status));
    }
    let raw: &[u8] = if spilled {
      spill.as_slice()
    } else {
      first.as_ref().map_or(&[], LocalBuf::as_slice)
    };
    decode_one(raw, wire, max_decode_byte_cnt)
  }

  /// Opens a bidirectional stream and its request head.
  pub fn bidi_stream(
    &self,
    path: &str,
    extra_header_li: &[(&str, &str)],
  ) -> Result<(GrpcSender, GrpcReceiver), GrpcError> {
    let stream = self.conn.open(path, extra_header_li)?;
    Ok(stream.into_bidi())
  }
}

/// Races `fut` against the earliest deadline of `budget`.
///
/// The kind reported on expiry comes from the same deadline that fired, so an
/// expired statement, transaction and lock deadline keep their own SQLSTATE
/// instead of collapsing into a statement timeout.
pub(crate) async fn with_deadline<T, F>(budget: TimeoutBudget, fut: F) -> Result<T, GrpcError>
where
  F: Future<Output = Result<T, GrpcError>>,
{
  match budget.earliest_deadline_kind() {
    Some((deadline, kind)) => match timeout_at(deadline, fut).await {
      Ok(res) => res,
      Err(_elapsed) => Err(GrpcError::Timeout(kind)),
    },
    None => fut.await,
  }
}

/// Rejects a response head whose `:status` is not `200`.
pub(crate) fn check_http_status(status: u16) -> Result<(), GrpcError> {
  if status == 200 {
    Ok(())
  } else {
    Err(GrpcError::Protocol("response returned a non-200 status"))
  }
}

/// Decodes exactly one length-prefixed message from `raw`.
fn decode_one<M: Message + Default>(
  raw: &[u8],
  wire: WireEncoding,
  max_decode_byte_cnt: usize,
) -> Result<M, GrpcError> {
  if raw.len() < PREFIX_LEN {
    return Err(GrpcError::Protocol("response shorter than the gRPC prefix"));
  }
  let flag = raw[0];
  let len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
  let end = PREFIX_LEN
    .checked_add(len)
    .ok_or(GrpcError::Protocol("response length overflows"))?;
  if raw.len() != end {
    return Err(GrpcError::Protocol(
      "response length differs from its declared length",
    ));
  }
  let mut scratch = Vec::new();
  decode_payload(
    flag,
    &raw[PREFIX_LEN..end],
    wire,
    max_decode_byte_cnt,
    &mut scratch,
  )
}

/// Largest body a five-byte prefix can describe without overflowing a `u32`.
fn frame_cap(body_len: usize) -> Result<usize, GrpcError> {
  let total = PREFIX_LEN
    .checked_add(body_len)
    .ok_or(GrpcError::Protocol("message too large"))?;
  if u32::try_from(total).is_err() {
    return Err(GrpcError::Protocol("message too large"));
  }
  Ok(total)
}

/// Encodes one message into a prefixed buffer exactly once.
///
/// Both the identity and the compressed paths reuse this helper, so the
/// payload is never encoded twice.
fn encode_prefixed<M: Message>(msg: &M) -> Result<(LocalBufMut, usize), GrpcError> {
  let body_len = msg.encoded_len();
  let total = frame_cap(body_len)?;
  let mut out = LocalBufMut::with_shared_cap(total);
  out.put_slice(&[0u8; PREFIX_LEN]);
  {
    let mut writer = ProstBuf { buf: &mut out };
    msg.encode(&mut writer)?;
  }
  Ok((out, body_len))
}

/// Stamps the five-byte prefix of an already encoded identity frame.
fn finish_identity(mut out: LocalBufMut, body_len: usize) -> Result<LocalBuf, GrpcError> {
  let sent = u32::try_from(body_len).map_err(|_| GrpcError::Protocol("message too large"))?;
  out.as_mut_slice()[1..PREFIX_LEN].copy_from_slice(&sent.to_be_bytes());
  Ok(out.freeze())
}

/// Encodes one message with its five-byte gRPC prefix.
pub(crate) fn encode_msg<M: Message>(msg: &M) -> Result<LocalBuf, GrpcError> {
  let (out, body_len) = encode_prefixed(msg)?;
  finish_identity(out, body_len)
}

/// Encodes one message, compressing frames at or above the configured size.
///
/// Compression writes into a pre-sized vector that keeps room for the five-byte
/// prefix, and the unframed identity buffer is reused unchanged when gzip does
/// not shrink the payload.
pub(crate) fn encode_msg_with<M: Message>(
  msg: &M,
  cfg: GrpcCompressionCfg,
) -> Result<LocalBuf, GrpcError> {
  let GrpcCompression::Gzip {
    level,
    min_byte_cnt,
  } = cfg.outbound
  else {
    return encode_msg(msg);
  };
  if msg.encoded_len() < min_byte_cnt {
    return encode_msg(msg);
  }
  let (raw, body_len) = encode_prefixed(msg)?;
  let level = level.clamp(MIN_GZIP_LEVEL, MAX_GZIP_LEVEL);
  let cfg = GzipCfg::new()
    .with_level(u32::from(level))
    .map_err(|_| GrpcError::Protocol("gzip compression failed"))?;
  let mut compressed = Vec::with_capacity(PREFIX_LEN + (body_len / 2).max(256));
  compressed.resize(PREFIX_LEN, 0);
  GzipOneShot::new(cfg)
    .compress_into(&raw.as_slice()[PREFIX_LEN..], &mut compressed)
    .map_err(|_| GrpcError::Protocol("gzip compression failed"))?;
  let compressed_len = compressed.len() - PREFIX_LEN;
  if compressed_len >= body_len {
    return finish_identity(raw, body_len);
  }
  compressed[0] = FLAG_COMPRESSED;
  let sent = u32::try_from(compressed_len).map_err(|_| GrpcError::Protocol("message too large"))?;
  compressed[1..PREFIX_LEN].copy_from_slice(&sent.to_be_bytes());
  Ok(LocalBuf::from_vec(compressed))
}

/// Decodes one gRPC frame payload under the response stream's encoding.
///
/// Compressed frames are read through a reusable scratch buffer capped at
/// `max_decode_byte_cnt + 1`, so a gzip bomb is rejected before the whole
/// expansion is materialized.
pub(crate) fn decode_payload<M: Message + Default>(
  flag: u8,
  payload: &[u8],
  wire: WireEncoding,
  max_decode_byte_cnt: usize,
  scratch: &mut Vec<u8>,
) -> Result<M, GrpcError> {
  match flag {
    FLAG_IDENTITY => {
      if payload.len() > max_decode_byte_cnt {
        return Err(GrpcError::Protocol(
          "response frame exceeds max_decode_byte_cnt",
        ));
      }
      Ok(M::decode(payload)?)
    }
    FLAG_COMPRESSED => {
      let limit = DecodeLimit::new().with_max_output_byte(max_decode_byte_cnt);
      scratch.clear();
      match wire {
        WireEncoding::Identity => {
          return Err(GrpcError::Protocol(
            "compressed frame with identity encoding",
          ));
        }
        WireEncoding::Unsupported => {
          return Err(GrpcError::Protocol("unsupported grpc-encoding"));
        }
        WireEncoding::Gzip => {
          inflate_payload(
            GzipDecoder::new(limit),
            payload,
            scratch,
            "gzip decompression failed",
          )?;
        }
        WireEncoding::Deflate => {
          inflate_payload(
            DeflateDecoder::new(limit),
            payload,
            scratch,
            "deflate decompression failed",
          )?;
        }
      }
      Ok(M::decode(scratch.as_slice())?)
    }
    _ => Err(GrpcError::Protocol("unknown gRPC frame flag")),
  }
}

/// Decompresses `payload` into `scratch`, mapping output overflow separately.
fn inflate_payload<D: StreamDecoder>(
  mut decoder: D,
  payload: &[u8],
  scratch: &mut Vec<u8>,
  fail_msg: &'static str,
) -> Result<(), GrpcError> {
  let map_err = |err| match err {
    CompressError::OutputLimitExceeded => {
      GrpcError::Protocol("decompressed response exceeds max_decode_byte_cnt")
    }
    _ => GrpcError::Protocol(fail_msg),
  };
  decoder.push(payload, scratch).map_err(map_err)?;
  decoder.finish(scratch).map_err(map_err)?;
  Ok(())
}

impl GrpcReceiver {
  /// Waits for and decodes the next message of the response stream.
  pub async fn recv_msg<M: Message + Default>(&mut self) -> Result<M, GrpcError> {
    loop {
      if let Some(msg) = self.take_msg::<M>()? {
        return Ok(msg);
      }
      match self.recv_event().await? {
        H2Event::Head(status) => check_http_status(status)?,
        H2Event::Data(buf, _wire) => {
          // A single-frame message is decoded straight out of the received
          // buffer instead of being copied into the pending accumulator.
          let raw = buf.as_slice();
          if self.pending_buffer().is_empty() && raw.len() >= PREFIX_LEN {
            let len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
            let max_decode_byte_cnt = self.max_decode_byte_cnt();
            if len <= max_decode_byte_cnt && raw.len() == PREFIX_LEN + len {
              let wire = self.wire_encoding();
              let scratch = self.scratch_buffer();
              return decode_payload(
                raw[0],
                &raw[PREFIX_LEN..],
                wire,
                max_decode_byte_cnt,
                scratch,
              );
            }
          }
          self.pending_buffer().put_slice(raw);
        }
        H2Event::End(status) => {
          if !self.pending_buffer().is_empty() {
            return Err(GrpcError::Protocol("truncated message at end of stream"));
          }
          match status {
            EndStatus::Status(status) if status.code != STATUS_OK => {
              return Err(GrpcError::status(status));
            }
            EndStatus::Status(_) => return Err(GrpcError::Closed),
            EndStatus::Missing => return Err(GrpcError::Protocol("missing grpc-status")),
            EndStatus::Invalid => return Err(GrpcError::Protocol("invalid grpc-status")),
          }
        }
        H2Event::Reset(code) => return Err(reset_error(code)),
        H2Event::Closed => {
          return if self.pending_buffer().is_empty() {
            Err(GrpcError::Closed)
          } else {
            Err(GrpcError::Protocol("truncated message at end of stream"))
          };
        }
      }
    }
  }

  /// Extracts one complete message from the pending buffer.
  fn take_msg<M: Message + Default>(&mut self) -> Result<Option<M>, GrpcError> {
    let (flag, len) = {
      let pending = self.pending_buffer();
      if pending.len() < PREFIX_LEN {
        return Ok(None);
      }
      let head = pending.as_slice();
      (
        head[0],
        u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize,
      )
    };
    let max_decode_byte_cnt = self.max_decode_byte_cnt();
    if len > max_decode_byte_cnt {
      return Err(GrpcError::Protocol(
        "response frame exceeds max_decode_byte_cnt",
      ));
    }
    let end = PREFIX_LEN
      .checked_add(len)
      .ok_or(GrpcError::Protocol("response length overflows"))?;
    if self.pending_buffer().len() < end {
      return Ok(None);
    }
    let wire = self.wire_encoding();
    let frame = self.pending_buffer().split_to_frozen(end);
    let scratch = self.scratch_buffer();
    Ok(Some(decode_payload(
      flag,
      &frame.as_slice()[PREFIX_LEN..],
      wire,
      max_decode_byte_cnt,
      scratch,
    )?))
  }
}

/// Adapter that lets `prost` encode straight into [`LocalBufMut`].
struct ProstBuf<'a> {
  buf: &'a mut LocalBufMut,
}

// SAFETY: every method either only reports capacity or advances the length
// over bytes the caller already initialized.
unsafe impl BufMut for ProstBuf<'_> {
  #[inline]
  fn remaining_mut(&self) -> usize {
    self.buf.cap() - self.buf.len()
  }

  #[inline]
  fn chunk_mut(&mut self) -> &mut UninitSlice {
    let len = self.buf.len();
    let cap = self.buf.cap();
    // SAFETY: the buffer is borrowed exclusively for the whole call and the
    // returned slice is only inspected and written within this method.
    let uninit = unsafe { IoBufMut::as_uninit(self.buf) };
    // SAFETY: the pointer starts at the first unwritten byte of the buffer and
    // covers exactly the writable tail, which `advance_mut` later marks
    // initialized.
    unsafe { UninitSlice::from_raw_parts_mut(uninit.as_mut_ptr().cast::<u8>().add(len), cap - len) }
  }

  #[inline]
  unsafe fn advance_mut(&mut self, cnt: usize) {
    let len = self.buf.len() + cnt;
    // SAFETY: the caller wrote every byte in the advanced range, and the
    // length is clamped to the capacity.
    unsafe { self.buf.set_len(len) };
  }
}

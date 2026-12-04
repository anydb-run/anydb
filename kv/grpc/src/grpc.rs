//! gRPC framing on top of [`crate::h2`].
//!
//! A message is a five-byte prefix (`0` compression flag plus a big-endian
//! length) followed by the encoded `prost` payload. Encoding writes straight
//! into a [`LocalBufMut`] through [`ProstBuf`], so no intermediate `Vec` is
//! allocated. Large frames may be gzip-compressed when the connection
//! configuration asks for it, with a per-frame fallback to identity encoding
//! when compression would not shrink the payload.

use std::{
  io::{Read, Write},
  string::String,
  time::Instant,
};

use anydb_base::{TimeoutBudget, TimeoutKind};
use flate2::{
  Compression,
  read::{GzDecoder, ZlibDecoder},
  write::GzEncoder,
};
use hio::{
  buf::{IoBufMut, LocalBuf, LocalBufMut},
  time::timeout_at,
};
use prost::{
  Message,
  bytes::{BufMut, buf::UninitSlice},
};

use crate::{
  error::{GrpcError, GrpcStatus, STATUS_OK, STATUS_UNKNOWN},
  h2::{GrpcReceiver, GrpcSender, H2Cfg, H2CoreConn, H2Event, reset_error},
};

/// Length of the gRPC length prefix.
const PREFIX_LEN: usize = 5;

/// gRPC frame flag for an uncompressed message.
const FLAG_IDENTITY: u8 = 0x00;

/// gRPC frame flag for a compressed message.
const FLAG_COMPRESSED: u8 = 0x01;

/// Default gzip level used when compression is enabled.
pub const DEFAULT_GZIP_LEVEL: u8 = 2;

/// Default frame size at or above which outbound compression runs.
pub const DEFAULT_GZIP_MIN_BYTE_CNT: usize = 1024;

/// Default cap of one decompressed response frame: 64 MiB.
pub const DEFAULT_MAX_DECODE_BYTE_CNT: usize = 64 * 1024 * 1024;

/// Lowest gzip level accepted by `flate2`.
const MIN_GZIP_LEVEL: u8 = 1;

/// Highest gzip level accepted by `flate2`.
const MAX_GZIP_LEVEL: u8 = 9;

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
  /// gzip with the TiKV-recommended level and threshold.
  pub const GZIP: Self = Self::Gzip {
    level: DEFAULT_GZIP_LEVEL,
    min_byte_cnt: DEFAULT_GZIP_MIN_BYTE_CNT,
  };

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
pub enum WireEncoding {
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

/// Options of one unary call.
#[derive(Clone, Debug, Default)]
pub struct GrpcCallOpt {
  /// Extra HTTP/2 request headers.
  pub header_li: Vec<(String, String)>,
}

impl GrpcCallOpt {
  /// Builds options from borrowed header pairs.
  pub fn with_header_li(header_li: &[(&str, &str)]) -> Self {
    Self {
      header_li: header_li
        .iter()
        .map(|(name, val)| ((*name).to_string(), (*val).to_string()))
        .collect(),
    }
  }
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

  /// Wraps an existing HTTP/2 connection.
  #[inline]
  pub fn with_conn(conn: H2CoreConn) -> Self {
    Self { conn }
  }

  /// Underlying HTTP/2 connection.
  #[inline]
  pub fn conn(&self) -> &H2CoreConn {
    &self.conn
  }

  /// HTTP/2 configuration of the underlying connection.
  #[inline]
  pub fn cfg(&self) -> H2Cfg {
    self.conn.cfg()
  }

  /// Compression settings of the underlying connection.
  #[inline]
  pub fn compression_cfg(&self) -> GrpcCompressionCfg {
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
    self
      .unary_with(path, req, &GrpcCallOpt::default(), budget, now)
      .await
  }

  /// Sends one unary request with extra headers.
  pub async fn unary_with<Req, Resp>(
    &self,
    path: &str,
    req: &Req,
    opt: &GrpcCallOpt,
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
    let inner = self.unary_inner(path, req, opt);
    match budget.effective_deadline() {
      Some(deadline) => match timeout_at(deadline, inner).await {
        Ok(res) => res,
        Err(_elapsed) => Err(GrpcError::Timeout(
          budget
            .expired_kind(Instant::now())
            .unwrap_or(TimeoutKind::Statement),
        )),
      },
      None => inner.await,
    }
  }

  /// Body of [`GrpcChannel::unary_with`] without the deadline wrapper.
  async fn unary_inner<Req, Resp>(
    &self,
    path: &str,
    req: &Req,
    opt: &GrpcCallOpt,
  ) -> Result<Resp, GrpcError>
  where
    Req: Message,
    Resp: Message + Default,
  {
    let extra_li: Vec<(&str, &str)> = opt
      .header_li
      .iter()
      .map(|(name, val)| (name.as_str(), val.as_str()))
      .collect();
    let mut stream = self.conn.open(path, &extra_li)?;
    let max_decode_byte_cnt = self.conn.compression_cfg().max_decode_byte_cnt;
    let body = encode_msg_with(req, self.conn.compression_cfg())?;
    stream.send_body(body, true).await?;
    let mut acc = LocalBufMut::new();
    let mut wire = WireEncoding::Identity;
    let status = loop {
      match stream.recv_event().await? {
        H2Event::Head(field_li) => {
          check_http_status(&field_li)?;
          wire = stream.wire_encoding();
        }
        H2Event::Data(buf, _wire) => acc.put_slice(buf.as_slice()),
        H2Event::End(status) => break status,
        H2Event::Reset(code) => return Err(reset_error(code)),
        H2Event::Closed => return Err(GrpcError::Closed),
      }
    };
    stream.finish();
    let status = status.unwrap_or(GrpcStatus {
      code: STATUS_UNKNOWN,
      message: String::from("missing grpc-status"),
    });
    if status.code != STATUS_OK {
      return Err(GrpcError::Status(status));
    }
    decode_one(acc.as_slice(), wire, max_decode_byte_cnt)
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

/// Rejects a response head whose `:status` is not `200`.
pub(crate) fn check_http_status(field_li: &[(String, String)]) -> Result<(), GrpcError> {
  for (name, val) in field_li {
    if name == ":status" && val != "200" {
      return Err(GrpcError::Protocol("response returned a non-200 status"));
    }
  }
  Ok(())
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
  if raw.len() < end {
    return Err(GrpcError::Protocol(
      "response shorter than its declared length",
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

/// Encodes one message with its five-byte gRPC prefix.
pub(crate) fn encode_msg<M: Message>(msg: &M) -> Result<LocalBuf, GrpcError> {
  let body_len = msg.encoded_len();
  let mut out = LocalBufMut::with_shared_cap(PREFIX_LEN + body_len);
  out.put_slice(&[0u8; PREFIX_LEN]);
  {
    let mut writer = ProstBuf { buf: &mut out };
    msg.encode(&mut writer)?;
  }
  let total = out.len() - PREFIX_LEN;
  let total = u32::try_from(total).map_err(|_| GrpcError::Protocol("message too large"))?;
  out.as_mut_slice()[1..PREFIX_LEN].copy_from_slice(&total.to_be_bytes());
  Ok(out.freeze())
}

/// Encodes one message, compressing frames at or above the configured size.
///
/// The frame keeps flag `0x00` when compression is disabled, when the payload
/// is below `min_byte_cnt`, or when gzip would not make it smaller. Only a
/// strictly smaller gzip output is emitted with flag `0x01`.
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
  let raw = msg.encode_to_vec();
  let level = level.clamp(MIN_GZIP_LEVEL, MAX_GZIP_LEVEL);
  let compressed = gzip_payload(&raw, level)?;
  if compressed.len() >= raw.len() {
    return frame_from_body(FLAG_IDENTITY, &raw);
  }
  frame_from_body(FLAG_COMPRESSED, &compressed)
}

/// Builds one gRPC frame around an already encoded payload.
fn frame_from_body(flag: u8, payload: &[u8]) -> Result<LocalBuf, GrpcError> {
  let len = u32::try_from(payload.len()).map_err(|_| GrpcError::Protocol("message too large"))?;
  let mut out = LocalBufMut::with_shared_cap(PREFIX_LEN + payload.len());
  out.put_slice(&[flag]);
  out.put_slice(&len.to_be_bytes());
  out.put_slice(payload);
  Ok(out.freeze())
}

/// Compresses one payload as RFC 1952 gzip.
fn gzip_payload(raw: &[u8], level: u8) -> Result<Vec<u8>, GrpcError> {
  let mut enc = GzEncoder::new(Vec::new(), Compression::new(u32::from(level)));
  enc
    .write_all(raw)
    .map_err(|_| GrpcError::Protocol("gzip compression failed"))?;
  enc
    .finish()
    .map_err(|_| GrpcError::Protocol("gzip compression failed"))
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
      let limit = (max_decode_byte_cnt as u64).saturating_add(1);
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
          GzDecoder::new(payload)
            .take(limit)
            .read_to_end(scratch)
            .map_err(|_| GrpcError::Protocol("gzip decompression failed"))?;
        }
        WireEncoding::Deflate => {
          ZlibDecoder::new(payload)
            .take(limit)
            .read_to_end(scratch)
            .map_err(|_| GrpcError::Protocol("deflate decompression failed"))?;
        }
      }
      if scratch.len() > max_decode_byte_cnt {
        return Err(GrpcError::Protocol(
          "decompressed response exceeds max_decode_byte_cnt",
        ));
      }
      Ok(M::decode(scratch.as_slice())?)
    }
    _ => Err(GrpcError::Protocol("unknown gRPC frame flag")),
  }
}

impl GrpcReceiver {
  /// Waits for and decodes the next message of the response stream.
  pub async fn recv_msg<M: Message + Default>(&mut self) -> Result<M, GrpcError> {
    loop {
      if let Some(msg) = self.take_msg::<M>()? {
        return Ok(msg);
      }
      match self.recv_event().await? {
        H2Event::Head(field_li) => check_http_status(&field_li)?,
        H2Event::Data(buf, _wire) => self.pending_buffer().put_slice(buf.as_slice()),
        H2Event::End(status) => {
          if !self.pending_buffer().is_empty() {
            return Err(GrpcError::Protocol("truncated message at end of stream"));
          }
          if let Some(status) = status
            && status.code != STATUS_OK
          {
            return Err(GrpcError::Status(status));
          }
          return Err(GrpcError::Closed);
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
    let pending = self.pending_buffer();
    if pending.len() < PREFIX_LEN {
      return Ok(None);
    }
    let head = pending.as_slice();
    let flag = head[0];
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    let end = PREFIX_LEN
      .checked_add(len)
      .ok_or(GrpcError::Protocol("response length overflows"))?;
    if pending.len() < end {
      return Ok(None);
    }
    let wire = self.wire_encoding();
    let max_decode_byte_cnt = self.max_decode_byte_cnt();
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
    let uninit = IoBufMut::as_uninit(self.buf);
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

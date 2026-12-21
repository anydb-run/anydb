//! gRPC frame sizing, encoding and compression for BatchCommands.

use anydb_kv_proto::{kvrpcpb::GetRequest, tikvpb::batch_req};

use super::*;

/// Encoded bytes one command adds to a `BatchCommandsRequest` frame.
///
/// `BatchReq::encoded_len` alone misses the repeated-field tag and length that
/// wrap the command and the request identifier. Charging one command field and
/// one worst-case 64-bit identifier field makes the sum an upper bound for the
/// whole frame, including the request id echo the server sends back.
pub(super) fn request_frame_size_from_len(payload_len: usize) -> Result<usize, GrpcError> {
  let cmd_field = 1usize
    .checked_add(encoded_len_varint(payload_len as u64))
    .and_then(|n| n.checked_add(payload_len))
    .ok_or(GrpcError::Protocol(TXT_BUDGET_EXCEEDED))?;
  let id_field = ID_FIELD_MAX_BYTES;
  let size = GRPC_FRAME_PREFIX_BYTES
    .checked_add(cmd_field)
    .and_then(|n| n.checked_add(id_field))
    .ok_or(GrpcError::Protocol(TXT_BUDGET_EXCEEDED))?;
  if size > QUEUE_MAX_BYTE_CNT {
    return Err(GrpcError::Protocol(TXT_BUDGET_EXCEEDED));
  }
  Ok(size)
}

/// Encodes commands as a gRPC-framed `BatchCommandsRequest`, slicing small
/// uncompressed frames from the reusable shared slab via `split_to_frozen`.
pub(super) fn encode_frame_iter<'a, I>(
  cmd_iter: I,
  compression: GrpcCompressionCfg,
  slab: &RefCell<LocalBufMut>,
) -> Result<LocalBuf, GrpcError>
where
  I: Iterator<Item = (u64, &'a BatchReq, usize)> + Clone,
{
  let (mut body_len, mut id_bytes) = (0usize, 0usize);
  for (id, _, payload_len) in cmd_iter.clone() {
    body_len = body_len
      .checked_add(1 + encoded_len_varint(payload_len as u64))
      .and_then(|n| n.checked_add(payload_len))
      .ok_or(GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
    id_bytes = id_bytes
      .checked_add(encoded_len_varint(id))
      .ok_or(GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
  }
  body_len = body_len
    .checked_add(1 + encoded_len_varint(id_bytes as u64))
    .and_then(|n| n.checked_add(id_bytes))
    .ok_or(GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
  let total_len = GRPC_FRAME_PREFIX_BYTES
    .checked_add(body_len)
    .ok_or(GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
  let sent = u32::try_from(body_len).map_err(|_| GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
  let mut owned = None;
  let mut slab_guard = if total_len <= FRAME_SLAB_CAP {
    let mut buf = slab.borrow_mut();
    buf.clear();
    if buf.remaining_mut() < total_len {
      *buf = LocalBufMut::try_with_shared_cap(FRAME_SLAB_CAP)
        .map_err(|_| GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
    }
    Some(buf)
  } else {
    None
  };
  let out = match slab_guard.as_deref_mut() {
    Some(buf) => buf,
    None => owned.insert(
      LocalBufMut::try_with_shared_cap(total_len)
        .map_err(|_| GrpcError::Protocol(TXT_MSG_TOO_LARGE))?,
    ),
  };
  out.put_slice(&[0u8; GRPC_FRAME_PREFIX_BYTES]);
  {
    let mut writer = ProstBuf { buf: out };
    for (_, req, payload_len) in cmd_iter.clone() {
      writer.put_u8(TAG_REQUEST_LI);
      encode_varint(payload_len as u64, &mut writer);
      let before = writer.buf.len();
      match req.cmd.as_ref() {
        Some(batch_req::Cmd::Get(get)) if get.preencoded_context.is_some() => {
          encode_preencoded_get(get, &mut writer);
        }
        _ => req.encode_raw(&mut writer),
      }
      if writer.buf.len() - before != payload_len {
        writer.buf.clear();
        return Err(GrpcError::Protocol(TXT_ENCODE_LEN_MISMATCH));
      }
    }
    writer.put_u8(TAG_REQUEST_ID_LI);
    encode_varint(id_bytes as u64, &mut writer);
    for (id, ..) in cmd_iter {
      encode_varint(id, &mut writer);
    }
  }
  if let Some(compressed) = try_gzip_frame(
    &out.as_slice()[GRPC_FRAME_PREFIX_BYTES..],
    body_len,
    compression,
  )? {
    out.clear();
    return Ok(compressed);
  }
  out.as_mut_slice()[1..GRPC_FRAME_PREFIX_BYTES].copy_from_slice(&sent.to_be_bytes());
  match slab_guard {
    Some(mut buf) => Ok(buf.split_to_frozen(total_len)),
    None => owned
      .map(LocalBufMut::freeze)
      .ok_or(GrpcError::Protocol(TXT_MSG_TOO_LARGE)),
  }
}

/// Writes one `BatchReq::Get` whose context bytes are already encoded.
fn encode_preencoded_get(get: &GetRequest, writer: &mut ProstBuf<'_>) {
  writer.put_u8(0x0a);
  encode_varint(get.encoded_len() as u64, writer);
  get.write_preencoded_context(writer);
  if !get.key.is_empty() {
    writer.put_u8(0x12);
    encode_varint(get.key.len() as u64, writer);
    writer.put_slice(&get.key);
  }
  if get.version != 0 {
    writer.put_u8(0x18);
    encode_varint(get.version, writer);
  }
}

/// Compresses `payload` with gzip when configured and strictly smaller.
pub(super) fn try_gzip_frame(
  payload: &[u8],
  body_len: usize,
  compression: GrpcCompressionCfg,
) -> Result<Option<LocalBuf>, GrpcError> {
  let GrpcCompression::Gzip {
    level,
    min_byte_cnt,
  } = compression.outbound
  else {
    return Ok(None);
  };
  if body_len < min_byte_cnt {
    return Ok(None);
  }
  let level = level.clamp(1, HTTP_GZIP_MAX_LEVEL as u8);
  let cfg = GzipCfg::new()
    .with_level(u32::from(level))
    .map_err(|_| GrpcError::Protocol("gzip compression failed"))?;
  let mut compressed = Vec::with_capacity(GRPC_FRAME_PREFIX_BYTES + (body_len / 2).max(256));
  compressed.resize(GRPC_FRAME_PREFIX_BYTES, 0);
  GzipOneShot::new(cfg)
    .compress_into(payload, &mut compressed)
    .map_err(|_| GrpcError::Protocol("gzip compression failed"))?;
  let compressed_len = compressed.len() - GRPC_FRAME_PREFIX_BYTES;
  if compressed_len >= body_len {
    return Ok(None);
  }
  let sent = u32::try_from(compressed_len).map_err(|_| GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
  compressed[0] = FLAG_COMPRESSED;
  compressed[1..GRPC_FRAME_PREFIX_BYTES].copy_from_slice(&sent.to_be_bytes());
  Ok(Some(LocalBuf::from_vec(compressed)))
}

/// Adapter that lets `prost` encode straight into [`LocalBufMut`].
struct ProstBuf<'a> {
  buf: &'a mut LocalBufMut,
}

// SAFETY: every method either only reports capacity or advances the length
// over bytes the caller already initialized.
unsafe impl BufMut for ProstBuf<'_> {
  #[inline]
  fn put_u8(&mut self, value: u8) {
    self.buf.put_u8(value);
  }
  #[inline]
  fn put_slice(&mut self, src: &[u8]) {
    self.buf.put_slice(src);
  }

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

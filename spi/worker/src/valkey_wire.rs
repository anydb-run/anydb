//! Single authoritative Valkey binary RPC frame codec shared between `spi/worker` and `app/srv`.

use crate::{ValkeyCmd, ValkeyValue, WorkerErr, WorkerResult};

/// Maximum number of commands permitted in a single pipeline batch frame.
pub const VALKEY_MAX_CMDS: usize = 4096;
/// Maximum number of arguments permitted per Valkey command.
pub const VALKEY_MAX_ARGS: usize = 4096;
/// Maximum nesting depth permitted in a structured Valkey reply frame.
pub const VALKEY_MAX_DEPTH: usize = 32;
/// Maximum total encoded byte size for a Valkey reply batch frame (16 MiB).
pub const MAX_VALKEY_OUTPUT_BYTES: usize = 16 * 1024 * 1024;

/// Reply tag for RESP3 / bulk null values.
pub const VALKEY_TAG_NULL: u8 = 0;
/// Reply tag for boolean `false`.
pub const VALKEY_TAG_BOOL_FALSE: u8 = 1;
/// Reply tag for boolean `true`.
pub const VALKEY_TAG_BOOL_TRUE: u8 = 2;
/// Reply tag for signed 64-bit integer replies.
pub const VALKEY_TAG_INT: u8 = 3;
/// Reply tag for IEEE-754 double replies.
pub const VALKEY_TAG_DOUBLE: u8 = 4;
/// Reply tag for simple status strings (`+OK`).
pub const VALKEY_TAG_SIMPLE: u8 = 5;
/// Reply tag for bulk byte strings.
pub const VALKEY_TAG_BULK: u8 = 6;
/// Reply tag for command-level errors (`-ERR ...`).
pub const VALKEY_TAG_ERROR: u8 = 7;
/// Reply tag for arrays and sets.
pub const VALKEY_TAG_ARRAY: u8 = 8;
/// Reply tag for key/value maps.
pub const VALKEY_TAG_MAP: u8 = 9;
/// Reply tag for RESP2 null arrays (`*-1`).
pub const VALKEY_TAG_NULL_ARRAY: u8 = 10;

/// Reads a little-endian `u32` at `*pos` and advances `*pos` by 4 bytes.
#[inline]
pub fn read_valkey_u32_le(buf: &[u8], pos: &mut usize) -> WorkerResult<u32> {
  let end = pos
    .checked_add(4)
    .ok_or_else(|| WorkerErr::Db(Box::from("valkey frame length overflow")))?;
  let slice = buf
    .get(*pos..end)
    .ok_or_else(|| WorkerErr::Db(Box::from("truncated valkey request frame")))?;
  *pos = end;
  let arr: [u8; 4] = slice
    .try_into()
    .map_err(|_| WorkerErr::Db(Box::from("invalid u32 in valkey frame")))?;
  Ok(u32::from_le_bytes(arr))
}

/// Validates a length-prefixed binary Valkey request batch frame and returns the command count.
///
/// Rejects zero or oversized batch/argument counts, empty command names, truncated payloads,
/// and trailing bytes after the final argument.
pub fn validate_valkey_req_frame(buf: &[u8]) -> WorkerResult<usize> {
  let mut pos = 0;
  let cmd_cnt = usize::try_from(read_valkey_u32_le(buf, &mut pos)?)
    .map_err(|_| WorkerErr::Db(Box::from("valkey command batch count out of range")))?;
  if cmd_cnt == 0 || cmd_cnt > VALKEY_MAX_CMDS {
    return Err(WorkerErr::Db(Box::from(
      "valkey command batch count out of range",
    )));
  }
  for _ in 0..cmd_cnt {
    let argc = usize::try_from(read_valkey_u32_le(buf, &mut pos)?)
      .map_err(|_| WorkerErr::Db(Box::from("valkey argument count out of range")))?;
    if argc == 0 || argc > VALKEY_MAX_ARGS {
      return Err(WorkerErr::Db(Box::from(
        "valkey argument count out of range",
      )));
    }
    for arg_idx in 0..argc {
      let arg_len = usize::try_from(read_valkey_u32_le(buf, &mut pos)?)
        .map_err(|_| WorkerErr::Db(Box::from("valkey arg length exceeds usize")))?;
      if arg_idx == 0 && arg_len == 0 {
        return Err(WorkerErr::Db(Box::from("empty valkey command name")));
      }
      let end = pos
        .checked_add(arg_len)
        .ok_or_else(|| WorkerErr::Db(Box::from("valkey frame length overflow")))?;
      if end > buf.len() {
        return Err(WorkerErr::Db(Box::from("truncated valkey arg bytes")));
      }
      pos = end;
    }
  }
  if pos != buf.len() {
    return Err(WorkerErr::Db(Box::from(
      "trailing bytes in valkey request frame",
    )));
  }
  Ok(cmd_cnt)
}

/// Zero-copy iterator over arguments of one command inside a pre-validated request frame.
pub struct ValkeyReqArgIter<'a> {
  buf: &'a [u8],
  pos: usize,
  rem_args: usize,
}

impl<'a> Iterator for ValkeyReqArgIter<'a> {
  type Item = &'a [u8];

  #[inline]
  fn next(&mut self) -> Option<Self::Item> {
    if self.rem_args == 0 {
      return None;
    }
    self.rem_args -= 1;
    let len_end = self.pos.checked_add(4)?;
    let Ok(len_bytes) = <[u8; 4]>::try_from(self.buf.get(self.pos..len_end)?) else {
      return None;
    };
    let Ok(len) = usize::try_from(u32::from_le_bytes(len_bytes)) else {
      return None;
    };
    let data_end = len_end.checked_add(len)?;
    let slice = self.buf.get(len_end..data_end)?;
    self.pos = data_end;
    Some(slice)
  }

  #[inline]
  fn size_hint(&self) -> (usize, Option<usize>) {
    (self.rem_args, Some(self.rem_args))
  }
}

/// Zero-copy iterator over commands inside a pre-validated Valkey request frame.
pub struct ValkeyReqCmdIter<'a> {
  buf: &'a [u8],
  pos: usize,
  rem_cmds: usize,
}

impl<'a> ValkeyReqCmdIter<'a> {
  /// Constructs a command iterator over `buf` previously checked with [`validate_valkey_req_frame`].
  #[inline]
  #[must_use]
  pub const fn new(buf: &'a [u8], cmd_cnt: usize) -> Self {
    Self {
      buf,
      pos: 4,
      rem_cmds: cmd_cnt,
    }
  }
}

impl<'a> Iterator for ValkeyReqCmdIter<'a> {
  type Item = ValkeyReqArgIter<'a>;

  #[inline]
  fn next(&mut self) -> Option<Self::Item> {
    if self.rem_cmds == 0 {
      return None;
    }
    self.rem_cmds -= 1;
    let argc_end = self.pos.checked_add(4)?;
    let Ok(argc_bytes) = <[u8; 4]>::try_from(self.buf.get(self.pos..argc_end)?) else {
      return None;
    };
    let Ok(argc) = usize::try_from(u32::from_le_bytes(argc_bytes)) else {
      return None;
    };
    let args_start = argc_end;
    let mut scan = args_start;
    for _ in 0..argc {
      let len_end = scan.checked_add(4)?;
      let Ok(len_bytes) = <[u8; 4]>::try_from(self.buf.get(scan..len_end)?) else {
        return None;
      };
      let Ok(len) = usize::try_from(u32::from_le_bytes(len_bytes)) else {
        return None;
      };
      scan = len_end.checked_add(len)?;
    }
    if scan > self.buf.len() {
      return None;
    }
    self.pos = scan;
    Some(ValkeyReqArgIter {
      buf: self.buf,
      pos: args_start,
      rem_args: argc,
    })
  }

  #[inline]
  fn size_hint(&self) -> (usize, Option<usize>) {
    (self.rem_cmds, Some(self.rem_cmds))
  }
}

/// Validates and decodes a binary Valkey request frame into owned [`ValkeyCmd`] values.
pub fn decode_valkey_raw_cmds(buf: &[u8]) -> WorkerResult<Vec<ValkeyCmd>> {
  let cmd_cnt = validate_valkey_req_frame(buf)?;
  let mut cmds = Vec::with_capacity(cmd_cnt);
  for arg_iter in ValkeyReqCmdIter::new(buf, cmd_cnt) {
    let mut arg_li = Vec::with_capacity(arg_iter.size_hint().0);
    for arg in arg_iter {
      arg_li.push(arg.to_vec());
    }
    cmds.push(ValkeyCmd::new(arg_li));
  }
  Ok(cmds)
}

/// Ensures appending `add` bytes to `out` stays within [`MAX_VALKEY_OUTPUT_BYTES`].
#[inline]
pub fn ensure_valkey_out_cap(out: &[u8], add: usize) -> WorkerResult<()> {
  match out.len().checked_add(add) {
    Some(total) if total <= MAX_VALKEY_OUTPUT_BYTES => Ok(()),
    _ => Err(WorkerErr::BodyTooLarge {
      limit: MAX_VALKEY_OUTPUT_BYTES,
    }),
  }
}

/// Clears `out` and writes the 4-byte little-endian reply count header.
#[inline]
pub fn write_valkey_reply_hdr(out: &mut Vec<u8>, reply_cnt: usize) -> WorkerResult<()> {
  out.clear();
  let count = u32::try_from(reply_cnt)
    .map_err(|_| WorkerErr::Db(Box::from("valkey reply count exceeds u32")))?;
  ensure_valkey_out_cap(out, 4)?;
  out.extend_from_slice(&count.to_le_bytes());
  Ok(())
}

/// Appends a single-byte marker tag (such as [`VALKEY_TAG_NULL`] or [`VALKEY_TAG_BOOL_TRUE`]).
#[inline]
pub fn write_valkey_unit_tag(out: &mut Vec<u8>, tag: u8) -> WorkerResult<()> {
  ensure_valkey_out_cap(out, 1)?;
  out.push(tag);
  Ok(())
}

/// Appends a signed 64-bit integer value (`VALKEY_TAG_INT || i64_le`).
#[inline]
pub fn write_valkey_int(out: &mut Vec<u8>, value: i64) -> WorkerResult<()> {
  ensure_valkey_out_cap(out, 9)?;
  out.push(VALKEY_TAG_INT);
  out.extend_from_slice(&value.to_le_bytes());
  Ok(())
}

/// Appends an IEEE-754 double value (`VALKEY_TAG_DOUBLE || f64_bits_le`).
#[inline]
pub fn write_valkey_double(out: &mut Vec<u8>, value: f64) -> WorkerResult<()> {
  ensure_valkey_out_cap(out, 9)?;
  out.push(VALKEY_TAG_DOUBLE);
  out.extend_from_slice(&value.to_bits().to_le_bytes());
  Ok(())
}

/// Appends a tagged byte payload (`tag(1B) || len_le(4B) || bytes`).
#[inline]
pub fn write_valkey_tagged_bytes(out: &mut Vec<u8>, tag: u8, bytes: &[u8]) -> WorkerResult<()> {
  let len = u32::try_from(bytes.len())
    .map_err(|_| WorkerErr::Db(Box::from("valkey reply length exceeds u32")))?;
  ensure_valkey_out_cap(out, 5_usize.saturating_add(bytes.len()))?;
  out.push(tag);
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(bytes);
  Ok(())
}

/// Appends a collection header (`tag(1B) || count_le(4B)`).
#[inline]
pub fn write_valkey_collection_hdr(out: &mut Vec<u8>, tag: u8, count: usize) -> WorkerResult<()> {
  let count_u32 =
    u32::try_from(count).map_err(|_| WorkerErr::Db(Box::from("valkey collection exceeds u32")))?;
  ensure_valkey_out_cap(out, 5)?;
  out.push(tag);
  out.extend_from_slice(&count_u32.to_le_bytes());
  Ok(())
}

/// Encodes one [`ValkeyValue`] into the binary `VALKEY_TAG_*` wire format while enforcing
/// [`VALKEY_MAX_DEPTH`] and [`MAX_VALKEY_OUTPUT_BYTES`].
pub fn encode_valkey_raw_value(
  out: &mut Vec<u8>,
  val: &ValkeyValue,
  depth: usize,
) -> WorkerResult<()> {
  if depth > VALKEY_MAX_DEPTH {
    return Err(WorkerErr::Db(Box::from(
      "valkey reply exceeds max nesting depth",
    )));
  }
  match val {
    ValkeyValue::Null => write_valkey_unit_tag(out, VALKEY_TAG_NULL),
    ValkeyValue::NullArray => write_valkey_unit_tag(out, VALKEY_TAG_NULL_ARRAY),
    ValkeyValue::Bool(false) => write_valkey_unit_tag(out, VALKEY_TAG_BOOL_FALSE),
    ValkeyValue::Bool(true) => write_valkey_unit_tag(out, VALKEY_TAG_BOOL_TRUE),
    ValkeyValue::Integer(v) => write_valkey_int(out, *v),
    ValkeyValue::Double(v) => write_valkey_double(out, *v),
    ValkeyValue::Simple(bytes) => write_valkey_tagged_bytes(out, VALKEY_TAG_SIMPLE, bytes),
    ValkeyValue::Bulk(bytes) => write_valkey_tagged_bytes(out, VALKEY_TAG_BULK, bytes),
    ValkeyValue::Error(bytes) => write_valkey_tagged_bytes(out, VALKEY_TAG_ERROR, bytes),
    ValkeyValue::Array(items) | ValkeyValue::Set(items) => {
      write_valkey_collection_hdr(out, VALKEY_TAG_ARRAY, items.len())?;
      for item in items {
        encode_valkey_raw_value(out, item, depth + 1)?;
      }
      Ok(())
    }
    ValkeyValue::Map(pairs) => {
      write_valkey_collection_hdr(out, VALKEY_TAG_MAP, pairs.len())?;
      for (k, v) in pairs {
        encode_valkey_raw_value(out, k, depth + 1)?;
        encode_valkey_raw_value(out, v, depth + 1)?;
      }
      Ok(())
    }
  }
}

/// Encodes a batch of [`ValkeyValue`] replies into `out`, clearing partial output on failure.
pub fn encode_valkey_raw_replies(out: &mut Vec<u8>, replies: &[ValkeyValue]) -> WorkerResult<()> {
  write_valkey_reply_hdr(out, replies.len())?;
  for reply in replies {
    if let Err(err) = encode_valkey_raw_value(out, reply, 0) {
      out.clear();
      return Err(err);
    }
  }
  Ok(())
}

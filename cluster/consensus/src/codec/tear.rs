//! Torn-tail prefix validation and recovery frame scanning for `QPXW` WAL streams.

use anyframe::ANYFRAME_HDR_LEN;
use hio_fs::{is_eof_header_sector_tear, is_eof_sector_tear};

use super::{
  FLAG_CHECKPOINT, FRAME_MAGIC, FRAME_VER, FrameExpect, MAX_FRAME_BYTE, WAL_EXT_HDR_LEN,
  WAL_EXT_HDR_WORDS, WAL_FRAME_HEADER_LEN, WAL_INCOMPAT_MASK, WalHeaderInfo, check_stream_header,
  parse_verified_anyframe_prefix, parse_verified_header,
};

pub(crate) fn probe_frame_header(bytes: &[u8]) -> Option<WalHeaderInfo> {
  if bytes.len() < WAL_FRAME_HEADER_LEN {
    return None;
  }
  let Ok(hdr) = parse_verified_header(bytes) else {
    return None;
  };
  Some(WalHeaderInfo {
    frame_seq: hdr.frame_seq.get(),
    is_checkpoint: (hdr.wal_flags & FLAG_CHECKPOINT) != 0,
    cluster_id: hdr.cluster_id.get(),
    replica_id: hdr.replica_id.get(),
  })
}

fn validate_torn_header_prefix(prefix: &[u8], expect: FrameExpect) -> bool {
  if prefix.len() >= ANYFRAME_HDR_LEN && parse_verified_anyframe_prefix(prefix).is_err() {
    return false;
  }
  let magic_len = prefix.len().min(FRAME_MAGIC.len());
  if prefix[..magic_len] != FRAME_MAGIC[..magic_len] {
    return false;
  }
  if prefix.len() >= 6 {
    let Ok(ver) = <[u8; 2]>::try_from(&prefix[4..6]) else {
      return false;
    };
    if u16::from_le_bytes(ver) != FRAME_VER {
      return false;
    }
  }
  if let Some(&alg) = prefix.get(6)
    && alg != 0
  {
    return false;
  }
  if let Some(&enc_ext) = prefix.get(7)
    && enc_ext != (WAL_EXT_HDR_WORDS << 4)
  {
    return false;
  }
  if prefix.len() >= 10 {
    let Ok(compat) = <[u8; 2]>::try_from(&prefix[8..10]) else {
      return false;
    };
    if u16::from_le_bytes(compat) != 0 {
      return false;
    }
  }
  if prefix.len() >= 12 {
    let Ok(incompat) = <[u8; 2]>::try_from(&prefix[10..12]) else {
      return false;
    };
    if u16::from_le_bytes(incompat) != WAL_INCOMPAT_MASK {
      return false;
    }
  }
  if prefix.len() >= 16 {
    let Ok(payload_len) = <[u8; 4]>::try_from(&prefix[12..16]) else {
      return false;
    };
    let Ok(len) = usize::try_from(u32::from_le_bytes(payload_len)) else {
      return false;
    };
    if !(WAL_EXT_HDR_LEN..=WAL_EXT_HDR_LEN + MAX_FRAME_BYTE).contains(&len) {
      return false;
    }
  }
  if prefix.len() >= 40 {
    let Ok(seq) = <[u8; 8]>::try_from(&prefix[32..40]) else {
      return false;
    };
    if u64::from_le_bytes(seq) != expect.frame_seq {
      return false;
    }
  }
  if prefix.len() >= 48 {
    let Ok(cluster_id) = <[u8; 8]>::try_from(&prefix[40..48]) else {
      return false;
    };
    if u64::from_le_bytes(cluster_id) != expect.identity.cluster_id {
      return false;
    }
  }
  if prefix.len() >= 56 {
    let Ok(replica_id) = <[u8; 8]>::try_from(&prefix[48..56]) else {
      return false;
    };
    if u64::from_le_bytes(replica_id) != expect.identity.replica_id {
      return false;
    }
  }
  if prefix.len() >= 60 {
    let Ok(parent_crc) = <[u8; 4]>::try_from(&prefix[56..60]) else {
      return false;
    };
    if u32::from_le_bytes(parent_crc) != expect.parent_crc {
      return false;
    }
  }
  if let Some(&flags) = prefix.get(60) {
    if (flags & !FLAG_CHECKPOINT) != 0 {
      return false;
    }
    if expect.is_checkpoint != ((flags & FLAG_CHECKPOINT) != 0) {
      return false;
    }
  }
  let reserved_end = prefix.len().min(WAL_FRAME_HEADER_LEN);
  !(reserved_end > 61 && prefix[61..reserved_end].iter().any(|&b| b != 0))
}

/// Returns `true` when `bytes` starts with an EOF-torn WAL frame whose trailing bytes
/// after the tear point are strictly zero and can be truncated safely.
pub(crate) fn is_torn_frame_tail(
  abs_frame_off: u64,
  bytes: &[u8],
  is_at_eof: bool,
  expect: FrameExpect,
) -> bool {
  if !is_at_eof {
    return false;
  }
  if bytes.len() < WAL_FRAME_HEADER_LEN {
    if bytes.iter().all(|&b| b == 0) {
      return false;
    }
    return validate_torn_header_prefix(bytes, expect);
  }
  if let Ok(hdr) = parse_verified_header(bytes)
    && check_stream_header(&hdr, expect).is_ok()
  {
    let Ok(len) = usize::try_from(hdr.payload_len.get()) else {
      return false;
    };
    let Some(end) = ANYFRAME_HDR_LEN.checked_add(len) else {
      return false;
    };
    if bytes.len() < end {
      return true;
    }
    return is_eof_sector_tear(
      abs_frame_off,
      &bytes[..end],
      &bytes[end..],
      is_at_eof,
      WAL_FRAME_HEADER_LEN,
    );
  }
  if is_eof_header_sector_tear(
    abs_frame_off,
    bytes,
    is_at_eof,
    WAL_FRAME_HEADER_LEN,
    |prefix| validate_torn_header_prefix(prefix, expect),
  ) {
    return true;
  }
  let head = &bytes[..WAL_FRAME_HEADER_LEN];
  let nonzero = head.iter().rposition(|&b| b != 0).map_or(0, |idx| idx + 1);
  nonzero > 0
    && nonzero < WAL_FRAME_HEADER_LEN
    && head[nonzero..].iter().all(|&b| b == 0)
    && bytes[WAL_FRAME_HEADER_LEN..].iter().all(|&b| b == 0)
    && validate_torn_header_prefix(&head[..nonzero], expect)
}

pub(crate) fn find_valid_header(
  bytes: &[u8],
  from: usize,
  mut predicate: impl FnMut(&WalHeaderInfo) -> bool,
) -> bool {
  let mut i = from;
  while i + WAL_FRAME_HEADER_LEN <= bytes.len() {
    if bytes[i..i + FRAME_MAGIC.len()] == FRAME_MAGIC
      && let Some(info) = probe_frame_header(&bytes[i..])
      && predicate(&info)
    {
      return true;
    }
    i += 1;
  }
  false
}

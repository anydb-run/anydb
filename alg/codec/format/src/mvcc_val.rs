//! Single-source MVCC value tail decoder shared across LSM storage, compaction GC, and metering.

use byte_varint::decode_var_u64;

/// Legacy unsourced MVCC delete tombstone tag (`[0x00]`).
pub const MVCC_VAL_TAG_DELETE: u8 = 0x00;
/// Legacy unsourced MVCC live value tag (`val || 0x01`).
pub const MVCC_VAL_TAG_PUT: u8 = 0x01;
/// Compact 1-byte sourced MVCC delete tombstone tag (`[src_u8, 0x02]`, `src_u8 != 0`).
pub const MVCC_VAL_TAG_DELETE_SOURCED: u8 = 0x02;
/// Compact 1-byte sourced MVCC live value tag (`val || src_u8 || 0x03`, `src_u8 != 0`).
pub const MVCC_VAL_TAG_PUT_SOURCED: u8 = 0x03;
/// Extensible-tail MVCC delete tombstone tag (`ext_payload || ext_len || 0x04`).
pub const MVCC_VAL_TAG_DELETE_EXT: u8 = 0x04;
/// Extensible-tail MVCC live value tag (`val || ext_payload || ext_len || 0x05`).
pub const MVCC_VAL_TAG_PUT_EXT: u8 = 0x05;

const MVCC_VAL_TAG_KNOWN_MASK: u8 = 0x07;
const MAX_MVCC_EXT_TAIL_LEN: usize = 32;

/// Extensible MVCC value tail required bit: `varint u64` `txn_source` is encoded.
pub const MVCC_VAL_INCOMPAT_TXN_SOURCE: u64 = 1 << 0;
const MVCC_VAL_INCOMPAT_KNOWN_MASK: u64 = MVCC_VAL_INCOMPAT_TXN_SOURCE;

/// Decodes one MVCC value payload into `(live_value_opt, txn_source)`.
///
/// Enforces canonical sourced-tag rules (`src != 0` for `0x02`/`0x03`, non-empty `ext_payload`
/// bounded by `MAX_MVCC_EXT_TAIL_LEN`, known `incompat_flags`, non-zero flags, and `src >= 256`
/// when only `MVCC_VAL_INCOMPAT_TXN_SOURCE` is set on `0x04`/`0x05`).
#[must_use]
pub fn decode_mvcc_val_with_source(raw: &[u8]) -> Option<(Option<&[u8]>, u64)> {
  let (&tag, head) = raw.split_last()?;
  if (tag & !MVCC_VAL_TAG_KNOWN_MASK) != 0 {
    return None;
  }
  match tag {
    MVCC_VAL_TAG_DELETE if head.is_empty() => Some((None, 0)),
    MVCC_VAL_TAG_PUT => Some((Some(head), 0)),
    MVCC_VAL_TAG_DELETE_SOURCED if head.len() == 1 && head[0] != 0 => {
      Some((None, u64::from(head[0])))
    }
    MVCC_VAL_TAG_PUT_SOURCED => {
      let (&src, payload) = head.split_last()?;
      (src != 0).then_some((Some(payload), u64::from(src)))
    }
    MVCC_VAL_TAG_DELETE_EXT | MVCC_VAL_TAG_PUT_EXT => {
      let is_put = tag == MVCC_VAL_TAG_PUT_EXT;
      let (&ext_len_u8, before_len) = head.split_last()?;
      let ext_len = usize::from(ext_len_u8);
      if ext_len == 0 || ext_len > MAX_MVCC_EXT_TAIL_LEN || before_len.len() < ext_len {
        return None;
      }
      let split_at = before_len.len() - ext_len;
      let (payload, mut ext) = before_len.split_at(split_at);
      if !is_put && !payload.is_empty() {
        return None;
      }
      let Ok((incompat_flags, used)) = decode_var_u64(ext) else {
        return None;
      };
      ext = &ext[used..];
      if (incompat_flags & !MVCC_VAL_INCOMPAT_KNOWN_MASK) != 0 {
        return None;
      }
      let Ok((compat_flags, used)) = decode_var_u64(ext) else {
        return None;
      };
      ext = &ext[used..];
      if incompat_flags == 0 && compat_flags == 0 {
        return None;
      }
      let txn_source = if (incompat_flags & MVCC_VAL_INCOMPAT_TXN_SOURCE) != 0 {
        let Ok((src, used)) = decode_var_u64(ext) else {
          return None;
        };
        ext = &ext[used..];
        if src == 0
          || (incompat_flags == MVCC_VAL_INCOMPAT_TXN_SOURCE && compat_flags == 0 && src < 256)
        {
          return None;
        }
        src
      } else {
        0
      };
      if !ext.is_empty() {
        return None;
      }
      Some((is_put.then_some(payload), txn_source))
    }
    _ => None,
  }
}

/// Returns `Some(true)` for a valid MVCC tombstone (`0x00`/`0x02`/`0x04`),
/// `Some(false)` for a valid live value (`0x01`/`0x03`/`0x05`), or `None` if malformed.
#[inline]
#[must_use]
pub fn is_mvcc_delete_val(raw: &[u8]) -> Option<bool> {
  decode_mvcc_val_with_source(raw).map(|(live, _)| live.is_none())
}

/// Returns the borrowed logical payload of a live MVCC value (`0x01`/`0x03`/`0x05`).
#[inline]
#[must_use]
pub fn parse_mvcc_live_val(raw: &[u8]) -> Option<&[u8]> {
  decode_mvcc_val_with_source(raw).and_then(|(live, _)| live)
}

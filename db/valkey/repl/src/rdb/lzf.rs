//! LZF compression and decompression of the RDB string codec.

use crate::{
  error::{Error, Result},
  rdb::decode::slice_at,
};

const HLOG: usize = 14;
const HSIZE: usize = 1 << HLOG;
const MAX_LIT: usize = 1 << 5;
const MAX_OFF: usize = 1 << 13;
const MAX_REF: usize = (1 << 8) + (1 << 3);

/// Minimum plain length worth attempting LZF compression (matching Valkey `rdb.c`).
pub(super) const LZF_MIN_PLAIN_LEN: usize = 21;

#[inline]
fn first(p: &[u8], idx: usize) -> usize {
  (usize::from(p[idx]) << 8) | usize::from(p[idx + 1])
}

#[inline]
fn next_hash(v: usize, p: &[u8], idx: usize) -> usize {
  (v << 8) | usize::from(p[idx + 2])
}

#[inline]
fn hash_idx(v: usize) -> usize {
  ((v >> (24 - HLOG)).wrapping_sub(v.wrapping_mul(5))) & (HSIZE - 1)
}

/// Compresses `input` with LZF, returning `None` if output would not shrink by at least 4 bytes.
pub(super) fn compress(input: &[u8]) -> Option<Vec<u8>> {
  let in_len = input.len();
  if in_len < LZF_MIN_PLAIN_LEN {
    return None;
  }
  let max_out = in_len - 4;
  let mut out = Vec::with_capacity(max_out.min(4096));
  let mut htab = vec![usize::MAX; HSIZE];
  let mut ip = 0_usize;
  let mut lit = 0_usize;
  let in_end = in_len;

  let mut hval = first(input, ip);
  while ip + 2 < in_end {
    hval = next_hash(hval, input, ip);
    let hslot = hash_idx(hval);
    let ref_pos = htab[hslot];
    htab[hslot] = ip;

    let off = ip.wrapping_sub(ref_pos).wrapping_sub(1);
    if ref_pos != usize::MAX
      && off < MAX_OFF
      && ref_pos + 2 < in_end
      && input[ref_pos] == input[ip]
      && input[ref_pos + 1] == input[ip + 1]
      && input[ref_pos + 2] == input[ip + 2]
    {
      let mut len = 3_usize;
      let maxlen = (in_end - ip).min(MAX_REF);
      while len < maxlen && input[ref_pos + len] == input[ip + len] {
        len += 1;
      }
      if lit > 0 {
        if out.len() + 1 + lit >= max_out {
          return None;
        }
        out.push((lit - 1) as u8);
        out.extend_from_slice(&input[ip - lit..ip]);
        lit = 0;
      }
      let encoded_len = len - 2;
      let need = if encoded_len < 7 { 2 } else { 3 };
      if out.len() + need >= max_out {
        return None;
      }
      if encoded_len < 7 {
        out.push(((off >> 8) as u8) | ((encoded_len as u8) << 5));
      } else {
        out.push(((off >> 8) as u8) | (7 << 5));
        out.push((encoded_len - 7) as u8);
      }
      out.push(off as u8);
      ip += len;
      if ip + 2 >= in_end {
        break;
      }
      hval = first(input, ip - 1);
      hval = next_hash(hval, input, ip - 1);
      htab[hash_idx(hval)] = ip - 1;
    } else {
      lit += 1;
      ip += 1;
      if lit == MAX_LIT {
        if out.len() + 1 + MAX_LIT >= max_out {
          return None;
        }
        out.push((MAX_LIT - 1) as u8);
        out.extend_from_slice(&input[ip - MAX_LIT..ip]);
        lit = 0;
      }
    }
  }
  while ip < in_end {
    lit += 1;
    ip += 1;
    if lit == MAX_LIT {
      if out.len() + 1 + MAX_LIT >= max_out {
        return None;
      }
      out.push((MAX_LIT - 1) as u8);
      out.extend_from_slice(&input[ip - MAX_LIT..ip]);
      lit = 0;
    }
  }
  if lit > 0 {
    if out.len() + 1 + lit >= max_out {
      return None;
    }
    out.push((lit - 1) as u8);
    out.extend_from_slice(&input[ip - lit..ip]);
  }
  Some(out)
}

/// Expands one LZF block into exactly `expected` bytes.
pub(super) fn decompress(input: &[u8], expected: usize) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  out
    .try_reserve_exact(expected)
    .map_err(|_| Error::Corrupt)?;
  let mut idx = 0_usize;
  while idx < input.len() {
    let ctrl = input[idx];
    idx += 1;
    if ctrl < 0x20 {
      let len = usize::from(ctrl) + 1;
      if len > expected - out.len() {
        return Err(Error::Corrupt);
      }
      let Some(literal) = slice_at(input, idx, len) else {
        return Err(Error::Corrupt);
      };
      out.extend_from_slice(literal);
      idx += len;
    } else {
      let mut len = usize::from(ctrl >> 5);
      if len == 7 {
        let Some(&extra) = input.get(idx) else {
          return Err(Error::Corrupt);
        };
        len += usize::from(extra);
        idx += 1;
      }
      let Some(&low) = input.get(idx) else {
        return Err(Error::Corrupt);
      };
      idx += 1;
      let back = ((usize::from(ctrl & 0x1F) << 8) | usize::from(low)) + 1;
      if back > out.len() {
        return Err(Error::Corrupt);
      }
      let copy_len = len + 2;
      if copy_len > expected - out.len() {
        return Err(Error::Corrupt);
      }
      let start = out.len() - back;
      if back >= copy_len {
        out.extend_from_within(start..start + copy_len);
      } else {
        for offset in 0..copy_len {
          let byte = out[start + offset];
          out.push(byte);
        }
      }
    }
  }
  if out.len() == expected {
    Ok(out)
  } else {
    Err(Error::Corrupt)
  }
}

//! Flat contiguous `SstIndex` using `eliasfano` compact offsets and zero-copy `EliasFanoRef`.

use core::cmp::Ordering;

use eliasfano::{EliasFano, EliasFanoRef};

use crate::{
  codec::{checked_u32, crc32c, read_u16_le, read_u32_le},
  error::{FormatErr, FormatResult},
  sst::FORMAT_VER,
};

/// Explicit flat SST index frame magic bytes (`AIDX`).
pub const INDEX_MAGIC: [u8; 4] = *b"AIDX";
/// Fixed header length (`magic(4) + ver(2) + flags(1) + reserved(1) + 5 * u32(20)`).
pub const INDEX_HEADER_LEN: usize = 28;
/// Default maximum number of index entries accepted during decoding.
pub const DEFAULT_MAX_INDEX_ENTRIES: usize = 1_048_576;
/// Default maximum byte length accepted for an encoded index frame (64 MiB).
pub const DEFAULT_MAX_INDEX_BYTES: usize = 64 * 1024 * 1024;

const INDEX_FLAG_CONTIGUOUS: u8 = 1 << 0;

/// Byte range pointer to one block inside an immutable SST object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct BlockHandle {
  /// Starting byte offset in the SST object.
  pub off: u64,
  /// Encoded byte length of the block.
  pub len: u32,
}

impl BlockHandle {
  /// Builds a handle from byte positions, rejecting a section longer than `u32::MAX`.
  pub fn new(off: usize, len: usize) -> FormatResult<Self> {
    Ok(Self {
      off: off as u64,
      len: checked_u32(len)?,
    })
  }
}

/// Index entry bounding one fine-grained data block.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct IndexEntry {
  /// Smallest key stored in the block.
  pub first_key: Vec<u8>,
  /// Largest key stored in the block.
  pub last_key: Vec<u8>,
  /// Exact byte range for `ObjStore::range_read`.
  pub handle: BlockHandle,
}

/// Zero-copy borrowed descriptor for one data block inside an [`SstIndexRef`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexEntryRef<'a> {
  /// Smallest key stored in the block.
  pub first_key: &'a [u8],
  /// Largest key stored in the block.
  pub last_key: &'a [u8],
  /// Exact byte range for `ObjStore::range_read`.
  pub handle: BlockHandle,
}

/// Flat CRC32C-verified zero-copy view over an `eliasfano`-encoded SST index frame.
#[derive(Debug, Clone, Copy)]
pub struct SstIndexRef<'a> {
  entry_cnt: usize,
  contiguous: bool,
  block_offs: EliasFanoRef<'a>,
  block_ends: Option<EliasFanoRef<'a>>,
  key_offs: EliasFanoRef<'a>,
  key_arena: &'a [u8],
}

impl<'a> SstIndexRef<'a> {
  /// Verifies CRC32C and structural invariants with default entry/byte limits.
  pub fn decode_checked(raw: &'a [u8]) -> FormatResult<Self> {
    Self::decode_checked_with_limit(raw, DEFAULT_MAX_INDEX_ENTRIES, DEFAULT_MAX_INDEX_BYTES)
  }

  /// Verifies CRC32C FIRST, then parses `EliasFanoRef` views with explicit memory/entry bounds.
  pub fn decode_checked_with_limit(
    raw: &'a [u8],
    max_entries: usize,
    max_bytes: usize,
  ) -> FormatResult<Self> {
    if raw.len() < INDEX_HEADER_LEN + 4 {
      return Err(FormatErr::Truncated);
    }
    let crc_off = raw.len() - 4;
    let expected = read_u32_le(raw, crc_off)?;
    let actual = crc32c(&raw[..crc_off]);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
    if raw[0..4] != INDEX_MAGIC {
      return Err(FormatErr::BadMagic);
    }
    let ver = read_u16_le(raw, 4)?;
    if ver != FORMAT_VER {
      return Err(FormatErr::UnsupportedVer(ver));
    }
    let flags = raw[6];
    if flags & !INDEX_FLAG_CONTIGUOUS != 0 {
      return Err(FormatErr::InvalidBlock(
        format!("unknown index flags {flags:#x}").into(),
      ));
    }
    if raw[7] != 0 {
      return Err(FormatErr::InvalidBlock(Box::from(
        "index header reserved byte must be zero",
      )));
    }
    if raw.len() > max_bytes {
      return Err(FormatErr::PayloadTooLarge {
        len: raw.len(),
        limit: max_bytes,
      });
    }
    let entry_cnt = read_u32_le(raw, 8)? as usize;
    if entry_cnt > max_entries {
      return Err(FormatErr::PayloadTooLarge {
        len: entry_cnt,
        limit: max_entries,
      });
    }
    let block_offs_len = read_u32_le(raw, 12)? as usize;
    let block_ends_len = read_u32_le(raw, 16)? as usize;
    let key_offs_len = read_u32_le(raw, 20)? as usize;
    let key_arena_len = read_u32_le(raw, 24)? as usize;

    let mut pos = INDEX_HEADER_LEN;
    let bo_end = pos
      .checked_add(block_offs_len)
      .ok_or(FormatErr::Truncated)?;
    let be_end = bo_end
      .checked_add(block_ends_len)
      .ok_or(FormatErr::Truncated)?;
    let ko_end = be_end
      .checked_add(key_offs_len)
      .ok_or(FormatErr::Truncated)?;
    let ka_end = ko_end
      .checked_add(key_arena_len)
      .ok_or(FormatErr::Truncated)?;
    if ka_end != crc_off {
      return Err(FormatErr::InvalidBlock(Box::from(
        "index section lengths do not match frame size",
      )));
    }

    let contiguous = flags & INDEX_FLAG_CONTIGUOUS != 0;
    if contiguous && block_ends_len != 0 {
      return Err(FormatErr::InvalidBlock(Box::from(
        "contiguous index must not carry block_ends section",
      )));
    }

    let block_offs = EliasFanoRef::from_bytes(&raw[pos..bo_end]).map_err(|e| {
      FormatErr::InvalidBlock(format!("invalid block_offs eliasfano: {e:?}").into())
    })?;
    pos = bo_end;
    let block_ends = if contiguous {
      None
    } else {
      let ends = EliasFanoRef::from_bytes(&raw[pos..be_end]).map_err(|e| {
        FormatErr::InvalidBlock(format!("invalid block_ends eliasfano: {e:?}").into())
      })?;
      Some(ends)
    };
    let key_offs = EliasFanoRef::from_bytes(&raw[be_end..ko_end])
      .map_err(|e| FormatErr::InvalidBlock(format!("invalid key_offs eliasfano: {e:?}").into()))?;
    let key_arena = &raw[ko_end..ka_end];

    let view = Self {
      entry_cnt,
      contiguous,
      block_offs,
      block_ends,
      key_offs,
      key_arena,
    };
    view.validate()?;
    Ok(view)
  }

  fn validate(&self) -> FormatResult<()> {
    if self.entry_cnt == 0 {
      if !self.block_offs.is_empty()
        || self.block_ends.is_some_and(|e| !e.is_empty())
        || !self.key_offs.is_empty()
        || !self.key_arena.is_empty()
      {
        return Err(FormatErr::InvalidBlock(Box::from(
          "empty index contains unexpected payload",
        )));
      }
      return Ok(());
    }
    let expected_bo = if self.contiguous {
      self.entry_cnt.checked_add(1)
    } else {
      Some(self.entry_cnt)
    }
    .ok_or_else(|| FormatErr::InvalidBlock(Box::from("index entry count overflow")))?;
    if self.block_offs.len() != expected_bo {
      return Err(FormatErr::InvalidBlock(Box::from(
        "block_offs length mismatch",
      )));
    }
    if let Some(ends) = self.block_ends
      && ends.len() != self.entry_cnt
    {
      return Err(FormatErr::InvalidBlock(Box::from(
        "block_ends length mismatch",
      )));
    }
    let expected_ko = self
      .entry_cnt
      .checked_mul(2)
      .and_then(|v| v.checked_add(1))
      .ok_or_else(|| FormatErr::InvalidBlock(Box::from("key_offs length overflow")))?;
    if self.key_offs.len() != expected_ko {
      return Err(FormatErr::InvalidBlock(Box::from(
        "key_offs length mismatch",
      )));
    }
    if let Some(max_koff) = self.key_offs.max_val()
      && max_koff > self.key_arena.len() as u64
    {
      return Err(FormatErr::InvalidBlock(Box::from(
        "key offset exceeds key arena",
      )));
    }

    let mut prev_last: Option<&'a [u8]> = None;
    for i in 0..self.entry_cnt {
      let entry = self
        .try_get(i)
        .ok_or_else(|| FormatErr::InvalidBlock(Box::from("corrupt index entry")))?;
      if entry.first_key > entry.last_key {
        return Err(FormatErr::InvalidBlock(Box::from(
          "index entry first_key exceeds last_key",
        )));
      }
      if let Some(prev) = prev_last
        && prev >= entry.first_key
      {
        return Err(FormatErr::InvalidBlock(Box::from(
          "index entries overlap or are unsorted",
        )));
      }
      prev_last = Some(entry.last_key);
    }
    Ok(())
  }

  /// Number of indexed data blocks.
  #[inline]
  pub const fn len(&self) -> usize {
    self.entry_cnt
  }

  /// Returns `true` when this index has zero entries.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.entry_cnt == 0
  }

  /// Returns the borrowed descriptor at `idx`, or `None` if out of bounds.
  #[inline]
  pub fn get(&self, idx: usize) -> Option<IndexEntryRef<'a>> {
    if idx >= self.entry_cnt {
      return None;
    }
    self.try_get(idx)
  }

  fn try_get(&self, idx: usize) -> Option<IndexEntryRef<'a>> {
    let off = self.block_offs.get(idx)?;
    let end = if self.contiguous {
      self.block_offs.get(idx + 1)?
    } else {
      self.block_ends?.get(idx)?
    };
    let len_u64 = end.checked_sub(off)?;
    let len = u32::try_from(len_u64).ok()?;

    let k_base = idx.checked_mul(2)?;
    let f_start = usize::try_from(self.key_offs.get(k_base)?).ok()?;
    let f_end = usize::try_from(self.key_offs.get(k_base + 1)?).ok()?;
    let l_end = usize::try_from(self.key_offs.get(k_base + 2)?).ok()?;
    let first_key = self.key_arena.get(f_start..f_end)?;
    let last_key = self.key_arena.get(f_end..l_end)?;
    Some(IndexEntryRef {
      first_key,
      last_key,
      handle: BlockHandle { off, len },
    })
  }

  /// Zero-allocation binary search for the unique block whose `[first_key, last_key]` covers `target`.
  pub fn find_block(&self, target: &[u8]) -> Option<IndexEntryRef<'a>> {
    let mut lo = 0_usize;
    let mut hi = self.entry_cnt;
    while lo < hi {
      let mid = lo + (hi - lo) / 2;
      let entry = self.try_get(mid)?;
      if target < entry.first_key {
        hi = mid;
      } else if target > entry.last_key {
        lo = mid + 1;
      } else {
        return Some(entry);
      }
    }
    None
  }

  /// Materializes an owned [`SstIndex`] from this validated zero-copy view.
  pub fn to_owned_index(&self) -> FormatResult<SstIndex> {
    let mut entry_li = Vec::with_capacity(self.entry_cnt);
    for i in 0..self.entry_cnt {
      let e = self
        .try_get(i)
        .ok_or_else(|| FormatErr::InvalidBlock(Box::from("corrupt index entry")))?;
      entry_li.push(IndexEntry {
        first_key: e.first_key.to_vec(),
        last_key: e.last_key.to_vec(),
        handle: e.handle,
      });
    }
    Ok(SstIndex { entry_li })
  }
}

/// Sorted list of [`IndexEntry`] descriptors encoded as a flat `eliasfano` byte frame.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SstIndex {
  /// Data block descriptors sorted by key range.
  pub entry_li: Vec<IndexEntry>,
}

impl SstIndex {
  /// Encodes the index as a contiguous flat `AIDX` frame with `eliasfano` offsets and CRC32C.
  pub fn encode_checked(&self) -> FormatResult<Vec<u8>> {
    let entry_cnt = checked_u32(self.entry_li.len())?;
    let mut prev_last: Option<&[u8]> = None;
    let mut contiguous = true;
    let mut prev_end: Option<u64> = None;

    for entry in &self.entry_li {
      if entry.first_key > entry.last_key {
        return Err(FormatErr::InvalidBlock(Box::from(
          "index entry first_key exceeds last_key",
        )));
      }
      if let Some(prev) = prev_last
        && prev >= entry.first_key.as_slice()
      {
        return Err(FormatErr::InvalidBlock(Box::from(
          "index entries overlap or are unsorted",
        )));
      }
      let end = entry
        .handle
        .off
        .checked_add(u64::from(entry.handle.len))
        .ok_or_else(|| FormatErr::InvalidBlock(Box::from("block handle offset overflow")))?;
      if let Some(pe) = prev_end {
        if entry.handle.off < pe {
          return Err(FormatErr::InvalidBlock(Box::from(
            "block offsets must be non-decreasing",
          )));
        }
        if entry.handle.off != pe {
          contiguous = false;
        }
      }
      prev_end = Some(end);
      prev_last = Some(entry.last_key.as_slice());
    }

    let (block_offs_bytes, block_ends_bytes) = if self.entry_li.is_empty() {
      (Vec::new(), Vec::new())
    } else if contiguous {
      let mut vals = Vec::with_capacity(self.entry_li.len() + 1);
      for entry in &self.entry_li {
        vals.push(entry.handle.off);
      }
      if let Some(last) = self.entry_li.last() {
        vals.push(last.handle.off + u64::from(last.handle.len));
      }
      let ef = EliasFano::from_sorted(&vals).map_err(|e| {
        FormatErr::InvalidBlock(format!("eliasfano block_offs failed: {e:?}").into())
      })?;
      (ef.to_bytes(), Vec::new())
    } else {
      let mut starts = Vec::with_capacity(self.entry_li.len());
      let mut ends = Vec::with_capacity(self.entry_li.len());
      for entry in &self.entry_li {
        starts.push(entry.handle.off);
        ends.push(entry.handle.off + u64::from(entry.handle.len));
      }
      let ef_s = EliasFano::from_sorted(&starts).map_err(|e| {
        FormatErr::InvalidBlock(format!("eliasfano block_offs failed: {e:?}").into())
      })?;
      let ef_e = EliasFano::from_sorted(&ends).map_err(|e| {
        FormatErr::InvalidBlock(format!("eliasfano block_ends failed: {e:?}").into())
      })?;
      (ef_s.to_bytes(), ef_e.to_bytes())
    };

    let (key_offs_bytes, key_arena) = if self.entry_li.is_empty() {
      (Vec::new(), Vec::new())
    } else {
      let mut key_offs = Vec::with_capacity(self.entry_li.len() * 2 + 1);
      let mut arena = Vec::new();
      key_offs.push(0_u64);
      for entry in &self.entry_li {
        arena.extend_from_slice(&entry.first_key);
        key_offs.push(arena.len() as u64);
        arena.extend_from_slice(&entry.last_key);
        key_offs.push(arena.len() as u64);
      }
      let ef_k = EliasFano::from_sorted(&key_offs)
        .map_err(|e| FormatErr::InvalidBlock(format!("eliasfano key_offs failed: {e:?}").into()))?;
      (ef_k.to_bytes(), arena)
    };

    let bo_len = checked_u32(block_offs_bytes.len())?;
    let be_len = checked_u32(block_ends_bytes.len())?;
    let ko_len = checked_u32(key_offs_bytes.len())?;
    let ka_len = checked_u32(key_arena.len())?;
    let flags = if contiguous { INDEX_FLAG_CONTIGUOUS } else { 0 };

    let total_body = INDEX_HEADER_LEN
      .checked_add(block_offs_bytes.len())
      .and_then(|v| v.checked_add(block_ends_bytes.len()))
      .and_then(|v| v.checked_add(key_offs_bytes.len()))
      .and_then(|v| v.checked_add(key_arena.len()))
      .ok_or_else(|| FormatErr::InvalidBlock(Box::from("index frame size overflow")))?;
    let mut out = Vec::with_capacity(total_body + 4);
    out.extend_from_slice(&INDEX_MAGIC);
    out.extend_from_slice(&FORMAT_VER.to_le_bytes());
    out.push(flags);
    out.push(0);
    out.extend_from_slice(&entry_cnt.to_le_bytes());
    out.extend_from_slice(&bo_len.to_le_bytes());
    out.extend_from_slice(&be_len.to_le_bytes());
    out.extend_from_slice(&ko_len.to_le_bytes());
    out.extend_from_slice(&ka_len.to_le_bytes());
    out.extend_from_slice(&block_offs_bytes);
    out.extend_from_slice(&block_ends_bytes);
    out.extend_from_slice(&key_offs_bytes);
    out.extend_from_slice(&key_arena);
    let sum = crc32c(&out);
    out.extend_from_slice(&sum.to_le_bytes());
    Ok(out)
  }

  /// Verifies CRC32C and decodes an [`SstIndex`] via [`SstIndexRef`].
  pub fn decode_checked(raw: &[u8]) -> FormatResult<Self> {
    Self::decode_checked_with_limit(raw, DEFAULT_MAX_INDEX_ENTRIES, DEFAULT_MAX_INDEX_BYTES)
  }

  /// Verifies CRC32C and decodes an [`SstIndex`] enforcing `max_entries` and `max_bytes`.
  pub fn decode_checked_with_limit(
    raw: &[u8],
    max_entries: usize,
    max_bytes: usize,
  ) -> FormatResult<Self> {
    SstIndexRef::decode_checked_with_limit(raw, max_entries, max_bytes)?.to_owned_index()
  }

  /// Binary-searches for the unique block whose `[first_key, last_key]` covers `target`.
  pub fn find_block(&self, target: &[u8]) -> Option<&IndexEntry> {
    let idx = self
      .entry_li
      .binary_search_by(|entry| {
        if target < entry.first_key.as_slice() {
          Ordering::Greater
        } else if target > entry.last_key.as_slice() {
          Ordering::Less
        } else {
          Ordering::Equal
        }
      })
      .ok()?;
    self.entry_li.get(idx)
  }
}

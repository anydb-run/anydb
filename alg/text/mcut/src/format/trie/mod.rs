#[cfg(feature = "build")]
mod build;

use core::mem;

#[cfg(feature = "build")]
pub use build::{NgramKey, build_fused_trie};

use crate::{
  error::{Error, Result},
  format::bmp::{BmpPageIndex, BmpPageMeta},
};

const TRIE_HEADER_SIZE: usize = 32;
pub const ROOT_STRIDE: usize = 4;
pub const SLOT_STRIDE: usize = 12;
const GROUP_WIDTH: usize = 8;

const MAX_CHAR_ID: usize = (1 << 14) - 1;
const MAX_INTERNAL_ID: usize = (1 << 18) - 1;
const CHILD_MASK: u32 = (1 << 18) - 1;
const TIER_SHIFT: u32 = 18;
const TIER_MASK: u32 = 0b11;
const BLOOM12_SHIFT: u32 = 20;

const HASH_MUL: u32 = 0x9E37_79B1;
const MIX_MUL: u32 = 0x85EB_CA6B;
const SWAR_ONE: u64 = 0x0101_0101_0101_0101;
const SWAR_LO7: u64 = 0x7F7F_7F7F_7F7F_7F7F;
const SWAR_MSB: u64 = 0x8080_8080_8080_8080;

/// Decoded slot match returned by [`FusedTrie::probe_slot`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct TrieSlot {
  pub child_id: u32,
  pub word_tier: u8,
  pub bloom12: u16,
  pub bloom8: u8,
  pub weight: [i8; 3],
}

/// Validated section offsets for O(1) zero-recheck reconstruction of [`FusedTrie`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct FusedTrieMeta {
  raw_len: usize,
  char_count: u32,
  group_count: u32,
  total_group: u32,
  hot0_base: u32,
  hot0_len: u32,
  hot1_base: u32,
  hot1_len: u32,
  bmp_fb_meta: BmpPageMeta,
  hot0_range: (usize, usize),
  hot1_range: (usize, usize),
  bmp_fb_slice_range: (usize, usize),
  bmp_fb_id_range: (usize, usize),
  non_bmp_key_range: (usize, usize),
  non_bmp_id_range: (usize, usize),
  root_range: (usize, usize),
  ctrl_range: (usize, usize),
  slot_range: (usize, usize),
}

/// Zero-copy static 8-slot `u64`-SWAR SwissTable trie fusing L1-resident unigram weights,
/// bigram/trigram weights, 2-tier dictionary prefix matching, and 20-bit depth>=2 child Bloom filters.
#[derive(Clone, Copy, Debug)]
pub struct FusedTrie<'a> {
  raw_len: usize,
  char_count: u32,
  group_count: u32,
  total_group: u32,
  hot0_base: u32,
  hot0_len: u32,
  hot1_base: u32,
  hot1_len: u32,
  hot0_lut: &'a [[u8; 2]],
  hot1_lut: &'a [[u8; 2]],
  bmp_fb_index: BmpPageIndex<'a>,
  bmp_fb_id: &'a [[u8; 2]],
  non_bmp_key: &'a [[u8; 4]],
  non_bmp_id: &'a [[u8; 2]],
  root_table: &'a [[u8; ROOT_STRIDE]],
  ctrl_table: &'a [[u8; GROUP_WIDTH]],
  slot_group_table: &'a [[[u8; SLOT_STRIDE]; GROUP_WIDTH]],
}

impl<'a> FusedTrie<'a> {
  pub const fn empty() -> Self {
    Self {
      raw_len: 0,
      char_count: 0,
      group_count: 0,
      total_group: 0,
      hot0_base: 0,
      hot0_len: 0,
      hot1_base: 0,
      hot1_len: 0,
      hot0_lut: &[],
      hot1_lut: &[],
      bmp_fb_index: BmpPageIndex::empty(),
      bmp_fb_id: &[],
      non_bmp_key: &[],
      non_bmp_id: &[],
      root_table: &[],
      ctrl_table: &[],
      slot_group_table: &[],
    }
  }

  pub fn from_slice(slice: &'a [u8]) -> Result<Self> {
    if slice.is_empty() {
      return Ok(Self::empty());
    }
    if slice.len() < TRIE_HEADER_SIZE {
      return Err(Error::InvalidModel {
        reason: "truncated fused trie header",
      });
    }

    let char_count = u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]);
    let group_count = u32::from_le_bytes([slice[4], slice[5], slice[6], slice[7]]);
    let total_group = u32::from_le_bytes([slice[8], slice[9], slice[10], slice[11]]);
    let hot0_base = u32::from(u16::from_le_bytes([slice[12], slice[13]]));
    let hot0_len = u32::from(u16::from_le_bytes([slice[14], slice[15]]));
    let hot1_base = u32::from(u16::from_le_bytes([slice[16], slice[17]]));
    let hot1_len = u32::from(u16::from_le_bytes([slice[18], slice[19]]));
    let bmp_fb_len = u32::from_le_bytes([slice[20], slice[21], slice[22], slice[23]]) as usize;
    let non_bmp_count = u32::from_le_bytes([slice[24], slice[25], slice[26], slice[27]]) as usize;
    let internal_count = u32::from_le_bytes([slice[28], slice[29], slice[30], slice[31]]);

    if char_count as usize > MAX_CHAR_ID
      || internal_count as usize > MAX_INTERNAL_ID
      || internal_count < char_count
    {
      return Err(Error::InvalidModel {
        reason: "fused trie counts out of bit budget",
      });
    }
    if group_count == 0 || total_group <= group_count {
      return Err(Error::InvalidModel {
        reason: "fused trie group geometry invalid",
      });
    }
    if hot0_base + hot0_len > 65_536 || hot1_base + hot1_len > 65_536 {
      return Err(Error::InvalidModel {
        reason: "fused trie hot lut range out of bmp bounds",
      });
    }

    let hot0_byte_len = (hot0_len as usize) * 2;
    let hot1_byte_len = (hot1_len as usize) * 2;
    let non_bmp_byte_len = non_bmp_count.checked_mul(6).ok_or(Error::InvalidModel {
      reason: "fused trie non-bmp overflow",
    })?;
    let root_byte_len =
      (char_count as usize + 1)
        .checked_mul(ROOT_STRIDE)
        .ok_or(Error::InvalidModel {
          reason: "fused trie root length overflow",
        })?;
    let ctrl_byte_len =
      (total_group as usize)
        .checked_mul(GROUP_WIDTH)
        .ok_or(Error::InvalidModel {
          reason: "fused trie ctrl length overflow",
        })?;
    let slot_byte_len = ctrl_byte_len
      .checked_mul(SLOT_STRIDE)
      .ok_or(Error::InvalidModel {
        reason: "fused trie slot length overflow",
      })?;

    let mut off = TRIE_HEADER_SIZE;
    let hot0_slice = take_sub(slice, &mut off, hot0_byte_len)?;
    let hot1_slice = take_sub(slice, &mut off, hot1_byte_len)?;
    let bmp_fb_slice = take_sub(slice, &mut off, bmp_fb_len)?;
    let non_bmp_slice = take_sub(slice, &mut off, non_bmp_byte_len)?;
    let root_slice = take_sub(slice, &mut off, root_byte_len)?;
    let ctrl_slice = take_sub(slice, &mut off, ctrl_byte_len)?;
    let slot_slice = take_sub(slice, &mut off, slot_byte_len)?;
    if off != slice.len() {
      return Err(Error::InvalidModel {
        reason: "fused trie trailing bytes mismatch",
      });
    }

    let (hot0_lut, hot0_rem) = hot0_slice.as_chunks::<2>();
    let (hot1_lut, hot1_rem) = hot1_slice.as_chunks::<2>();
    if !hot0_rem.is_empty() || !hot1_rem.is_empty() {
      return Err(Error::InvalidModel {
        reason: "fused trie hot lut alignment mismatch",
      });
    }

    let (bmp_fb_index, bmp_fb_id) = if bmp_fb_slice.is_empty() {
      (BmpPageIndex::empty(), &[][..])
    } else {
      let (idx, rem) = BmpPageIndex::from_slice(bmp_fb_slice)?;
      if rem.len() != idx.entry_count() * 2 {
        return Err(Error::InvalidModel {
          reason: "fused trie bmp fallback id length mismatch",
        });
      }
      let (id_li, id_rem) = rem.as_chunks::<2>();
      if !id_rem.is_empty() {
        return Err(Error::InvalidModel {
          reason: "fused trie bmp fallback alignment mismatch",
        });
      }
      (idx, id_li)
    };

    let non_bmp_key_len = non_bmp_count * 4;
    let (non_bmp_key, nb_key_rem) = non_bmp_slice[..non_bmp_key_len].as_chunks::<4>();
    let (non_bmp_id, nb_id_rem) = non_bmp_slice[non_bmp_key_len..].as_chunks::<2>();
    if !nb_key_rem.is_empty() || !nb_id_rem.is_empty() {
      return Err(Error::InvalidModel {
        reason: "fused trie non-bmp alignment mismatch",
      });
    }

    validate_char_id(hot0_lut, char_count)?;
    validate_char_id(hot1_lut, char_count)?;
    validate_char_id(bmp_fb_id, char_count)?;
    validate_char_id(non_bmp_id, char_count)?;

    let mut prev = u32::from(u16::MAX);
    for chunk in non_bmp_key {
      let cp = u32::from_le_bytes(*chunk);
      if cp <= prev {
        return Err(Error::InvalidModel {
          reason: "fused trie non-bmp keys unsorted",
        });
      }
      prev = cp;
    }

    let (root_table, root_rem) = root_slice.as_chunks::<ROOT_STRIDE>();
    let (ctrl_table, ctrl_rem) = ctrl_slice.as_chunks::<GROUP_WIDTH>();
    let (slot_li, slot_rem) = slot_slice.as_chunks::<SLOT_STRIDE>();
    let (slot_group_table, group_rem) = slot_li.as_chunks::<GROUP_WIDTH>();
    if !root_rem.is_empty()
      || !ctrl_rem.is_empty()
      || !slot_rem.is_empty()
      || !group_rem.is_empty()
      || slot_group_table.len() != ctrl_table.len()
    {
      return Err(Error::InvalidModel {
        reason: "fused trie table geometry mismatch",
      });
    }

    // Validate trailing all-zero sentinel control group so probing always terminates.
    if ctrl_table.last() != Some(&[0u8; GROUP_WIDTH]) {
      return Err(Error::InvalidModel {
        reason: "fused trie missing trailing sentinel group",
      });
    }

    // Validate stored child_id bounds once at load time so hot-path probes omit redundant checks.
    for slot in slot_li {
      let w0 = u32::from_le_bytes([slot[0], slot[1], slot[2], slot[3]]);
      if w0 != 0 {
        let w1 = u32::from_le_bytes([slot[4], slot[5], slot[6], slot[7]]);
        if (w1 & CHILD_MASK) > internal_count {
          return Err(Error::InvalidModel {
            reason: "fused trie child_id out of range",
          });
        }
      }
    }

    Ok(Self {
      raw_len: slice.len(),
      char_count,
      group_count,
      total_group,
      hot0_base,
      hot0_len,
      hot1_base,
      hot1_len,
      hot0_lut,
      hot1_lut,
      bmp_fb_index,
      bmp_fb_id,
      non_bmp_key,
      non_bmp_id,
      root_table,
      ctrl_table,
      slot_group_table,
    })
  }

  /// Captures validated section offsets relative to `trie_slice` for zero-recheck borrowing.
  pub(crate) fn meta(&self, trie_slice: &[u8]) -> FusedTrieMeta {
    let base_ptr = trie_slice.as_ptr() as usize;
    let span = |ptr: *const u8, byte_len: usize| -> (usize, usize) {
      if byte_len == 0 {
        (0, 0)
      } else {
        let start = (ptr as usize).saturating_sub(base_ptr);
        (start, start + byte_len)
      }
    };
    let hot0_range = span(
      self.hot0_lut.as_ptr().cast(),
      mem::size_of_val(self.hot0_lut),
    );
    let hot1_range = span(
      self.hot1_lut.as_ptr().cast(),
      mem::size_of_val(self.hot1_lut),
    );
    let bmp_fb_meta = self.bmp_fb_index.meta();
    let bmp_fb_id_range = span(
      self.bmp_fb_id.as_ptr().cast(),
      mem::size_of_val(self.bmp_fb_id),
    );
    let non_bmp_key_range = span(
      self.non_bmp_key.as_ptr().cast(),
      mem::size_of_val(self.non_bmp_key),
    );
    let non_bmp_id_range = span(
      self.non_bmp_id.as_ptr().cast(),
      mem::size_of_val(self.non_bmp_id),
    );
    let root_range = span(
      self.root_table.as_ptr().cast(),
      mem::size_of_val(self.root_table),
    );
    let ctrl_range = span(
      self.ctrl_table.as_ptr().cast(),
      mem::size_of_val(self.ctrl_table),
    );
    let slot_range = span(
      self.slot_group_table.as_ptr().cast(),
      mem::size_of_val(self.slot_group_table),
    );
    let bmp_fb_slice_range = if bmp_fb_meta.page_count == 0 {
      (0, 0)
    } else {
      let bmp_start = hot1_range.1.max(hot0_range.1).max(TRIE_HEADER_SIZE);
      (bmp_start, bmp_fb_id_range.0)
    };
    FusedTrieMeta {
      raw_len: self.raw_len,
      char_count: self.char_count,
      group_count: self.group_count,
      total_group: self.total_group,
      hot0_base: self.hot0_base,
      hot0_len: self.hot0_len,
      hot1_base: self.hot1_base,
      hot1_len: self.hot1_len,
      bmp_fb_meta,
      hot0_range,
      hot1_range,
      bmp_fb_slice_range,
      bmp_fb_id_range,
      non_bmp_key_range,
      non_bmp_id_range,
      root_range,
      ctrl_range,
      slot_range,
    }
  }

  /// Reconstructs a [`FusedTrie`] from pre-validated `slice` and `meta` in O(1).
  pub(crate) fn from_meta(slice: &'a [u8], meta: FusedTrieMeta) -> Self {
    if meta.raw_len == 0 {
      return Self::empty();
    }
    let sub = |(s, e): (usize, usize)| -> &'a [u8] { slice.get(s..e).unwrap_or(&[]) };
    let (hot0_lut, _) = sub(meta.hot0_range).as_chunks::<2>();
    let (hot1_lut, _) = sub(meta.hot1_range).as_chunks::<2>();
    let bmp_fb_index = if meta.bmp_fb_meta.page_count == 0 {
      BmpPageIndex::empty()
    } else {
      BmpPageIndex::from_meta(sub(meta.bmp_fb_slice_range), meta.bmp_fb_meta)
    };
    let (bmp_fb_id, _) = sub(meta.bmp_fb_id_range).as_chunks::<2>();
    let (non_bmp_key, _) = sub(meta.non_bmp_key_range).as_chunks::<4>();
    let (non_bmp_id, _) = sub(meta.non_bmp_id_range).as_chunks::<2>();
    let (root_table, _) = sub(meta.root_range).as_chunks::<ROOT_STRIDE>();
    let (ctrl_table, _) = sub(meta.ctrl_range).as_chunks::<GROUP_WIDTH>();
    let (slot_li, _) = sub(meta.slot_range).as_chunks::<SLOT_STRIDE>();
    let (slot_group_table, _) = slot_li.as_chunks::<GROUP_WIDTH>();
    Self {
      raw_len: meta.raw_len,
      char_count: meta.char_count,
      group_count: meta.group_count,
      total_group: meta.total_group,
      hot0_base: meta.hot0_base,
      hot0_len: meta.hot0_len,
      hot1_base: meta.hot1_base,
      hot1_len: meta.hot1_len,
      hot0_lut,
      hot1_lut,
      bmp_fb_index,
      bmp_fb_id,
      non_bmp_key,
      non_bmp_id,
      root_table,
      ctrl_table,
      slot_group_table,
    }
  }

  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.raw_len == 0 || self.char_count == 0
  }

  #[inline]
  pub const fn byte_len(&self) -> usize {
    self.raw_len
  }

  #[inline]
  pub const fn char_count(&self) -> u32 {
    self.char_count
  }

  #[inline]
  pub const fn slot_count(&self) -> u32 {
    self.total_group.saturating_mul(GROUP_WIDTH as u32)
  }

  /// Whether `hot0_lut` directly covers the entire CJK Unified Ideographs block `U+4E00..=U+9FFF`.
  #[inline(always)]
  pub const fn has_direct_han_lut(&self) -> bool {
    self.hot0_base == 0x4E00 && self.hot0_len == 0x5200
  }

  /// Single-table `char_id` lookup for BMP Han codepoints `0x4E00..=0x9FFF`.
  #[inline(always)]
  pub fn char_id_han(&self, u: u32) -> u16 {
    let idx = u.wrapping_sub(0x4E00) as usize;
    self
      .hot0_lut
      .get(idx)
      .map_or(0, |pair| u16::from_le_bytes(*pair))
  }

  /// Resolves a BMP codepoint `u <= 0xFFFF` directly to its compact `char_id` (`0` = OOV).
  #[inline(always)]
  pub fn char_id_bmp(&self, u: u32) -> u16 {
    let r0 = u.wrapping_sub(self.hot0_base);
    if r0 < self.hot0_len
      && let Some(pair) = self.hot0_lut.get(r0 as usize)
    {
      return u16::from_le_bytes(*pair);
    }
    let r1 = u.wrapping_sub(self.hot1_base);
    if r1 < self.hot1_len
      && let Some(pair) = self.hot1_lut.get(r1 as usize)
    {
      return u16::from_le_bytes(*pair);
    }
    if let Some(idx) = self.bmp_fb_index.get_u16(u as u16)
      && let Some(pair) = self.bmp_fb_id.get(idx)
    {
      return u16::from_le_bytes(*pair);
    }
    0
  }

  /// Resolves any Unicode scalar `ch` to its compact `char_id` (`0` = OOV).
  #[inline(always)]
  pub fn char_id(&self, ch: char) -> u16 {
    let u = ch as u32;
    if u <= u32::from(u16::MAX) {
      return self.char_id_bmp(u);
    }
    if let Ok(idx) = self
      .non_bmp_key
      .binary_search_by_key(&u, |chunk| u32::from_le_bytes(*chunk))
      && let Some(pair) = self.non_bmp_id.get(idx)
    {
      return u16::from_le_bytes(*pair);
    }
    0
  }

  /// Reads forward-offset unigram weights `[w_m1, w_0, w_p1, w_p2]` from the L1-resident root table.
  #[inline(always)]
  pub fn root_weight(&self, ch_id: u16) -> [i8; 4] {
    match self.root_table.get(usize::from(ch_id)) {
      Some(rec) => [rec[0] as i8, rec[1] as i8, rec[2] as i8, rec[3] as i8],
      None => [0; 4],
    }
  }

  /// Checks whether `ch_id` passes an internal node's 20-bit child Bloom filter.
  #[inline(always)]
  pub const fn child_may_have_child(bloom12: u16, bloom8: u8, ch_id: u16) -> bool {
    let (bit12, bit8) = bloom20_bit(ch_id);
    ((bloom12 & bit12) != 0) && ((bloom8 & bit8) != 0)
  }

  /// Probes `(parent_id, ch_id)` via 8-slot `u64`-SWAR SwissTable tag matching.
  /// Callers guarantee `1 <= parent_id <= internal_count` and `ch_id != 0` (validated at load time).
  #[inline(always)]
  pub(crate) fn probe_slot(&self, parent_id: u32, ch_id: u16) -> Option<TrieSlot> {
    let key = (parent_id << 14) | u32::from(ch_id);
    let h = hash_key(key);
    let tag = (h as u8) | 0x80;
    let mut g = group_bucket(h, self.group_count);

    loop {
      let ctrl_byte = self.ctrl_table.get(g)?;
      let ctrl = u64::from_le_bytes(*ctrl_byte);
      let mut mask = match_tag_u64(ctrl, tag);
      if mask != 0 {
        let group = self.slot_group_table.get(g)?;
        while mask != 0 {
          let lane = ((mask.trailing_zeros() >> 3) as usize) & 7;
          mask &= mask - 1;
          let slot = &group[lane];
          let w0 = u32::from_le_bytes([slot[0], slot[1], slot[2], slot[3]]);
          if w0 == key {
            let w1 = u32::from_le_bytes([slot[4], slot[5], slot[6], slot[7]]);
            return Some(TrieSlot {
              child_id: w1 & CHILD_MASK,
              word_tier: ((w1 >> TIER_SHIFT) & TIER_MASK) as u8,
              bloom12: (w1 >> BLOOM12_SHIFT) as u16,
              bloom8: slot[11],
              weight: [slot[8] as i8, slot[9] as i8, slot[10] as i8],
            });
          }
        }
      }
      if has_empty_u64(ctrl) {
        return None;
      }
      g += 1;
    }
  }

  /// Advances one character from `slot` through the 20-bit Bloom filter and SwissTable probe.
  #[inline(always)]
  fn step_slot(&self, slot: TrieSlot, ch: char) -> Option<TrieSlot> {
    if slot.child_id == 0 {
      return None;
    }
    let id = self.char_id(ch);
    if id == 0 || !Self::child_may_have_child(slot.bloom12, slot.bloom8, id) {
      return None;
    }
    self.probe_slot(slot.child_id, id)
  }

  /// Calls `f(end_byte, char_len)` for every dictionary word starting at `start` in `text`.
  #[inline]
  pub fn for_each_word_prefix<F: FnMut(usize, usize)>(&self, text: &str, start: usize, mut f: F) {
    if self.is_empty() {
      return;
    }
    let Some(tail) = text.get(start..) else {
      return;
    };
    let mut iter = tail.char_indices();
    let Some((_, c0)) = iter.next() else {
      return;
    };
    let id0 = self.char_id(c0);
    if id0 == 0 {
      return;
    }
    let Some((rel1, c1)) = iter.next() else {
      return;
    };
    let id1 = self.char_id(c1);
    if id1 == 0 {
      return;
    }
    let Some(mut slot) = self.probe_slot(u32::from(id0), id1) else {
      return;
    };
    let mut char_len = 2usize;
    if slot.word_tier != 0 {
      f(start + rel1 + c1.len_utf8(), char_len);
    }

    for (rel, ch) in iter {
      let Some(next_slot) = self.step_slot(slot, ch) else {
        break;
      };
      slot = next_slot;
      char_len += 1;
      if slot.word_tier != 0 {
        f(start + rel + ch.len_utf8(), char_len);
      }
    }
  }

  /// Exact dictionary membership check for `Search` and `Full` modes.
  #[inline]
  pub fn contains(&self, word: &str) -> bool {
    if self.is_empty() {
      return false;
    }
    let mut iter = word.chars();
    let Some(c0) = iter.next() else {
      return false;
    };
    let id0 = self.char_id(c0);
    let Some(c1) = iter.next() else {
      return false;
    };
    let id1 = self.char_id(c1);
    if id0 == 0 || id1 == 0 {
      return false;
    }
    let Some(mut slot) = self.probe_slot(u32::from(id0), id1) else {
      return false;
    };
    for ch in iter {
      let Some(next_slot) = self.step_slot(slot, ch) else {
        return false;
      };
      slot = next_slot;
    }
    slot.word_tier != 0
  }
}

fn validate_char_id(pair_li: &[[u8; 2]], char_count: u32) -> Result<()> {
  for pair in pair_li {
    if u32::from(u16::from_le_bytes(*pair)) > char_count {
      return Err(Error::InvalidModel {
        reason: "fused trie char_id out of range",
      });
    }
  }
  Ok(())
}

fn take_sub<'a>(slice: &'a [u8], off: &mut usize, len: usize) -> Result<&'a [u8]> {
  let end = off.checked_add(len).ok_or(Error::InvalidModel {
    reason: "fused trie section offset overflow",
  })?;
  if end > slice.len() {
    return Err(Error::InvalidModel {
      reason: "fused trie section truncated",
    });
  }
  let sub = &slice[*off..end];
  *off = end;
  Ok(sub)
}

#[inline(always)]
pub(super) const fn hash_key(key: u32) -> u32 {
  let mut h = key.wrapping_mul(HASH_MUL);
  h ^= h >> 16;
  h = h.wrapping_mul(MIX_MUL);
  h ^ (h >> 15)
}

#[inline(always)]
pub(super) const fn group_bucket(h: u32, group_count: u32) -> usize {
  (((h as u64) * (group_count as u64)) >> 32) as usize
}

/// Zero-carry exact 8-lane byte equality mask: sets bit `8 * lane + 7` iff `ctrl[lane] == tag`.
#[inline(always)]
const fn match_tag_u64(ctrl: u64, tag: u8) -> u64 {
  let x = ctrl ^ (tag as u64).wrapping_mul(SWAR_ONE);
  let lo7 = (x & SWAR_LO7).wrapping_add(SWAR_LO7);
  !(lo7 | x | SWAR_LO7)
}

/// Returns `true` iff any lane in `ctrl` is empty (`0x00`; occupied tags always have bit 7 set).
#[inline(always)]
const fn has_empty_u64(ctrl: u64) -> bool {
  (!ctrl & SWAR_MSB) != 0
}

#[inline(always)]
pub(super) const fn bloom20_bit(ch_id: u16) -> (u16, u8) {
  let h = (ch_id as u32).wrapping_mul(HASH_MUL);
  let b12 = ((h >> 24) * 12) >> 8;
  let b8 = (h >> 21) & 7;
  (1u16 << b12, 1u8 << b8)
}

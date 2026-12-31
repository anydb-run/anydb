use crate::error::{Error, Result};

const BMP_HEADER_SIZE: usize = 8;
const PAGE_META_SIZE: usize = 10;

/// Compact zero-copy BMP page-bitmap index mapping 16-bit codepoints in 64-codepoint pages
/// to dense `0..entry_count` value indices via O(1) lookup + `popcount`.
#[derive(Clone, Copy, Debug)]
pub struct BmpPageIndex<'a> {
  min_page: u16,
  page_count: u16,
  entry_count: u32,
  meta_byte: &'a [u8],
}

/// Validated offset metadata for reconstructing a [`BmpPageIndex`] in O(1).
#[derive(Clone, Copy, Debug)]
pub(crate) struct BmpPageMeta {
  pub min_page: u16,
  pub page_count: u16,
  pub entry_count: u32,
  pub meta_len: usize,
}

impl<'a> BmpPageIndex<'a> {
  pub const fn empty() -> Self {
    Self {
      min_page: 0,
      page_count: 0,
      entry_count: 0,
      meta_byte: &[],
    }
  }

  /// Extracts validated metadata for zero-recheck reconstruction via [`Self::from_meta`].
  #[inline]
  pub(crate) const fn meta(&self) -> BmpPageMeta {
    BmpPageMeta {
      min_page: self.min_page,
      page_count: self.page_count,
      entry_count: self.entry_count,
      meta_len: self.meta_byte.len(),
    }
  }

  /// Reconstructs a [`BmpPageIndex`] from previously validated slice & metadata.
  #[inline]
  pub(crate) fn from_meta(slice: &'a [u8], meta: BmpPageMeta) -> Self {
    if meta.page_count == 0 {
      return Self::empty();
    }
    let start = BMP_HEADER_SIZE;
    let end = start + meta.meta_len;
    let meta_byte = slice.get(start..end).unwrap_or(&[]);
    Self {
      min_page: meta.min_page,
      page_count: meta.page_count,
      entry_count: meta.entry_count,
      meta_byte,
    }
  }

  pub fn from_slice(slice: &'a [u8]) -> Result<(Self, &'a [u8])> {
    if slice.is_empty() {
      return Ok((Self::empty(), &[]));
    }
    if slice.len() < BMP_HEADER_SIZE {
      return Err(Error::InvalidModel {
        reason: "truncated bmp page header",
      });
    }
    let min_page = u16::from_le_bytes([slice[0], slice[1]]);
    let page_count = u16::from_le_bytes([slice[2], slice[3]]);
    let entry_count = u32::from_le_bytes([slice[4], slice[5], slice[6], slice[7]]);

    if page_count == 0 {
      if entry_count != 0 || min_page != 0 {
        return Err(Error::InvalidModel {
          reason: "invalid empty bmp page index",
        });
      }
      return Ok((Self::empty(), &slice[BMP_HEADER_SIZE..]));
    }

    if usize::from(min_page) + usize::from(page_count) > 1024 || entry_count > 65_536 {
      return Err(Error::InvalidModel {
        reason: "bmp page range out of bounds",
      });
    }

    let meta_len = usize::from(page_count) * PAGE_META_SIZE;
    let tail_start = BMP_HEADER_SIZE + meta_len;
    if slice.len() < tail_start {
      return Err(Error::InvalidModel {
        reason: "truncated bmp page metadata",
      });
    }
    let meta_byte = &slice[BMP_HEADER_SIZE..tail_start];

    let mut total = 0u32;
    let (chunk_li, _) = meta_byte.as_chunks::<PAGE_META_SIZE>();
    for meta in chunk_li {
      let bitmap = u64::from_le_bytes([
        meta[0], meta[1], meta[2], meta[3], meta[4], meta[5], meta[6], meta[7],
      ]);
      let base = u16::from_le_bytes([meta[8], meta[9]]) as u32;
      if base != total {
        return Err(Error::InvalidModel {
          reason: "bmp page base index mismatch",
        });
      }
      total += bitmap.count_ones();
    }
    if total != entry_count {
      return Err(Error::InvalidModel {
        reason: "bmp page entry count mismatch",
      });
    }

    Ok((
      Self {
        min_page,
        page_count,
        entry_count,
        meta_byte,
      },
      &slice[tail_start..],
    ))
  }

  pub const fn is_empty(&self) -> bool {
    self.entry_count == 0
  }

  pub const fn entry_count(&self) -> usize {
    self.entry_count as usize
  }

  #[inline]
  pub fn get(&self, ch: char) -> Option<usize> {
    let cp = ch as u32;
    if cp > u32::from(u16::MAX) {
      return None;
    }
    self.get_u16(cp as u16)
  }

  #[inline]
  pub fn get_u16(&self, cp: u16) -> Option<usize> {
    if self.page_count == 0 {
      return None;
    }
    let page = usize::from(cp >> 6);
    let min_p = usize::from(self.min_page);
    if page < min_p {
      return None;
    }
    let rel_p = page - min_p;
    if rel_p >= usize::from(self.page_count) {
      return None;
    }
    let off = rel_p * PAGE_META_SIZE;
    let meta = self.meta_byte.get(off..off + PAGE_META_SIZE)?;
    let bitmap = u64::from_le_bytes([
      meta[0], meta[1], meta[2], meta[3], meta[4], meta[5], meta[6], meta[7],
    ]);
    let bit = 1u64 << (cp & 63);
    if (bitmap & bit) == 0 {
      return None;
    }
    let base = u16::from_le_bytes([meta[8], meta[9]]) as usize;
    let idx = base + (bitmap & (bit - 1)).count_ones() as usize;
    (idx < self.entry_count as usize).then_some(idx)
  }
}

/// Encodes strictly ascending BMP codepoints `(0..=0xFFFF)` into `BmpPageIndex` bytes.
pub(crate) fn encode_bmp_page_header(cp_li: &[u16], out: &mut Vec<u8>) {
  if cp_li.is_empty() {
    return;
  }
  let min_page = cp_li[0] >> 6;
  let max_page = cp_li[cp_li.len() - 1] >> 6;
  let page_count = max_page - min_page + 1;
  let entry_count = cp_li.len() as u32;

  let mut bitmap_li = vec![0u64; usize::from(page_count)];
  for (i, &cp) in cp_li.iter().enumerate() {
    debug_assert!(i == 0 || cp_li[i - 1] < cp);
    let rel_p = usize::from((cp >> 6) - min_page);
    bitmap_li[rel_p] |= 1u64 << (cp & 63);
  }

  out.reserve(BMP_HEADER_SIZE + usize::from(page_count) * PAGE_META_SIZE);
  out.extend_from_slice(&min_page.to_le_bytes());
  out.extend_from_slice(&page_count.to_le_bytes());
  out.extend_from_slice(&entry_count.to_le_bytes());

  let mut acc = 0u32;
  for bitmap in bitmap_li {
    debug_assert!(acc <= u32::from(u16::MAX) || bitmap == 0);
    let base = acc as u16;
    out.extend_from_slice(&bitmap.to_le_bytes());
    out.extend_from_slice(&base.to_le_bytes());
    acc += bitmap.count_ones();
  }
}

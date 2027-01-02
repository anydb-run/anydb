//! Bounded O(C + P) column projection selector and zero-roundtrip self-contained row projector.

use core::str::from_utf8;

use anydb_spi_type::{
  BitRef, ColId, InetAddr, RowKeyAad, TsQueryRef, TsVectorRef, TypeErr, TypeResult,
};

use crate::{
  codec::{PendingSelfCol, build_self_layout, write_self_header},
  codec_wire::{
    EXT_COL_CNT_SENTINEL, FLAG_BIG_IDS, FLAG_BIG_OFF, FLAG_DENSE_IDS, FLAG_HAS_NULL, FLAG_MASK,
    FLAG_SCHEMA_DENSE, ROW_VERSION, ROW_VERSION_MASK, TAG_ARRAY, TAG_BIT, TAG_BOOL, TAG_BYTEA,
    TAG_DATE, TAG_FLOAT4, TAG_FLOAT8, TAG_HASH16, TAG_HASH32, TAG_INET, TAG_INT1, TAG_INT2,
    TAG_INT4, TAG_INT8, TAG_INT128, TAG_INTERVAL, TAG_JSONB, TAG_MACADDR, TAG_MACADDR8, TAG_NULL,
    TAG_NUMERIC, TAG_OID, TAG_TEXT, TAG_TIME, TAG_TIMESTAMP, TAG_TIMETZ, TAG_TSQUERY, TAG_TSVECTOR,
    TAG_UINT1, TAG_UINT2, TAG_UINT4, TAG_UINT8, TAG_UINT128, TAG_UUID, TAG_VECTOR,
    append_row_trailer, id_at_le, offset_at_le, verify_row_frame,
  },
};

#[inline]
pub(crate) fn parse_row_header(bytes: &[u8]) -> TypeResult<u8> {
  if bytes.len() < 2 {
    return Err(TypeErr::Truncated);
  }
  let ver_flags = bytes[0];
  if (ver_flags & ROW_VERSION_MASK) != ROW_VERSION {
    return Err(TypeErr::InvalidValue("invalid compact row version header"));
  }
  let flags = ver_flags & !ROW_VERSION_MASK;
  if (flags & !FLAG_MASK) != 0 {
    return Err(TypeErr::InvalidValue("unknown compact row header flags"));
  }
  Ok(flags)
}

#[inline]
pub(crate) fn read_col_cnt(bytes: &[u8]) -> TypeResult<(usize, usize)> {
  if bytes.len() < 2 {
    return Err(TypeErr::Truncated);
  }
  if bytes[1] < EXT_COL_CNT_SENTINEL {
    Ok((usize::from(bytes[1]), 2))
  } else {
    let raw = bytes.get(2..4).ok_or(TypeErr::Truncated)?;
    Ok((usize::from(u16::from_le_bytes([raw[0], raw[1]])), 4))
  }
}

#[inline]
pub(crate) fn read_null_bitmap<'a>(
  bytes: &'a [u8],
  pos: &mut usize,
  col_cnt: usize,
  has_null: bool,
) -> TypeResult<&'a [u8]> {
  if !has_null {
    return Ok(&[]);
  }
  let end = pos
    .checked_add(col_cnt.div_ceil(8))
    .ok_or(TypeErr::Overflow)?;
  let slice = bytes.get(*pos..end).ok_or(TypeErr::Truncated)?;
  *pos = end;
  if !slice.is_empty() && !col_cnt.is_multiple_of(8) {
    let unused_mask = !((1_u8 << (col_cnt % 8)) - 1);
    if (slice[slice.len() - 1] & unused_mask) != 0 {
      return Err(TypeErr::InvalidValue("non-zero null bitmap padding"));
    }
  }
  Ok(slice)
}

const BITMAP_WORDS: usize = 64;
const BITMAP_SPAN_LIMIT: u32 = (BITMAP_WORDS * 64) as u32;
const LINEAR_COL_LIMIT: usize = 4;

pub(crate) enum SparseProj<'a> {
  Borrowed(&'a [ColId]),
  Owned(Vec<ColId>),
}

/// O(C + P) projection matcher: bounded bitset sized to the span for bounded spans, sorted
/// two-pointer cursor for sparse column IDs (never allocating proportionally to max sparse
/// `ColId`).
pub(crate) enum ColSelector<'a> {
  All,
  Single(u32),
  Linear(&'a [ColId]),
  Bitmap {
    min_id: u32,
    max_id: u32,
    words: Box<[u64]>,
  },
  Sparse {
    proj: SparseProj<'a>,
    cursor: usize,
    prev_row_id: Option<u32>,
    row_sorted: bool,
  },
}

impl<'a> ColSelector<'a> {
  pub(crate) fn new(col_li: &'a [ColId]) -> Self {
    if col_li.is_empty() {
      return Self::All;
    }
    if col_li.len() == 1 {
      return Self::Single(col_li[0].get());
    }
    if col_li.len() <= LINEAR_COL_LIMIT {
      return Self::Linear(col_li);
    }
    let (mut min_id, mut max_id, mut prev, mut sorted) = (u32::MAX, 0_u32, 0_u32, true);
    for (idx, &cid) in col_li.iter().enumerate() {
      let raw = cid.get();
      min_id = min_id.min(raw);
      max_id = max_id.max(raw);
      if idx > 0 && raw < prev {
        sorted = false;
      }
      prev = raw;
    }
    if max_id - min_id < BITMAP_SPAN_LIMIT {
      let word_cnt = ((max_id - min_id) as usize >> 6) + 1;
      let mut words = vec![0_u64; word_cnt].into_boxed_slice();
      for &cid in col_li {
        let idx = (cid.get() - min_id) as usize;
        words[idx >> 6] |= 1_u64 << (idx & 63);
      }
      return Self::Bitmap {
        min_id,
        max_id,
        words,
      };
    }
    let proj = if sorted {
      SparseProj::Borrowed(col_li)
    } else {
      let mut owned = col_li.to_vec();
      owned.sort_unstable();
      owned.dedup();
      SparseProj::Owned(owned)
    };
    Self::Sparse {
      proj,
      cursor: 0,
      prev_row_id: None,
      row_sorted: true,
    }
  }

  #[inline]
  pub(crate) fn matches(&mut self, col_id: ColId) -> bool {
    match self {
      Self::All => true,
      Self::Single(want) => col_id.get() == *want,
      Self::Linear(li) => li.contains(&col_id),
      Self::Bitmap {
        min_id,
        max_id,
        words,
      } => {
        let raw = col_id.get();
        if raw < *min_id || raw > *max_id {
          return false;
        }
        let idx = (raw - *min_id) as usize;
        ((words[idx >> 6] >> (idx & 63)) & 1) != 0
      }
      Self::Sparse {
        proj,
        cursor,
        prev_row_id,
        row_sorted,
      } => {
        let raw = col_id.get();
        if *row_sorted {
          if prev_row_id.is_some_and(|p| raw < p) {
            *row_sorted = false;
          }
          *prev_row_id = Some(raw);
        }
        let slice = match proj {
          SparseProj::Borrowed(s) => s,
          SparseProj::Owned(v) => v.as_slice(),
        };
        if *row_sorted {
          while *cursor < slice.len() && slice[*cursor].get() < raw {
            *cursor += 1;
          }
          *cursor < slice.len() && slice[*cursor].get() == raw
        } else {
          slice.binary_search(&col_id).is_ok()
        }
      }
    }
  }
}

pub(crate) fn walk_self_contained_selected<F>(
  flags: u8,
  bytes: &[u8],
  col_li: &[ColId],
  mut on_selected: F,
) -> TypeResult<()>
where
  F: FnMut(ColId, u8, usize, usize) -> TypeResult<()>,
{
  let (col_cnt, mut pos) = read_col_cnt(bytes)?;
  let has_null = (flags & FLAG_HAS_NULL) != 0;
  let big_off = (flags & FLAG_BIG_OFF) != 0;
  let dense_ids = (flags & FLAG_DENSE_IDS) != 0;
  let big_ids = (flags & FLAG_BIG_IDS) != 0;
  if dense_ids && big_ids {
    return Err(TypeErr::InvalidValue(
      "dense self-contained row cannot set FLAG_BIG_IDS",
    ));
  }
  let bitmap = read_null_bitmap(bytes, &mut pos, col_cnt, has_null)?;
  let id_raw = if dense_ids {
    &[]
  } else {
    let id_len = col_cnt
      .checked_mul(if big_ids { 4 } else { 1 })
      .ok_or(TypeErr::Overflow)?;
    let end = pos.checked_add(id_len).ok_or(TypeErr::Overflow)?;
    let slice = bytes.get(pos..end).ok_or(TypeErr::Truncated)?;
    pos = end;
    slice
  };

  let null_cnt = if has_null {
    (0..col_cnt)
      .filter(|&slot| (bitmap[slot >> 3] >> (slot & 7)) & 1 != 0)
      .count()
  } else {
    0
  };
  let tags_end = pos
    .checked_add(col_cnt - null_cnt)
    .ok_or(TypeErr::Overflow)?;
  let tags = bytes.get(pos..tags_end).ok_or(TypeErr::Truncated)?;
  pos = tags_end;

  let off_end = pos
    .checked_add(
      col_cnt
        .checked_mul(if big_off { 4 } else { 2 })
        .ok_or(TypeErr::Overflow)?,
    )
    .ok_or(TypeErr::Overflow)?;
  let offset_raw = bytes.get(pos..off_end).ok_or(TypeErr::Truncated)?;
  let payload_base = off_end;
  let expected_payload = if col_cnt == 0 {
    0
  } else {
    offset_at_le(offset_raw, big_off, col_cnt - 1).ok_or(TypeErr::Truncated)?
  };
  if payload_base
    .checked_add(expected_payload)
    .ok_or(TypeErr::Overflow)?
    != bytes.len()
  {
    return Err(TypeErr::InvalidValue(
      "trailing or missing bytes in compact row",
    ));
  }

  let mut selector = ColSelector::new(col_li);
  let (mut tag_idx, mut prev_end, mut prev_col_id) = (0_usize, 0_usize, 0_u32);
  for slot in 0..col_cnt {
    let col_id = if dense_ids {
      ColId::new((slot + 1) as u32)
    } else {
      let raw_id = id_at_le(id_raw, big_ids, slot).ok_or(TypeErr::Truncated)?;
      if raw_id == 0 || raw_id <= prev_col_id {
        return Err(TypeErr::InvalidValue(
          "sparse col_id must be >= 1 and strictly increasing",
        ));
      }
      prev_col_id = raw_id;
      ColId::new(raw_id)
    };
    let end = offset_at_le(offset_raw, big_off, slot).ok_or(TypeErr::Truncated)?;
    if end < prev_end {
      return Err(TypeErr::InvalidValue("regressing column offset"));
    }
    let is_null = has_null && ((bitmap[slot >> 3] >> (slot & 7)) & 1 != 0);
    let tag = if is_null {
      if end != prev_end {
        return Err(TypeErr::InvalidValue("null column must have zero span"));
      }
      TAG_NULL
    } else {
      let t = *tags.get(tag_idx).ok_or(TypeErr::Truncated)?;
      if t == TAG_NULL {
        return Err(TypeErr::InvalidValue("non-null column carried null tag"));
      }
      tag_idx += 1;
      t
    };
    if selector.matches(col_id) {
      on_selected(col_id, tag, payload_base + prev_end, payload_base + end)?;
    }
    prev_end = end;
  }
  Ok(())
}

fn validate_compact_span(tag: u8, abs_start: usize, slice: &[u8]) -> TypeResult<()> {
  let want = match tag {
    TAG_NULL => 0,
    TAG_BOOL => {
      if !matches!(slice, [0 | 1]) {
        return Err(TypeErr::InvalidValue("bool must be 0 or 1"));
      }
      return Ok(());
    }
    TAG_INT1 | TAG_UINT1 => 1,
    TAG_INT2 | TAG_UINT2 => 2,
    TAG_INT4 | TAG_UINT4 | TAG_FLOAT4 | TAG_DATE | TAG_OID => 4,
    TAG_MACADDR => 6,
    TAG_INT8 | TAG_UINT8 | TAG_FLOAT8 | TAG_TIMESTAMP | TAG_TIME | TAG_MACADDR8 => 8,
    TAG_TIMETZ => 12,
    TAG_INT128 | TAG_UINT128 | TAG_UUID | TAG_INTERVAL | TAG_HASH16 => 16,
    TAG_HASH32 => 32,
    TAG_TEXT | TAG_BYTEA | TAG_JSONB | TAG_NUMERIC | TAG_ARRAY | TAG_BIT | TAG_TSVECTOR
    | TAG_TSQUERY => {
      let _ = u32::try_from(abs_start).map_err(|_| TypeErr::Overflow)?;
      let _ = u32::try_from(slice.len()).map_err(|_| TypeErr::Overflow)?;
      match tag {
        TAG_TEXT => {
          from_utf8(slice).map_err(|_| TypeErr::InvalidUtf8)?;
        }
        TAG_BIT => {
          let _ = BitRef::from_wire(slice)?;
        }
        TAG_TSVECTOR => {
          let _ = TsVectorRef::from_wire(slice)?;
        }
        TAG_TSQUERY => {
          let _ = TsQueryRef::from_wire(slice)?;
        }
        _ => {}
      }
      return Ok(());
    }
    TAG_VECTOR => {
      if !slice.len().is_multiple_of(4) {
        return Err(TypeErr::InvalidValue(
          "vector payload length not multiple of 4",
        ));
      }
      let _ = u32::try_from(slice.len() / 4).map_err(|_| TypeErr::Overflow)?;
      return Ok(());
    }
    TAG_INET => {
      let (&fam, rest) = slice.split_first().ok_or(TypeErr::Truncated)?;
      let (&pfx, addr) = rest.split_first().ok_or(TypeErr::Truncated)?;
      match fam {
        4 => {
          let a: [u8; 4] = addr.try_into().map_err(|_| TypeErr::Truncated)?;
          let _ = InetAddr::v4(a, pfx)?;
        }
        6 => {
          let a: [u8; 16] = addr.try_into().map_err(|_| TypeErr::Truncated)?;
          let _ = InetAddr::v6(a, pfx)?;
        }
        _ => return Err(TypeErr::InvalidValue("unknown inet family tag")),
      }
      return Ok(());
    }
    _ => return Err(TypeErr::InvalidValue("unknown compact row datum tag")),
  };
  if slice.len() != want {
    return Err(TypeErr::Truncated);
  }
  Ok(())
}

#[derive(Clone, Copy)]
struct ProjCell {
  meta: PendingSelfCol,
  abs_start: usize,
  abs_end: usize,
}

const INLINE_PROJ_CELLS: usize = 16;
const EMPTY_PROJ_CELL: ProjCell = ProjCell {
  meta: PendingSelfCol {
    col_id: 0,
    tag: TAG_NULL,
    end_off: 0,
  },
  abs_start: 0,
  abs_end: 0,
};

struct ProjBuf {
  inline: [ProjCell; INLINE_PROJ_CELLS],
  inline_len: usize,
  heap: Vec<ProjCell>,
}

impl ProjBuf {
  fn new() -> Self {
    Self {
      inline: [EMPTY_PROJ_CELL; INLINE_PROJ_CELLS],
      inline_len: 0,
      heap: Vec::new(),
    }
  }

  fn push(&mut self, cell: ProjCell, heap_cap: usize) {
    if !self.heap.is_empty() {
      self.heap.push(cell);
      return;
    }
    if self.inline_len < INLINE_PROJ_CELLS {
      self.inline[self.inline_len] = cell;
      self.inline_len += 1;
      return;
    }
    let mut vec = Vec::with_capacity(heap_cap.max(INLINE_PROJ_CELLS + 1));
    vec.extend_from_slice(&self.inline);
    vec.push(cell);
    self.heap = vec;
  }

  #[inline]
  fn as_slice(&self) -> &[ProjCell] {
    if self.heap.is_empty() {
      &self.inline[..self.inline_len]
    } else {
      &self.heap
    }
  }
}

pub(crate) fn project_self_contained_inner(
  raw: &[u8],
  col_li: &[ColId],
  aad: RowKeyAad<'_>,
) -> TypeResult<Vec<u8>> {
  let flags = parse_row_header(raw)?;
  if (flags & FLAG_SCHEMA_DENSE) != 0 {
    return Err(TypeErr::InvalidValue(
      "schema-driven compact row requires non-empty schema",
    ));
  }
  let body = verify_row_frame(raw, aad)?;
  let heap_cap = if col_li.is_empty() { 32 } else { col_li.len() };
  let mut buf = ProjBuf::new();
  let (mut has_null, mut non_null_cnt, mut dense_ids, mut max_id, mut payload_len) =
    (false, 0_usize, true, 0_u32, 0_usize);

  walk_self_contained_selected(flags, body, col_li, |col_id, tag, abs_start, abs_end| {
    let slice = body.get(abs_start..abs_end).ok_or(TypeErr::Truncated)?;
    validate_compact_span(tag, abs_start, slice)?;
    let raw_id = col_id.get();
    if raw_id as usize != buf.as_slice().len() + 1 {
      dense_ids = false;
    }
    max_id = max_id.max(raw_id);
    if tag == TAG_NULL {
      has_null = true;
    } else {
      non_null_cnt += 1;
    }
    payload_len = payload_len
      .checked_add(slice.len())
      .ok_or(TypeErr::Overflow)?;
    let cell = ProjCell {
      meta: PendingSelfCol {
        col_id: raw_id,
        tag,
        end_off: payload_len,
      },
      abs_start,
      abs_end,
    };
    buf.push(cell, heap_cap);
    Ok(())
  })?;

  let cells = buf.as_slice();
  let layout = build_self_layout(
    cells.len(),
    non_null_cnt,
    payload_len,
    has_null,
    dense_ids,
    max_id,
  )?;
  let total_len = layout
    .head_len
    .checked_add(payload_len)
    .ok_or(TypeErr::Overflow)?;
  let mut out = Vec::with_capacity(total_len);
  out.resize(layout.head_len, 0);
  write_self_header(
    &mut out[..layout.head_len],
    layout,
    cells.iter().map(|c| c.meta),
  );
  for cell in cells {
    if cell.abs_end > cell.abs_start {
      out.extend_from_slice(&body[cell.abs_start..cell.abs_end]);
    }
  }
  append_row_trailer(&mut out, 0, aad)?;
  Ok(out)
}

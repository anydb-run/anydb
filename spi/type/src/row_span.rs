//! Pure contiguous `u32` arena span-planning and slice helpers.

use core::result::Result as CoreResult;

/// Failure returned by [`plan_spans`] when computing contiguous `u32` segment bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SpanPlanErr {
  /// Arena already holds entries and adding this record would exceed the configured byte cap.
  BatchFull,
  /// Single record alone exceeds the configured byte cap or `u32::MAX` segment bounds.
  RowTooLarge,
}

/// Planned `u32` segment lengths and base offset for one contiguous arena append.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpanPlan<const N: usize> {
  /// Starting byte offset inside the arena (`base as u32`).
  pub base_off: u32,
  /// Contiguous byte length of each appended segment.
  pub len_li: [u32; N],
  /// Total byte count added to the arena (`sum(len_li)`).
  pub add_byte: usize,
}

/// Validates and plans contiguous `u32` spans for `seg_len_li` starting at `base` within `max_byte`.
///
/// Pure bounds arithmetic with zero IO and zero mutation of caller buffers.
pub fn plan_spans<const N: usize>(
  base: usize,
  max_byte: usize,
  is_empty: bool,
  seg_len_li: [usize; N],
) -> CoreResult<SpanPlan<N>, SpanPlanErr> {
  let cap = max_byte.min(u32::MAX as usize);
  let mut len_li = [0_u32; N];
  let mut add_byte = 0_usize;
  for (slot, seg_len) in len_li.iter_mut().zip(seg_len_li) {
    let Ok(len) = u32::try_from(seg_len) else {
      return Err(SpanPlanErr::RowTooLarge);
    };
    let Some(next) = add_byte.checked_add(seg_len) else {
      return Err(SpanPlanErr::RowTooLarge);
    };
    *slot = len;
    add_byte = next;
  }
  if add_byte > cap {
    return Err(SpanPlanErr::RowTooLarge);
  }
  let Some(end) = base.checked_add(add_byte) else {
    return Err(if is_empty {
      SpanPlanErr::RowTooLarge
    } else {
      SpanPlanErr::BatchFull
    });
  };
  if end > cap {
    return Err(if is_empty {
      SpanPlanErr::RowTooLarge
    } else {
      SpanPlanErr::BatchFull
    });
  }
  let Ok(base_off) = u32::try_from(base) else {
    return Err(SpanPlanErr::BatchFull);
  };
  Ok(SpanPlan {
    base_off,
    len_li,
    add_byte,
  })
}

/// Borrows `N` contiguous `u32` byte segments starting at `base_off`.
#[inline]
pub fn slice_spans<const N: usize>(arena: &[u8], base_off: u32, len_li: [u32; N]) -> [&[u8]; N] {
  let mut cursor = base_off as usize;
  len_li.map(|len| {
    let end = cursor + len as usize;
    let seg = &arena[cursor..end];
    cursor = end;
    seg
  })
}

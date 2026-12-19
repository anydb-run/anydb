use super::*;
use super::plan::*;

#[inline]
pub(super) fn full_mask(width: usize) -> u64 {
  if width >= 64 {
    u64::MAX
  } else {
    (1_u64 << width) - 1
  }
}

#[inline]
pub(super) fn tuple_non_null_mask(vals: &[OwnedDatum]) -> u64 {
  let mut mask = 0_u64;
  for (idx, val) in vals.iter().enumerate() {
    if idx < 64 && !val.is_null() {
      mask |= 1_u64 << idx;
    }
  }
  mask
}

#[inline]
pub(super) fn hash_datum_into(hasher: &mut IHasher, val: &OwnedDatum) {
  if let Some(h) = canonical_hash_datum(val.as_datum(), SqlType::Unknown) {
    hasher.write_u64(h);
  } else {
    hasher.write_u8(0xff);
  }
}

#[inline]
pub(super) fn hash_tuple(vals: &[OwnedDatum]) -> u64 {
  let mut hasher = IHasher::new();
  for val in vals {
    hash_datum_into(&mut hasher, val);
  }
  hasher.finish()
}

#[inline]
pub(super) fn hash_group_tuple(group_id: u32, vals: &[OwnedDatum]) -> u64 {
  let mut hasher = IHasher::new();
  hasher.write_u32(group_id);
  for val in vals {
    hash_datum_into(&mut hasher, val);
  }
  hasher.finish()
}

#[inline]
pub(super) fn hash_group_masked_tuple(group_id: u32, mask: u64, vals: &[OwnedDatum]) -> u64 {
  let mut hasher = IHasher::new();
  hasher.write_u32(group_id);
  hasher.write_u64(mask);
  for (idx, val) in vals.iter().enumerate() {
    if idx < 64 && (mask & (1_u64 << idx)) != 0 {
      hash_datum_into(&mut hasher, val);
    }
  }
  hasher.finish()
}

#[inline]
pub(super) fn tuple_eq(left: &[OwnedDatum], right: &[OwnedDatum]) -> bool {
  left.len() == right.len()
    && left
      .iter()
      .zip(right)
      .all(|(a, b)| !a.is_null() && !b.is_null() && cmp_datum(a, b) == Ordering::Equal)
}

#[inline]
pub(super) fn masked_tuple_eq(left: &[OwnedDatum], right: &[OwnedDatum], mask: u64) -> bool {
  left.len() == right.len()
    && left.iter().zip(right).enumerate().all(|(idx, (a, b))| {
      if idx < 64 && (mask & (1_u64 << idx)) != 0 {
        !a.is_null() && !b.is_null() && cmp_datum(a, b) == Ordering::Equal
      } else {
        true
      }
    })
}

#[inline]
pub(super) fn in_partition(key_hash: u64) -> u16 {
  (key_hash % u64::from(IN_PART_CNT)) as u16
}

/// Evaluates `left IN candidate` for one candidate value tuple under SQL 3VL.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RowMatch {
  True,
  False,
  Unknown,
}

#[inline]
pub(super) fn tuple_match_3vl(left: &[OwnedDatum], candidate: &[OwnedDatum]) -> RowMatch {
  let mut has_null = false;
  for (l, r) in left.iter().zip(candidate.iter()) {
    if l.is_null() || r.is_null() {
      has_null = true;
      continue;
    }
    if cmp_datum(l, r) != Ordering::Equal {
      return RowMatch::False;
    }
  }
  if has_null {
    RowMatch::Unknown
  } else {
    RowMatch::True
  }
}

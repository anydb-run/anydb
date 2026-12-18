//! PostgreSQL JSONB containment (`@>`) over validated containers.

use core::cmp::Ordering;

use ihash::{HashSet, HashSetExt};
use itoa::Buffer;

use super::{
  KIND_ARRAY, KIND_OBJECT, KIND_SCALAR, TAG_CONTAINER, TAG_INT64, TAG_NULL, TAG_NUMBER, TAG_STRING,
  cmp_key_bytes,
  num_cmp::cmp_decimal_text,
  order::{numeric_token, val_to_numeric},
  reader::{JsonbContainer, JsonbValRef},
  validate::MAX_JSON_DEPTH,
};

impl JsonbContainer<'_> {
  /// Tests `self @> needle` for two validated containers.
  pub(super) fn contains_at(&self, needle: Self, depth: usize) -> bool {
    if depth > MAX_JSON_DEPTH {
      return false;
    }
    let (l_kind, l_cnt) = self.header();
    let (r_kind, r_cnt) = needle.header();
    match (l_kind, r_kind) {
      (KIND_OBJECT, KIND_OBJECT) => {
        // Both sides are key-sorted, so one merge pass replaces `R` binary
        // searches.
        let mut l_idx = 0_usize;
        for r_idx in 0..r_cnt {
          let Some((r_key, r_val)) = needle.object_pair(r_idx) else {
            return false;
          };
          let mut found = false;
          while l_idx < l_cnt {
            let Some((l_key, l_val)) = self.object_pair(l_idx) else {
              return false;
            };
            match cmp_key_bytes(l_key.as_bytes(), r_key.as_bytes()) {
              Ordering::Less => l_idx += 1,
              Ordering::Equal => {
                if !val_contains(l_val, r_val, depth) {
                  return false;
                }
                l_idx += 1;
                found = true;
                break;
              }
              Ordering::Greater => break,
            }
          }
          if !found {
            return false;
          }
        }
        true
      }
      (KIND_ARRAY, KIND_ARRAY) => {
        if l_cnt.saturating_mul(r_cnt) > 256 {
          return self.array_contains_indexed(l_cnt, needle, r_cnt, depth);
        }
        for r_idx in 0..r_cnt {
          let Some(r_item) = needle.entry(r_idx) else {
            return false;
          };
          let mut found = false;
          for l_idx in 0..l_cnt {
            if let Some(l_item) = self.entry(l_idx)
              && val_contains(l_item, r_item, depth)
            {
              found = true;
              break;
            }
          }
          if !found {
            return false;
          }
        }
        true
      }
      (KIND_ARRAY, KIND_SCALAR) => {
        let Some(r_val) = needle.scalar_val() else {
          return false;
        };
        for l_idx in 0..l_cnt {
          if let Some(l_item) = self.entry(l_idx)
            && val_contains(l_item, r_val, depth)
          {
            return true;
          }
        }
        false
      }
      (KIND_SCALAR, KIND_SCALAR) => match (self.scalar_val(), needle.scalar_val()) {
        (Some(l), Some(r)) => val_contains(l, r, depth),
        _ => false,
      },
      _ => false,
    }
  }

  /// Indexes left scalars by canonical key so large array `@>` stays `O(N + M)`.
  fn array_contains_indexed(&self, l_cnt: usize, needle: Self, r_cnt: usize, depth: usize) -> bool {
    let mut scalar_set: HashSet<Vec<u8>> = HashSet::with_capacity(l_cnt);
    let (mut container_li, mut probe) = (Vec::new(), Vec::new());
    for l_item in (0..l_cnt).filter_map(|l_idx| self.entry(l_idx)) {
      if l_item.tag == TAG_CONTAINER {
        container_li.push(l_item);
        continue;
      }
      probe.clear();
      l_item.write_canonical_json(&mut probe);
      scalar_set.insert(probe.clone());
    }
    (0..r_cnt).all(|r_idx| {
      let Some(r_item) = needle.entry(r_idx) else {
        return false;
      };
      if r_item.tag == TAG_CONTAINER {
        let hit = |&l_item| val_contains(l_item, r_item, depth);
        return container_li.iter().any(hit);
      }
      probe.clear();
      r_item.write_canonical_json(&mut probe);
      scalar_set.contains(&probe)
    })
  }
}

fn val_contains(outer: JsonbValRef<'_>, inner: JsonbValRef<'_>, depth: usize) -> bool {
  if depth > MAX_JSON_DEPTH {
    return false;
  }
  if outer.tag == TAG_CONTAINER && inner.tag == TAG_CONTAINER {
    if let (Some(lc), Some(rc)) = (outer.as_container(), inner.as_container()) {
      return lc.contains_at(rc, depth + 1);
    }
    return false;
  }
  match (outer.tag, inner.tag) {
    (TAG_NULL, TAG_NULL)
    | (super::TAG_FALSE, super::TAG_FALSE)
    | (super::TAG_TRUE, super::TAG_TRUE) => true,
    (TAG_STRING, TAG_STRING) => outer.data == inner.data,
    (TAG_INT64, TAG_INT64) => outer.data == inner.data,
    (TAG_INT64 | TAG_NUMBER, TAG_INT64 | TAG_NUMBER) => {
      match (val_to_numeric(outer), val_to_numeric(inner)) {
        (Some(l), Some(r)) => l == r,
        // A number outside the `SqlDecimal` range still has an exact decimal
        // token, so compare the rendered forms instead of reporting a miss.
        _ => {
          let (mut l_buf, mut r_buf) = (Buffer::new(), Buffer::new());
          let (Some(l), Some(r)) = (
            numeric_token(outer, &mut l_buf),
            numeric_token(inner, &mut r_buf),
          ) else {
            return false;
          };
          cmp_decimal_text(l, r) == Ordering::Equal
        }
      }
    }
    _ => false,
  }
}

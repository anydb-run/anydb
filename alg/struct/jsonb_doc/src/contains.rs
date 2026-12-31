//! JSONB containment (`@>`) over validated containers.

use core::{
  cmp::Ordering,
  hash::{BuildHasher, Hasher},
};

use hashbrown::HashTable;
use ihash::{
  IBuildHasher,
  seed::{hash64, hasher as seeded_hasher},
};
use itoa::Buffer;

use crate::{
  KIND_ARRAY, KIND_OBJECT, KIND_SCALAR, TAG_CONTAINER, TAG_FALSE, TAG_INT64, TAG_NULL, TAG_NUMBER,
  TAG_STRING, TAG_TRUE, cmp_key_bytes,
  num_cmp::{cmp_decimal_text, write_canonical_decimal_text},
  order::numeric_token,
  reader::{JsonbContainer, JsonbValRef},
};

impl JsonbContainer<'_> {
  /// Tests `self @> needle` for two validated containers.
  pub(super) fn contains_at(&self, needle: Self, depth: usize, max_depth: usize) -> bool {
    if depth > max_depth {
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
                if !val_contains(l_val, r_val, depth, max_depth) {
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
          return self.array_contains_indexed(l_cnt, needle, r_cnt, depth, max_depth);
        }
        for r_idx in 0..r_cnt {
          let Some(r_item) = needle.entry(r_idx) else {
            return false;
          };
          let mut found = false;
          for l_idx in 0..l_cnt {
            if let Some(l_item) = self.entry(l_idx)
              && val_contains(l_item, r_item, depth, max_depth)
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
            && val_contains(l_item, r_val, depth, max_depth)
          {
            return true;
          }
        }
        false
      }
      (KIND_SCALAR, KIND_SCALAR) => match (self.scalar_val(), needle.scalar_val()) {
        (Some(l), Some(r)) => val_contains(l, r, depth, max_depth),
        _ => false,
      },
      _ => false,
    }
  }

  /// Indexes left scalars and structural container signatures with a per-call
  /// randomized hash seed so large array `@>` avoids quadratic scans and hash
  /// collision attacks.
  fn array_contains_indexed(
    &self,
    l_cnt: usize,
    needle: Self,
    r_cnt: usize,
    depth: usize,
    max_depth: usize,
  ) -> bool {
    let seed = IBuildHasher::new().hash_one((l_cnt, r_cnt, depth));
    let mut has_null = false;
    let mut has_false = false;
    let mut has_true = false;
    let mut str_tbl: HashTable<&[u8]> = HashTable::new();
    let mut num_arena: Vec<u8> = Vec::new();
    let mut num_tbl: HashTable<(usize, usize)> = HashTable::new();
    let mut object_li: Vec<(usize, Self)> = Vec::new();
    let mut obj_buckets: HashTable<(u64, Vec<usize>)> = HashTable::new();
    let mut array_li: Vec<Self> = Vec::new();
    let mut arr_buckets: HashTable<(u64, Vec<usize>)> = HashTable::new();
    let mut num_buf = Vec::new();

    for l_item in (0..l_cnt).filter_map(|l_idx| self.entry(l_idx)) {
      match l_item.tag {
        TAG_NULL => has_null = true,
        TAG_FALSE => has_false = true,
        TAG_TRUE => has_true = true,
        TAG_STRING => {
          let h = hash64(l_item.data, seed);
          if str_tbl.find(h, |&stored| stored == l_item.data).is_none() {
            str_tbl.insert_unique(h, l_item.data, |&stored| hash64(stored, seed));
          }
        }
        TAG_INT64 | TAG_NUMBER => {
          let start = num_arena.len();
          if !write_canonical_number(l_item, &mut num_arena) {
            return false;
          }
          let key = &num_arena[start..];
          let h = hash64(key, seed);
          let exists = num_tbl
            .find(h, |&(off, len)| &num_arena[off..off + len] == key)
            .is_some();
          if exists {
            num_arena.truncate(start);
          } else {
            let key_len = key.len();
            num_tbl.insert_unique(h, (start, key_len), |&(off, len)| {
              hash64(&num_arena[off..off + len], seed)
            });
          }
        }
        TAG_CONTAINER => {
          let Some(c) = l_item.as_container() else {
            continue;
          };
          match c.header() {
            (KIND_OBJECT, obj_cnt) => {
              let obj_idx = object_li.len();
              object_li.push((obj_cnt, c));
              for k_idx in 0..obj_cnt {
                if let Some((key, val)) = c.object_pair(k_idx)
                  && let Some(sig) = pair_signature(seed, key.as_bytes(), val, &mut num_buf)
                {
                  push_bucket(&mut obj_buckets, sig, obj_idx);
                }
              }
            }
            (KIND_ARRAY, arr_cnt) => {
              let arr_idx = array_li.len();
              array_li.push(c);
              for e_idx in 0..arr_cnt {
                if let Some(elem) = c.entry(e_idx)
                  && let Some(sig) = pair_signature(seed, &[], elem, &mut num_buf)
                {
                  push_bucket(&mut arr_buckets, sig, arr_idx);
                }
              }
            }
            _ => {}
          }
        }
        _ => {}
      }
    }

    (0..r_cnt).all(|r_idx| {
      let Some(r_item) = needle.entry(r_idx) else {
        return false;
      };
      match r_item.tag {
        TAG_NULL => has_null,
        TAG_FALSE => has_false,
        TAG_TRUE => has_true,
        TAG_STRING => {
          let h = hash64(r_item.data, seed);
          str_tbl.find(h, |&stored| stored == r_item.data).is_some()
        }
        TAG_INT64 | TAG_NUMBER => {
          num_buf.clear();
          if !write_canonical_number(r_item, &mut num_buf) {
            return false;
          }
          let h = hash64(&num_buf, seed);
          num_tbl
            .find(h, |&(off, len)| {
              &num_arena[off..off + len] == num_buf.as_slice()
            })
            .is_some()
        }
        TAG_CONTAINER => {
          let Some(rc) = r_item.as_container() else {
            return false;
          };
          match rc.header() {
            (KIND_OBJECT, r_obj_cnt) => {
              if r_obj_cnt == 0 {
                return !object_li.is_empty();
              }
              let mut best: Option<&[usize]> = None;
              for k_idx in 0..r_obj_cnt {
                let Some((rk, rv)) = rc.object_pair(k_idx) else {
                  return false;
                };
                let Some(sig) = pair_signature(seed, rk.as_bytes(), rv, &mut num_buf) else {
                  return false;
                };
                let Some((_, bucket)) = obj_buckets.find(sig, |&(s, _)| s == sig) else {
                  return false;
                };
                if best.is_none_or(|cur| bucket.len() < cur.len()) {
                  best = Some(bucket.as_slice());
                }
              }
              let Some(candidates) = best else {
                return false;
              };
              candidates.iter().any(|&obj_idx| {
                let (l_obj_cnt, lc) = object_li[obj_idx];
                l_obj_cnt >= r_obj_cnt && lc.contains_at(rc, depth + 1, max_depth)
              })
            }
            (KIND_ARRAY, r_arr_cnt) => {
              if r_arr_cnt == 0 {
                return !array_li.is_empty();
              }
              let mut best: Option<&[usize]> = None;
              for e_idx in 0..r_arr_cnt {
                let Some(elem) = rc.entry(e_idx) else {
                  return false;
                };
                let Some(sig) = pair_signature(seed, &[], elem, &mut num_buf) else {
                  return false;
                };
                let Some((_, bucket)) = arr_buckets.find(sig, |&(s, _)| s == sig) else {
                  return false;
                };
                if best.is_none_or(|cur| bucket.len() < cur.len()) {
                  best = Some(bucket.as_slice());
                }
              }
              let Some(candidates) = best else {
                return false;
              };
              candidates
                .iter()
                .any(|&arr_idx| array_li[arr_idx].contains_at(rc, depth + 1, max_depth))
            }
            _ => false,
          }
        }
        _ => false,
      }
    })
  }
}

fn push_bucket(table: &mut HashTable<(u64, Vec<usize>)>, sig: u64, idx: usize) {
  if let Some((_, list)) = table.find_mut(sig, |&(s, _)| s == sig) {
    if list.last().copied() != Some(idx) {
      list.push(idx);
    }
  } else {
    table.insert_unique(sig, (sig, vec![idx]), |&(s, _)| s);
  }
}

fn pair_signature(
  seed: u64,
  key: &[u8],
  val: JsonbValRef<'_>,
  num_buf: &mut Vec<u8>,
) -> Option<u64> {
  let mut hasher = seeded_hasher(seed);
  hasher.write_usize(key.len());
  hasher.write(key);
  match val.tag {
    TAG_NULL | TAG_FALSE | TAG_TRUE | TAG_CONTAINER => {
      hasher.write_u32(val.tag);
    }
    TAG_STRING => {
      hasher.write_u32(TAG_STRING);
      hasher.write(val.data);
    }
    TAG_INT64 | TAG_NUMBER => {
      num_buf.clear();
      if !write_canonical_number(val, num_buf) {
        return None;
      }
      hasher.write_u32(TAG_NUMBER);
      hasher.write(num_buf);
    }
    _ => return None,
  }
  Some(hasher.finish())
}

#[inline]
fn write_canonical_number(val: JsonbValRef<'_>, out: &mut Vec<u8>) -> bool {
  match val.tag {
    TAG_INT64 => {
      let Some(n) = val.as_i64() else {
        return false;
      };
      write_canonical_decimal_text(Buffer::new().format(n).as_bytes(), out);
      true
    }
    TAG_NUMBER => {
      write_canonical_decimal_text(val.data, out);
      true
    }
    _ => false,
  }
}

fn val_contains(
  outer: JsonbValRef<'_>,
  inner: JsonbValRef<'_>,
  depth: usize,
  max_depth: usize,
) -> bool {
  if depth > max_depth {
    return false;
  }
  if outer.tag == TAG_CONTAINER && inner.tag == TAG_CONTAINER {
    if let (Some(lc), Some(rc)) = (outer.as_container(), inner.as_container()) {
      return lc.contains_at(rc, depth + 1, max_depth);
    }
    return false;
  }
  match (outer.tag, inner.tag) {
    (TAG_NULL, TAG_NULL) | (TAG_FALSE, TAG_FALSE) | (TAG_TRUE, TAG_TRUE) => true,
    (TAG_STRING, TAG_STRING) => outer.data == inner.data,
    (TAG_INT64, TAG_INT64) => outer.data == inner.data,
    (TAG_INT64 | TAG_NUMBER, TAG_INT64 | TAG_NUMBER) => {
      let (mut l_buf, mut r_buf) = (Buffer::new(), Buffer::new());
      let (Some(l), Some(r)) = (
        numeric_token(outer, &mut l_buf),
        numeric_token(inner, &mut r_buf),
      ) else {
        return false;
      };
      cmp_decimal_text(l, r) == Ordering::Equal
    }
    _ => false,
  }
}

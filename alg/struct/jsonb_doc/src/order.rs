//! JSONB structural total ordering without external decimal crate dependencies.

use core::cmp::Ordering;

use itoa::Buffer;

use crate::{
  JsonbKind, MAX_TRAVERSAL_DEPTH, TAG_INT64, TAG_NUMBER,
  num_cmp::cmp_decimal_text,
  reader::{JsonbContainer, JsonbRef, JsonbValRef},
};

impl PartialEq for JsonbRef<'_> {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl Eq for JsonbRef<'_> {}

impl PartialOrd for JsonbRef<'_> {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for JsonbRef<'_> {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    cmp_val(self.as_value(), other.as_value(), 0)
  }
}

impl PartialEq for JsonbContainer<'_> {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl Eq for JsonbContainer<'_> {}

impl PartialOrd for JsonbContainer<'_> {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for JsonbContainer<'_> {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    cmp_val(self.as_value(), other.as_value(), 0)
  }
}

impl PartialEq for JsonbValRef<'_> {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl Eq for JsonbValRef<'_> {}

impl PartialOrd for JsonbValRef<'_> {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for JsonbValRef<'_> {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    cmp_val(*self, *other, 0)
  }
}

#[inline]
fn val_type_rank(val: JsonbValRef<'_>, depth: usize) -> u8 {
  match val.kind() {
    // Only an empty array at the document root precedes scalars (PostgreSQL
    // rawScalar compatibility); nested empty arrays stay in the array rank.
    JsonbKind::Array if depth == 0 && val.as_container().is_some_and(|a| a.header().1 == 0) => 0,
    JsonbKind::Null => 1,
    JsonbKind::String => 2,
    JsonbKind::Number => 3,
    JsonbKind::Bool => 4,
    JsonbKind::Array => 5,
    JsonbKind::Object => 6,
  }
}

fn cmp_val(lhs: JsonbValRef<'_>, rhs: JsonbValRef<'_>, depth: usize) -> Ordering {
  if depth > MAX_TRAVERSAL_DEPTH {
    return Ordering::Equal;
  }
  let rank_ord = val_type_rank(lhs, depth).cmp(&val_type_rank(rhs, depth));
  if rank_ord != Ordering::Equal {
    return rank_ord;
  }
  match (lhs.kind(), rhs.kind()) {
    (JsonbKind::Null, JsonbKind::Null) => Ordering::Equal,
    (JsonbKind::String, JsonbKind::String) => lhs.data.cmp(rhs.data),
    (JsonbKind::Number, JsonbKind::Number) => {
      if lhs.tag == TAG_INT64 && rhs.tag == TAG_INT64 {
        lhs.as_i64().cmp(&rhs.as_i64())
      } else {
        let (mut l_buf, mut r_buf) = (Buffer::new(), Buffer::new());
        let (Some(l_tok), Some(r_tok)) = (
          numeric_token(lhs, &mut l_buf),
          numeric_token(rhs, &mut r_buf),
        ) else {
          return Ordering::Equal;
        };
        cmp_decimal_text(l_tok, r_tok)
      }
    }
    (JsonbKind::Bool, JsonbKind::Bool) => lhs.as_bool().cmp(&rhs.as_bool()),
    (JsonbKind::Array, JsonbKind::Array) => {
      let (Some(la), Some(ra)) = (lhs.as_container(), rhs.as_container()) else {
        return Ordering::Equal;
      };
      let (_, l_cnt) = la.header();
      let (_, r_cnt) = ra.header();
      let len_ord = l_cnt.cmp(&r_cnt);
      if len_ord != Ordering::Equal {
        return len_ord;
      }
      for idx in 0..l_cnt {
        let (Some(lv), Some(rv)) = (la.entry(idx), ra.entry(idx)) else {
          return Ordering::Equal;
        };
        let ord = cmp_val(lv, rv, depth + 1);
        if ord != Ordering::Equal {
          return ord;
        }
      }
      Ordering::Equal
    }
    (JsonbKind::Object, JsonbKind::Object) => {
      let (Some(lo), Some(ro)) = (lhs.as_container(), rhs.as_container()) else {
        return Ordering::Equal;
      };
      let (_, l_cnt) = lo.header();
      let (_, r_cnt) = ro.header();
      let len_ord = l_cnt.cmp(&r_cnt);
      if len_ord != Ordering::Equal {
        return len_ord;
      }
      for idx in 0..l_cnt {
        let (Some((lk, lv)), Some((rk, rv))) = (lo.object_pair(idx), ro.object_pair(idx)) else {
          return Ordering::Equal;
        };
        // Storage orders keys by (len, bytes), while structural comparison uses UTF-8 string order.
        let key_ord = lk.as_bytes().cmp(rk.as_bytes());
        if key_ord != Ordering::Equal {
          return key_ord;
        }
        let val_ord = cmp_val(lv, rv, depth + 1);
        if val_ord != Ordering::Equal {
          return val_ord;
        }
      }
      Ordering::Equal
    }
    _ => Ordering::Equal,
  }
}

/// Renders a JSON number value as its decimal token bytes.
pub(crate) fn numeric_token<'a>(val: JsonbValRef<'a>, buf: &'a mut Buffer) -> Option<&'a [u8]> {
  match val.tag {
    TAG_INT64 => Some(buf.format(val.as_i64()?).as_bytes()),
    TAG_NUMBER => Some(val.data),
    _ => None,
  }
}

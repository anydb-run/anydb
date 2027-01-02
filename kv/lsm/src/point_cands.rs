//! Stack-buffered candidate list for LSM point lookups.

use core::cmp::Reverse;

use anydb_kv_format::SstMeta;

const INLINE_CAND_CAP: usize = 16;

/// Point-lookup SST candidate buffer avoiding heap allocation up to 16 candidates.
pub(crate) enum PointCands<'a> {
  Inline {
    buf: [Option<&'a SstMeta>; INLINE_CAND_CAP],
    len: usize,
  },
  Heap(Vec<&'a SstMeta>),
}

impl<'a> PointCands<'a> {
  #[inline]
  pub(crate) fn new() -> Self {
    Self::Inline {
      buf: [None; INLINE_CAND_CAP],
      len: 0,
    }
  }

  #[inline]
  pub(crate) fn len(&self) -> usize {
    match self {
      Self::Inline { len, .. } => *len,
      Self::Heap(vec) => vec.len(),
    }
  }

  #[inline]
  pub(crate) fn get(&self, idx: usize) -> Option<&'a SstMeta> {
    match self {
      Self::Inline { buf, len } => (idx < *len).then(|| buf[idx]).flatten(),
      Self::Heap(vec) => vec.get(idx).copied(),
    }
  }

  #[inline]
  pub(crate) fn push(&mut self, meta: &'a SstMeta) {
    match self {
      Self::Inline { buf, len } if *len < INLINE_CAND_CAP => {
        buf[*len] = Some(meta);
        *len += 1;
      }
      Self::Inline { buf, len } => {
        let mut vec = Vec::with_capacity(*len + 4);
        vec.extend(buf[..*len].iter().flatten().copied());
        vec.push(meta);
        *self = Self::Heap(vec);
      }
      Self::Heap(vec) => vec.push(meta),
    }
  }

  pub(crate) fn sort_tail_desc_by_id(&mut self, base: usize) {
    match self {
      Self::Inline { buf, len } => {
        if base < *len {
          buf[base..*len].sort_by_key(|m| Reverse(m.map_or(0, |s| s.sst_id)));
        }
      }
      Self::Heap(vec) => {
        if base < vec.len() {
          vec[base..].sort_by_key(|a| Reverse(a.sst_id));
        }
      }
    }
  }
}

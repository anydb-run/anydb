//! Compact bitset tracking which slots a request has already attempted.

/// Inline up to 64 slots with zero heap allocation; spills to heap for larger pools.
#[derive(Clone, Debug)]
pub struct SlotSet(Repr);

#[derive(Clone, Debug)]
enum Repr {
  Inline(u64),
  Heap(Box<[u64]>),
}

impl SlotSet {
  /// Create an empty set sized for `len` slots.
  pub fn new(len: usize) -> Self {
    if len <= 64 {
      Self(Repr::Inline(0))
    } else {
      Self(Repr::Heap(vec![0; len.div_ceil(64)].into_boxed_slice()))
    }
  }

  /// Whether `slot` is marked.
  #[inline]
  pub fn has(&self, slot: usize) -> bool {
    match &self.0 {
      Repr::Inline(m) => slot < 64 && ((m >> slot) & 1 != 0),
      Repr::Heap(word_li) => word_li
        .get(slot >> 6)
        .is_some_and(|w| (w >> (slot & 63)) & 1 != 0),
    }
  }

  /// Mark `slot` as attempted.
  #[inline]
  pub fn set(&mut self, slot: usize) {
    match &mut self.0 {
      Repr::Inline(m) => {
        if slot < 64 {
          *m |= 1u64 << slot;
        }
      }
      Repr::Heap(word_li) => {
        if let Some(w) = word_li.get_mut(slot >> 6) {
          *w |= 1u64 << (slot & 63);
        }
      }
    }
  }

  /// Clear all marks for a fresh retry sweep.
  #[inline]
  pub fn clear(&mut self) {
    match &mut self.0 {
      Repr::Inline(m) => *m = 0,
      Repr::Heap(word_li) => word_li.fill(0),
    }
  }
}

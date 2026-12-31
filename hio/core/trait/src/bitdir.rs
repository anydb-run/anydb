//! Two-level 64-bit bitmap directory with an inline first word.
//!
//! A slot table or arena pool needs to find its lowest free index in one
//! `trailing_zeros` step without touching the heap on the common path. The
//! first 64 bits live inline, and a summary word names which of the following
//! bitmap words is non-empty, so the lowest index is:
//!
//! 1. the lowest bit of the inline word, or
//! 2. the lowest summary bit naming a non-empty overflow word, then that word's
//!    lowest bit.
//!
//! The first 4160 bits (indices `0..4160`) stay strictly O(1); later words
//! still work but the summary word cannot name them, so [`BitDir::lowest`]
//! falls back to a linear scan over that far tail. Neither the slab nor the
//! buffer pool reaches it in practice, and the fallback keeps the type correct
//! for any index.

use alloc::vec::Vec;

/// Overflow words the summary word can name, one bit each.
const DIRECT_OVERFLOW_WORD_CNT: usize = u64::BITS as usize;

/// Bits covered by the inline word and the summary-named overflow words.
const DIRECT_BIT_CNT: usize = (1 + DIRECT_OVERFLOW_WORD_CNT) * u64::BITS as usize;

/// Sparse two-level bitmap whose lowest set bit is found in constant time.
#[derive(Debug, Clone, Default)]
pub struct BitDir {
  /// Bits `0..64`, kept inline so the common lookup never dereferences.
  word0: u64,
  /// Bit `j` names `overflow_li[j]`; a set bit implies that the word exists and
  /// is non-zero, which lets [`Self::lowest_cold`] index it unchecked.
  ///
  /// `lowest` inspects `word0` directly, so naming the inline word in the
  /// summary would only add a second read-modify-write to every hot set and
  /// clear, with no reader to serve.
  summary: u64,
  /// Words covering bits `64..`, indexed from zero.
  overflow_li: Vec<u64>,
}

impl PartialEq for BitDir {
  /// Compares set membership, ignoring zero words kept past the highest set
  /// bit by the O(1) [`Self::clear`] path.
  fn eq(&self, other: &Self) -> bool {
    if self.word0 != other.word0 || self.summary != other.summary {
      return false;
    }
    let (mine, theirs) = if self.overflow_li.len() <= other.overflow_li.len() {
      (&self.overflow_li, &other.overflow_li)
    } else {
      (&other.overflow_li, &self.overflow_li)
    };
    mine.as_slice() == &theirs[..mine.len()] && theirs[mine.len()..].iter().all(|word| *word == 0)
  }
}

impl Eq for BitDir {}

impl BitDir {
  /// Creates an empty directory that allocates nothing.
  #[inline]
  pub const fn new() -> Self {
    Self {
      word0: 0,
      summary: 0,
      overflow_li: Vec::new(),
    }
  }

  /// Sets bit `idx`.
  ///
  /// The inline word covers the common case in a handful of instructions; the
  /// overflow bookkeeping sits in a cold helper so callers that inline `set`
  /// keep a small hot body.
  #[inline]
  pub fn set(&mut self, idx: usize) {
    if idx < u64::BITS as usize {
      self.word0 |= 1u64 << idx;
      return;
    }
    self.set_cold(idx);
  }

  /// Overflow path of [`Self::set`].
  #[cold]
  #[inline(never)]
  fn set_cold(&mut self, idx: usize) {
    let word_idx = idx / u64::BITS as usize - 1;
    if word_idx >= self.overflow_li.len() {
      self.overflow_li.resize(word_idx + 1, 0);
    }
    self.overflow_li[word_idx] |= 1u64 << (idx % u64::BITS as usize);
    self.mark_summary(word_idx);
  }

  /// Clears bit `idx`.
  #[inline]
  pub fn clear(&mut self, idx: usize) {
    if idx < u64::BITS as usize {
      self.word0 &= !(1u64 << idx);
      return;
    }
    self.clear_cold(idx);
  }

  /// Overflow path of [`Self::clear`].
  #[cold]
  #[inline(never)]
  fn clear_cold(&mut self, idx: usize) {
    let word_idx = idx / u64::BITS as usize - 1;
    let Some(word) = self.overflow_li.get_mut(word_idx) else {
      return;
    };
    *word &= !(1u64 << (idx % u64::BITS as usize));
    if *word == 0 {
      self.clear_summary(word_idx);
    }
  }

  /// Returns whether bit `idx` is set.
  #[inline]
  pub fn contains(&self, idx: usize) -> bool {
    if idx < u64::BITS as usize {
      self.word0 & (1u64 << idx) != 0
    } else {
      self
        .overflow_li
        .get(idx / u64::BITS as usize - 1)
        .is_some_and(|word| word & (1u64 << (idx % u64::BITS as usize)) != 0)
    }
  }

  /// Returns the lowest set bit.
  ///
  /// A non-empty inline word is the whole hot path; the summary and the linear
  /// far-tail scan sit in a cold helper so callers that inline `lowest` keep a
  /// small hot body.
  #[inline]
  pub fn lowest(&self) -> Option<usize> {
    if self.word0 != 0 {
      return Some(self.word0.trailing_zeros() as usize);
    }
    self.lowest_cold()
  }

  /// Overflow path of [`Self::lowest`].
  #[cold]
  #[inline(never)]
  fn lowest_cold(&self) -> Option<usize> {
    if let Some(word_idx) = self.summary_lowest() {
      let word = self.overflow_li[word_idx];
      return Some((word_idx + 1) * u64::BITS as usize + word.trailing_zeros() as usize);
    }
    self
      .overflow_li
      .iter()
      .enumerate()
      .skip(DIRECT_OVERFLOW_WORD_CNT)
      .find(|(_, word)| **word != 0)
      .map(|(word_idx, word)| (word_idx + 1) * u64::BITS as usize + word.trailing_zeros() as usize)
  }

  /// Returns whether no bit is set.
  #[inline]
  pub fn is_empty(&self) -> bool {
    if self.word0 != 0 || self.summary != 0 {
      return false;
    }
    self.overflow_li.len() <= DIRECT_OVERFLOW_WORD_CNT || self.lowest_cold().is_none()
  }

  /// Number of set bits.
  #[inline]
  pub fn count(&self) -> usize {
    self.word0.count_ones() as usize
      + self
        .overflow_li
        .iter()
        .map(|word| word.count_ones() as usize)
        .sum::<usize>()
  }

  /// Clears every bit and releases the overflow words.
  #[inline]
  fn clear_all(&mut self) {
    self.word0 = 0;
    self.summary = 0;
    self.overflow_li.clear();
  }

  /// Clears bit `start` and every higher bit.
  ///
  /// Used when a directory shrinks with its slot array. The overflow words from
  /// the affected index on are dropped, so the directory does not keep a stale
  /// high-water allocation.
  pub fn clear_from(&mut self, start: usize) {
    if start == 0 {
      self.clear_all();
      return;
    }
    let word_idx = start / u64::BITS as usize;
    let bit = start % u64::BITS as usize;
    if word_idx == 0 {
      // `start > 0`, so `bit` is in `1..64` and the shift is well defined.
      // Every overflow bit is at index 64 or above, hence at or past `start`.
      self.word0 &= (1u64 << bit) - 1;
      self.overflow_li.clear();
    } else {
      let overflow_idx = word_idx - 1;
      if bit == 0 {
        self.overflow_li.truncate(overflow_idx);
      } else {
        if let Some(word) = self.overflow_li.get_mut(overflow_idx) {
          *word &= (1u64 << bit) - 1;
        }
        self.overflow_li.truncate(overflow_idx + 1);
      }
    }
    self.refresh_summary();
  }

  /// Number of `u64` words the directory currently tracks.
  #[inline]
  pub fn word_cnt(&self) -> usize {
    1 + self.overflow_li.len()
  }

  /// Sets the summary bit that names non-empty overflow word `word_idx`.
  #[inline]
  fn mark_summary(&mut self, word_idx: usize) {
    if word_idx < DIRECT_OVERFLOW_WORD_CNT {
      self.summary |= 1u64 << word_idx;
    }
  }

  /// Clears the summary bit that names overflow word `word_idx`.
  #[inline]
  fn clear_summary(&mut self, word_idx: usize) {
    if word_idx < DIRECT_OVERFLOW_WORD_CNT {
      self.summary &= !(1u64 << word_idx);
    }
  }

  /// Lowest overflow word named by the summary word.
  #[inline]
  fn summary_lowest(&self) -> Option<usize> {
    (self.summary != 0).then(|| self.summary.trailing_zeros() as usize)
  }

  /// Rebuilds the summary from the overflow words after a bulk clear.
  fn refresh_summary(&mut self) {
    let mut summary = 0_u64;
    for (word_idx, word) in self
      .overflow_li
      .iter()
      .enumerate()
      .take(DIRECT_OVERFLOW_WORD_CNT)
    {
      if *word != 0 {
        summary |= 1u64 << word_idx;
      }
    }
    self.summary = summary;
    while self.overflow_li.last().is_some_and(|word| *word == 0) {
      self.overflow_li.pop();
    }
  }
}

const _: () = assert!(DIRECT_BIT_CNT == 65 * 64);

//! Cache-friendly flat-array loser tree for stable k-way merging.
//!
//! Cuts per-element comparisons from `2 * ceil(log2(k))` (binary heap) down to
//! `ceil(log2(k))` while breaking ties deterministically by stream index (lower
//! stream index wins), matching LSM layer precedence and stable SQL merges.

#![no_std]

extern crate alloc;

use alloc::{vec, vec::Vec};
use core::{cmp::Ordering, mem};

/// Sentinel index representing an exhausted stream.
const EMPTY: usize = usize::MAX;

/// Flat tournament loser tree maintaining the minimum element across `k` streams.
#[derive(Debug, Clone)]
pub struct LoserTree<T, F> {
  /// Internal loser array of length `leaf_base`; `tree[0]` holds the current winner index.
  tree: Vec<usize>,
  /// Head element of each stream (`None` when exhausted).
  item_li: Vec<Option<T>>,
  /// Power-of-two leaf base `>= item_li.len()`.
  leaf_base: usize,
  /// Ordering comparator.
  cmp: F,
}

impl<T: Ord> LoserTree<T, fn(&T, &T) -> Ordering> {
  /// Builds a min-ordering loser tree using `Ord::cmp`.
  pub fn with_ord(item_li: Vec<Option<T>>) -> Self {
    Self::new(item_li, T::cmp)
  }
}

impl<T, F> LoserTree<T, F>
where
  F: FnMut(&T, &T) -> Ordering,
{
  /// Builds a loser tree over `item_li` using custom comparator `cmp`.
  ///
  /// When two streams yield equal items, the smaller stream index wins.
  pub fn new(item_li: Vec<Option<T>>, cmp: F) -> Self {
    let k = item_li.len();
    let leaf_base = k.next_power_of_two().max(1);
    let mut tree = Self {
      tree: vec![EMPTY; leaf_base],
      item_li,
      leaf_base,
      cmp,
    };
    if k == 0 {
      return tree;
    }
    if k == 1 {
      tree.tree[0] = if tree.item_li[0].is_some() { 0 } else { EMPTY };
      return tree;
    }
    // Textbook O(k) bottom-up tournament build storing each internal loser
    // in `tree[node]` and propagating the overall winner into `tree[0]`.
    let mut win = vec![EMPTY; leaf_base];
    for node in (1..leaf_base).rev() {
      let left_idx = node * 2;
      let right_idx = left_idx + 1;
      let a = if left_idx >= leaf_base {
        let s = left_idx - leaf_base;
        if s < k && tree.item_li[s].is_some() {
          s
        } else {
          EMPTY
        }
      } else {
        win[left_idx]
      };
      let b = if right_idx >= leaf_base {
        let s = right_idx - leaf_base;
        if s < k && tree.item_li[s].is_some() {
          s
        } else {
          EMPTY
        }
      } else {
        win[right_idx]
      };
      if tree.loses_to(a, b) {
        tree.tree[node] = a;
        win[node] = b;
      } else {
        tree.tree[node] = b;
        win[node] = a;
      }
    }
    tree.tree[0] = win[1];
    tree
  }

  /// Returns the number of configured streams (including exhausted ones).
  #[inline]
  pub fn stream_len(&self) -> usize {
    self.item_li.len()
  }

  /// Returns `true` when all streams are exhausted.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.tree[0] == EMPTY
  }

  /// Borrows the current winning `(stream_idx, &item)`, or `None` when empty.
  #[inline]
  pub fn peek_winner(&self) -> Option<(usize, &T)> {
    let winner = self.tree[0];
    if winner == EMPTY {
      return None;
    }
    self.item_li[winner].as_ref().map(|item| (winner, item))
  }

  /// Takes the current winner and immediately refills its stream with `next`.
  ///
  /// Executes at most `ceil(log2(k))` comparisons to select the next winner.
  #[inline]
  pub fn replace_winner(&mut self, next: Option<T>) -> Option<(usize, T)> {
    let winner = self.tree[0];
    if winner == EMPTY {
      return None;
    }
    let old = mem::replace(&mut self.item_li[winner], next)?;
    if self.item_li.len() == 1 {
      self.tree[0] = if self.item_li[0].is_some() { 0 } else { EMPTY };
    } else {
      self.replay(winner);
    }
    Some((winner, old))
  }

  /// Pops the current winner without refilling its stream.
  #[inline]
  pub fn pop_winner(&mut self) -> Option<(usize, T)> {
    self.replace_winner(None)
  }

  /// Returns `true` if stream `a` loses to stream `b` (i.e., `b` is strictly better).
  #[inline(always)]
  fn loses_to(&mut self, a: usize, b: usize) -> bool {
    if a == EMPTY {
      return true;
    }
    if b == EMPTY {
      return false;
    }
    match (self.item_li[a].as_ref(), self.item_li[b].as_ref()) {
      (None, _) => true,
      (Some(_), None) => false,
      (Some(va), Some(vb)) => match (self.cmp)(va, vb) {
        Ordering::Greater => true,
        Ordering::Less => false,
        Ordering::Equal => a > b,
      },
    }
  }

  #[inline]
  fn replay(&mut self, mut winner: usize) {
    let mut node = (winner + self.leaf_base) >> 1;
    while node > 0 {
      let challenger = self.tree[node];
      if self.loses_to(winner, challenger) {
        self.tree[node] = winner;
        winner = challenger;
      }
      node >>= 1;
    }
    self.tree[0] = if winner != EMPTY && self.item_li[winner].is_some() {
      winner
    } else {
      EMPTY
    };
  }
}

//! Zero-overhead no-op cache implementation.

use std::{borrow::Borrow, hash::Hash};

use crate::SizeLru;

/// No-op cache useful as a baseline or to disable caching behind a generic type.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoCache;

impl NoCache {
  /// Creates a no-op cache.
  #[inline]
  pub const fn new() -> Self {
    Self
  }

  /// Always returns zero.
  #[inline]
  pub const fn size(&self) -> usize {
    0
  }

  /// Always returns zero.
  #[inline]
  pub const fn max(&self) -> usize {
    0
  }

  /// No-op for the baseline cache.
  #[inline]
  pub fn set_max(&mut self, _: usize) {}

  /// Always returns zero.
  #[inline]
  pub const fn len(&self) -> usize {
    0
  }

  /// Always returns `true`.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    true
  }
}

impl<K, V> SizeLru<K, V> for NoCache {
  #[inline]
  fn get<Q>(&mut self, _: &Q) -> Option<&V>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    None
  }

  #[inline]
  fn peek<Q>(&self, _: &Q) -> Option<&V>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    None
  }

  #[inline(always)]
  fn set(&mut self, _: K, _: V, _: u32) {}

  #[inline(always)]
  fn rm<Q>(&mut self, _: &Q)
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
  }

  #[inline(always)]
  fn size(&self) -> usize {
    0
  }

  #[inline(always)]
  fn max(&self) -> usize {
    0
  }

  #[inline(always)]
  fn set_max(&mut self, _: usize) {}

  #[inline(always)]
  fn len(&self) -> usize {
    0
  }

  #[inline(always)]
  fn is_empty(&self) -> bool {
    true
  }
}

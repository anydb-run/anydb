//! Stack-first zero-allocation dedup table and indentation level stack (small cases never touch heap memory, overflowing smoothly past the limit).

use std::borrow::Cow;

use ihash::{HashSet, HashSetExt};

use crate::{
  MAX_DEPTH, SyntaxError,
  error::{ERR_DEPTH, ERR_EXTRA, ERR_INDENT, ERR_PARTIAL},
};

const SMALL_KEY_CAP: usize = 8;

/// Indentation depth counter: shared by `parse`, `tree` and `serde_nt`, blocking overly deep nesting to prevent stack overflow
#[derive(Clone, Copy, Debug, Default)]
pub struct IndentState {
  depth_n: u16,
}

impl IndentState {
  #[inline]
  pub const fn new() -> Self {
    Self { depth_n: 0 }
  }

  /// Whether we are still at the top level (no indented block entered yet)
  #[inline]
  pub(crate) const fn is_empty(&self) -> bool {
    self.depth_n == 0
  }

  /// Push a nesting level; when `MAX_DEPTH` is reached, return a depth-exceeded error
  #[inline]
  pub fn enter(&mut self, line_no: u32) -> crate::Result<()> {
    if self.depth_n as usize >= MAX_DEPTH {
      return Err(SyntaxError::line(line_no, ERR_DEPTH));
    }
    self.depth_n += 1;
    Ok(())
  }

  #[inline]
  pub fn leave(&mut self) {
    self.depth_n -= 1;
  }
}

/// Same criterion as the official `indentation_error`: only a step back relative to the previous data line (`prev > tok`) is
/// a partial dedent; everything else (including an unexpected deeper indent) is `invalid indentation.`
#[inline]
pub fn err_prev(line_no: u32, tok_depth: u32, prev_depth: Option<u32>) -> SyntaxError {
  if prev_depth.is_some_and(|prev| prev > tok_depth) {
    SyntaxError::line(line_no, ERR_PARTIAL)
  } else {
    SyntaxError::line(line_no, ERR_INDENT)
  }
}

/// Error for extra content at the end of a line (always an error, no success branch)
#[inline]
pub fn check_trailing(line_no: u32, tok_depth: u32, prev_depth: Option<u32>) -> SyntaxError {
  if tok_depth > 0 && prev_depth.is_some_and(|prev| prev > tok_depth) {
    SyntaxError::line(line_no, ERR_PARTIAL)
  } else {
    SyntaxError::line(line_no, ERR_EXTRA)
  }
}

/// Object pool that reuses the large-dict `HashSet` (zero allocation initially)
#[derive(Default)]
pub struct SeenPool<'a> {
  pool_li: Vec<HashSet<&'a str>>,
}

impl<'a> SeenPool<'a> {
  #[inline]
  pub const fn new() -> Self {
    Self {
      pool_li: Vec::new(),
    }
  }

  #[inline]
  pub fn recycle(&mut self, seen: Seen<'a>) {
    if let Some(set) = seen.set {
      self.pool_li.push(set);
    }
  }

  fn alloc_set(&mut self) -> HashSet<&'a str> {
    match self.pool_li.pop() {
      Some(mut set) => {
        set.clear();
        set
      }
      None => HashSet::with_capacity(16),
    }
  }
}

/// Single-level dict key deduplicator: <= 8 single-line keys use linear comparison over stack registers, no hashing and no heap allocation;
/// borrowed keys spill into a 16B-slot `HashSet<&'a str>`, and merged multiline keys lazily allocate `owned_set` on demand
pub struct Seen<'a> {
  inline_li: [&'a str; SMALL_KEY_CAP],
  len: usize,
  set: Option<HashSet<&'a str>>,
  owned_set: Option<Box<HashSet<Box<str>>>>,
}

impl Default for Seen<'_> {
  fn default() -> Self {
    Self::new()
  }
}

impl<'a> Seen<'a> {
  #[inline]
  pub const fn new() -> Self {
    Self {
      inline_li: [""; SMALL_KEY_CAP],
      len: 0,
      set: None,
      owned_set: None,
    }
  }

  /// Insert a borrowed single-line key; return `false` if it already exists
  #[inline]
  pub fn insert_borrowed(&mut self, key: &'a str, pool: &mut SeenPool<'a>) -> bool {
    if let Some(oset) = &self.owned_set
      && oset.contains(key)
    {
      return false;
    }
    if let Some(set) = &mut self.set {
      return set.insert(key);
    }
    // SAFETY: `len <= SMALL_KEY_CAP == inline_li.len()`, so `..len` is in bounds
    let slice = unsafe { self.inline_li.get_unchecked(..self.len) };
    for &item in slice {
      if item == key {
        return false;
      }
    }
    if self.len < SMALL_KEY_CAP {
      // SAFETY: the branch already ensures `len < SMALL_KEY_CAP == inline_li.len()`
      unsafe { *self.inline_li.get_unchecked_mut(self.len) = key };
      self.len += 1;
      return true;
    }
    self.spill_and_insert_borrowed(key, pool)
  }

  #[cold]
  fn spill_and_insert_borrowed(&mut self, key: &'a str, pool: &mut SeenPool<'a>) -> bool {
    let mut set = pool.alloc_set();
    for &item in &self.inline_li {
      set.insert(item);
    }
    let ok = set.insert(key);
    self.set = Some(set);
    ok
  }

  #[inline]
  pub fn contains(&self, key: &str) -> bool {
    if let Some(oset) = &self.owned_set
      && oset.contains(key)
    {
      return true;
    }
    if let Some(set) = &self.set {
      return set.contains(key);
    }
    // SAFETY: `len <= SMALL_KEY_CAP == inline_li.len()`, so `..len` is in bounds
    let slice = unsafe { self.inline_li.get_unchecked(..self.len) };
    slice.contains(&key)
  }

  /// Insert a merged multiline key (possibly `Borrowed` or `Owned`); return `false` if it already exists
  pub fn insert_cow(&mut self, key: Cow<'a, str>, pool: &mut SeenPool<'a>) -> bool {
    match key {
      Cow::Borrowed(s) => self.insert_borrowed(s, pool),
      Cow::Owned(s) => {
        if self.contains(&s) {
          return false;
        }
        self
          .owned_set
          .get_or_insert_with(|| Box::new(HashSet::with_capacity(4)))
          .insert(s.into_boxed_str())
      }
    }
  }
}

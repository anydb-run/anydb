//! Bounded, lifetime-independent compiled regex cache backed by [`BoundedLru`].

use std::{
  borrow::Cow,
  cell::{Cell, RefCell},
  fmt,
};

use anydb_base::BoundedLru;
use fancy_regex::{Regex as FancyRegexRegex, RegexBuilder as FancyRegexBuilder};
use regex::{Error as RegexError, Regex as RegexRegex};
use smallvec::SmallVec;

use crate::error::{Error, Result};

/// Default bound on any [`RegexStore`], including session-shared stores.
const DEFAULT_REGEX_CAP: usize = 512;
/// Maximum entries retained in the per-thread regex cache.
const THREAD_REGEX_CACHE_CAP: usize = 64;
/// Backtracking step limit for the `fancy_regex` fallback engine.
const FANCY_BACKTRACK_LIMIT: usize = 1_000_000;

/// Compiled regular expression tiered between linear-time DFA (`regex`)
/// and backtracking (`fancy_regex`) engines.
#[derive(Debug, Clone)]
pub(crate) enum CompiledRegex {
  Fast(RegexRegex),
  Fancy(FancyRegexRegex),
}

/// One flag-mask variant of a cached pattern.
#[derive(Debug, Clone)]
struct RegexSlot {
  mask: u8,
  compiled: CompiledRegex,
}

/// Every flag-mask variant of one pattern.
type SlotVec = SmallVec<[RegexSlot; 2]>;

/// Lifetime-independent, bounded cache of compiled regular expressions shared
/// across rows.
///
/// Patterns are keyed by their source text so a lookup can borrow the caller's
/// `&str` with no allocation; each pattern keeps the flag masks it was
/// compiled under. Eviction is the O(1) least-recently-used policy of
/// [`BoundedLru`], replacing the previous sampled O(N) scan.
pub struct RegexStore {
  slots: BoundedLru<String, SlotVec>,
}

impl Clone for RegexStore {
  /// Copies the resident patterns into a fresh, independently bounded store.
  ///
  /// The host context derives `Clone`, so the cache must not share its
  /// `RefCell` state with the original instance.
  fn clone(&self) -> Self {
    let store = Self::with_capacity(self.slots.capacity());
    self.slots.for_each(|pattern, slot_li| {
      let _ = store.slots.insert(pattern.clone(), slot_li.clone());
    });
    store
  }
}

impl fmt::Debug for RegexStore {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("RegexStore")
      .field("pattern_cnt", &self.slots.len())
      .field("slot_cnt", &self.slot_cnt())
      .finish()
  }
}

impl Default for RegexStore {
  fn default() -> Self {
    Self::with_capacity(DEFAULT_REGEX_CAP)
  }
}

impl RegexStore {
  /// Builds a cache bounded to `cap` patterns with optional `hio` reclaim registration.
  pub(crate) fn with_capacity(cap: usize) -> Self {
    Self {
      slots: BoundedLru::with_capacity_clamped(cap),
    }
  }

  /// Builds a bounded cache registered for `hio` idle reclaim when inside a reactor.
  fn with_reclaim_capacity(cap: usize) -> Self {
    let slots = BoundedLru::with_reclaim(cap)
      .unwrap_or_else(|_| BoundedLru::with_capacity_clamped(cap));
    Self { slots }
  }

  /// Number of compiled `(pattern, mask)` slots retained.
  pub fn slot_cnt(&self) -> usize {
    let mut cnt = 0;
    self.slots.for_each(|_, slot_li| cnt += slot_li.len());
    cnt
  }

  /// Whether a reclaim pass could release at least one slot.
  pub fn needs_reclaim(&self) -> bool {
    self.slots.needs_reclaim()
  }

  /// Trims the cache to half its capacity, releasing the hash table once it
  /// becomes empty.
  pub fn reclaim(&mut self) {
    let _ = self.slots.reclaim();
  }

  /// Returns the compiled variant for `(pattern, mask)`, marking it recent in place.
  fn get(&self, pattern: &str, mask: u8) -> Option<CompiledRegex> {
    self
      .slots
      .with_mut(pattern, |slot_li| {
        slot_li
          .iter()
          .find(|slot| slot.mask == mask)
          .map(|slot| slot.compiled.clone())
      })
      .flatten()
  }

  /// Inserts one compiled expression in place when `pattern` already exists,
  /// evicting the least recently used pattern only when inserting a new key.
  fn insert(&self, pattern: &str, mask: u8, compiled: CompiledRegex) {
    let mut pending = Some(compiled);
    let updated = self
      .slots
      .with_mut(pattern, |slot_li| {
        if let Some(compiled) = pending.take() {
          if let Some(slot) = slot_li.iter_mut().find(|slot| slot.mask == mask) {
            slot.compiled = compiled;
          } else {
            slot_li.push(RegexSlot { mask, compiled });
          }
        }
      })
      .is_some();
    if !updated && let Some(compiled) = pending.take() {
      let mut slot_li = SlotVec::new();
      slot_li.push(RegexSlot { mask, compiled });
      let _ = self.slots.insert(pattern.to_owned(), slot_li);
    }
  }
}

/// `i`: case-insensitive matching.
const MASK_IGNORE_CASE: u8 = 1 << 0;
/// `m`: `^` and `$` match line boundaries.
const MASK_MULTILINE: u8 = 1 << 1;
/// `s`: `.` matches newlines.
const MASK_DOTALL: u8 = 1 << 2;
/// `x`: insignificant whitespace and comments.
const MASK_EXTENDED: u8 = 1 << 3;

/// Compresses the inline flags used for compilation into one bitmask.
fn regex_flag_mask(flag: &str) -> u8 {
  let mut mask = 0_u8;
  for byte in flag.bytes() {
    match byte {
      b'i' => mask |= MASK_IGNORE_CASE,
      b'm' => mask |= MASK_MULTILINE,
      b's' => mask |= MASK_DOTALL,
      b'x' => mask |= MASK_EXTENDED,
      _ => {}
    }
  }
  mask
}

/// Looks up or compiles one regular expression in a bounded cache.
pub(crate) fn with_regex_cache<R>(
  cache: &RefCell<RegexStore>,
  pattern: &str,
  flag: &str,
  f: impl FnOnce(&CompiledRegex) -> Result<R>,
) -> Result<R> {
  let mask = regex_flag_mask(flag);
  // A hit clones only the engine handle, which is reference counted and does
  // not allocate; the pattern and mask lists stay in the cache.
  if let Some(compiled) = cache.borrow().get(pattern, mask) {
    return f(&compiled);
  }
  let source = flagged_source(pattern, mask);
  let compiled = match RegexRegex::new(&source) {
    Ok(fast) => CompiledRegex::Fast(fast),
    // Only a syntax error may fall back to the backtracking engine; a pattern
    // rejected for size must stay rejected instead of becoming a ReDoS vector.
    Err(RegexError::Syntax(_)) => CompiledRegex::Fancy(
      FancyRegexBuilder::new(&source)
        .backtrack_limit(FANCY_BACKTRACK_LIMIT)
        .build()?,
    ),
    Err(error) => return Err(Error::Regex(Box::new(error))),
  };
  cache.borrow().insert(pattern, mask, compiled.clone());
  f(&compiled)
}

/// Looks up or compiles through the caller's store, or the thread cache.
pub(crate) fn with_store<R>(
  ext_regex: Option<&RefCell<RegexStore>>,
  pattern: &str,
  flag: &str,
  f: impl FnOnce(&CompiledRegex) -> Result<R>,
) -> Result<R> {
  if let Some(ext) = ext_regex {
    return with_regex_cache(ext, pattern, flag, f);
  }
  ensure_thread_reclaim();
  THREAD_REGEX_CACHE.with(|cache| with_regex_cache(cache, pattern, flag, f))
}

/// Ensures the thread-local cache's [`BoundedLru`] has registered its reclaim hook once.
///
/// Registration needs an entered `hio` context, so a call from outside the
/// reactor retries on the next evaluation instead of disabling reclaim.
fn ensure_thread_reclaim() {
  THREAD_REGEX_TRIED.with(|tried| {
    if tried.get() {
      return;
    }
    let registered = THREAD_REGEX_CACHE
      .with(|cache| cache.borrow_mut().slots.ensure_reclaim().unwrap_or(false));
    if registered {
      tried.set(true);
    }
  });
}

thread_local! {
  static THREAD_REGEX_CACHE: RefCell<RegexStore> =
    RefCell::new(RegexStore::with_reclaim_capacity(THREAD_REGEX_CACHE_CAP));
  static THREAD_REGEX_TRIED: Cell<bool> = const { Cell::new(false) };
}

/// Prepends the canonical inline flags selected by `mask` to a pattern.
///
/// The mask only carries `i`/`m`/`s`/`x`, so replacement-only flags such as
/// `g` never reach the pattern and repeated flags collapse automatically. An
/// empty mask borrows the pattern, so the common case copies nothing.
fn flagged_source<'a>(pattern: &'a str, mask: u8) -> Cow<'a, str> {
  if mask == 0 {
    return Cow::Borrowed(pattern);
  }
  let mut source = String::with_capacity(pattern.len() + 7);
  source.push_str("(?");
  for (bit, flag) in [
    (MASK_IGNORE_CASE, 'i'),
    (MASK_MULTILINE, 'm'),
    (MASK_DOTALL, 's'),
    (MASK_EXTENDED, 'x'),
  ] {
    if mask & bit != 0 {
      source.push(flag);
    }
  }
  source.push(')');
  source.push_str(pattern);
  Cow::Owned(source)
}

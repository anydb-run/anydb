//! Bounded, lifetime-independent compiled regex cache.

use std::{
  borrow::Cow,
  cell::{Cell, RefCell},
  rc::Rc,
};

use fancy_regex::{Regex as FancyRegexRegex, RegexBuilder as FancyRegexBuilder};
use hio::{ReclaimId, r#trait::ReclaimHook, try_register_reclaim};
use ihash::HashMap;
use regex::{Error as RegexError, Regex as RegexRegex};
use smallvec::SmallVec;

use crate::error::{Error, Result};

/// Default bound on any [`RegexStore`], including session-shared stores.
const DEFAULT_REGEX_CAP: usize = 512;
/// Maximum entries retained in the per-thread regex cache.
const THREAD_REGEX_CACHE_CAP: usize = 64;
/// Entries sampled when evicting one compiled regular expression.
const REGEX_EVICT_SAMPLE: usize = 8;
/// Backtracking step limit for the `fancy_regex` fallback engine.
const FANCY_BACKTRACK_LIMIT: usize = 1_000_000;

/// Compiled regular expression tiered between linear-time DFA (`regex`)
/// and backtracking (`fancy_regex`) engines.
#[derive(Debug, Clone)]
pub(crate) enum CompiledRegex {
  Fast(RegexRegex),
  Fancy(FancyRegexRegex),
}

/// One cached regular expression with its last-use stamp.
#[derive(Debug, Clone)]
struct RegexEntry {
  compiled: CompiledRegex,
  last: u64,
}

/// One flag-mask variant of a cached pattern.
#[derive(Debug, Clone)]
struct RegexSlot {
  mask: u8,
  entry: RegexEntry,
}

/// Lifetime-independent, bounded cache of compiled regular expressions shared
/// across rows.
///
/// Patterns are keyed by their source text so a lookup can borrow the caller's
/// `&str` with no allocation; each pattern keeps the flag masks it was
/// compiled under.
#[derive(Debug, Clone)]
pub struct RegexStore {
  entry_li: HashMap<String, SmallVec<[RegexSlot; 2]>>,
  cap: usize,
  /// Total compiled `(pattern, mask)` slots across every pattern.
  slot_cnt: usize,
  clock: u64,
  /// Rotating start of the sampled eviction window, so later entries are not
  /// pinned forever by an early insertion order.
  evict_cursor: usize,
}

impl Default for RegexStore {
  fn default() -> Self {
    Self::with_capacity(DEFAULT_REGEX_CAP)
  }
}

impl RegexStore {
  /// Builds a cache bounded to `cap` compiled slots.
  pub(crate) fn with_capacity(cap: usize) -> Self {
    Self {
      entry_li: HashMap::default(),
      cap: cap.max(1),
      slot_cnt: 0,
      clock: 0,
      evict_cursor: 0,
    }
  }

  /// Number of compiled `(pattern, mask)` slots retained.
  #[inline]
  pub fn slot_cnt(&self) -> usize {
    self.slot_cnt
  }

  /// Whether a reclaim pass could release at least one slot.
  #[inline]
  pub fn needs_reclaim(&self) -> bool {
    self.slot_cnt > self.cap / 2
  }

  /// Trims the cache to half its capacity, releasing the hash table once it
  /// becomes empty.
  ///
  /// The runtime idle reclaim tick calls this; a caller can also invoke it
  /// directly after a large one-off query.
  pub fn reclaim(&mut self) {
    let target = self.cap / 2;
    while self.slot_cnt > target && self.evict_one() {}
    if self.entry_li.is_empty() {
      self.entry_li.shrink_to_fit();
    }
  }

  /// Touches one entry, returning it with a fresh use stamp.
  fn lookup(&mut self, pattern: &str, mask: u8) -> Option<&CompiledRegex> {
    self.clock += 1;
    let clock = self.clock;
    let slot = self
      .entry_li
      .get_mut(pattern)?
      .iter_mut()
      .find(|slot| slot.mask == mask)?;
    slot.entry.last = clock;
    Some(&slot.entry.compiled)
  }

  /// Inserts one compiled expression, evicting sampled oldest slots until the
  /// new `(pattern, mask)` pair fits, and returns the stored reference.
  fn insert(
    &mut self,
    pattern: &str,
    mask: u8,
    compiled: CompiledRegex,
    cap: Option<usize>,
  ) -> &CompiledRegex {
    if let Some(limit) = cap {
      self.cap = limit.max(1);
    }
    self.clock += 1;
    let now = self.clock;
    // A repeat of an existing mask only refreshes its stamp; it must not count
    // as a new slot or trigger eviction.
    let existing = self
      .entry_li
      .get(pattern)
      .and_then(|slot_li| slot_li.iter().position(|slot| slot.mask == mask));
    if existing.is_none() {
      while self.slot_cnt >= self.cap {
        if !self.evict_one() {
          break;
        }
      }
    }
    let slot_li = self.entry_li.entry(pattern.to_owned()).or_default();
    let index = match existing {
      Some(index) => index,
      None => {
        slot_li.push(RegexSlot {
          mask,
          entry: RegexEntry {
            compiled,
            last: now,
          },
        });
        self.slot_cnt += 1;
        slot_li.len() - 1
      }
    };
    let slot = &mut slot_li[index];
    slot.entry.last = now;
    &slot.entry.compiled
  }

  /// Evicts one of the least recently used sampled slots, reporting whether a
  /// slot was removed.
  ///
  /// The sample window rotates on every call and the victim is addressed by
  /// entry position, so eviction never clones the pattern key.
  fn evict_one(&mut self) -> bool {
    let entry_cnt = self.entry_li.len();
    if entry_cnt == 0 {
      return false;
    }
    let start = self.evict_cursor % entry_cnt;
    self.evict_cursor = start.wrapping_add(REGEX_EVICT_SAMPLE);
    let scan_cnt = REGEX_EVICT_SAMPLE.min(entry_cnt);
    let mut victim: Option<(usize, usize, u64)> = None;
    let mut entry_index = start;
    for (_, slot_li) in self
      .entry_li
      .iter()
      .skip(start)
      .chain(self.entry_li.iter().take(start))
      .take(scan_cnt)
    {
      for (slot_index, slot) in slot_li.iter().enumerate() {
        if victim
          .as_ref()
          .is_none_or(|(_, _, last)| slot.entry.last < *last)
        {
          victim = Some((entry_index, slot_index, slot.entry.last));
        }
      }
      entry_index = if entry_index + 1 == entry_cnt {
        0
      } else {
        entry_index + 1
      };
    }
    let Some((entry_index, slot_index, _)) = victim else {
      return false;
    };
    let Some((_, slot_li)) = self.entry_li.iter_mut().nth(entry_index) else {
      return false;
    };
    slot_li.remove(slot_index);
    if slot_li.is_empty() {
      self.entry_li.retain(|_, slots| !slots.is_empty());
    }
    self.slot_cnt -= 1;
    true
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
  cap: Option<usize>,
  pattern: &str,
  flag: &str,
  f: impl FnOnce(&CompiledRegex) -> Result<R>,
) -> Result<R> {
  let mask = regex_flag_mask(flag);
  if let Some(hit) = cache.borrow_mut().lookup(pattern, mask) {
    return f(hit);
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
    Err(error) => return Err(Error::Regex(error)),
  };
  let mut store = cache.borrow_mut();
  let hit = store.insert(pattern, mask, compiled, cap);
  f(hit)
}

/// Looks up or compiles through the caller's store, or the thread cache.
pub(crate) fn with_store<R>(
  ext_regex: Option<&RefCell<RegexStore>>,
  pattern: &str,
  flag: &str,
  f: impl FnOnce(&CompiledRegex) -> Result<R>,
) -> Result<R> {
  if let Some(ext) = ext_regex {
    return with_regex_cache(ext, None, pattern, flag, f);
  }
  ensure_thread_reclaim();
  THREAD_REGEX_CACHE
    .with(|cache| with_regex_cache(cache, Some(THREAD_REGEX_CACHE_CAP), pattern, flag, f))
}

/// Reclaim hook that trims the thread cache to half its capacity.
struct RegexReclaim {
  store: Rc<RefCell<RegexStore>>,
}

impl ReclaimHook for RegexReclaim {
  fn on_reclaim(&self, _now_ns: u64) {
    self.store.borrow_mut().reclaim();
  }

  fn has_reclaim(&self) -> bool {
    self.store.borrow().needs_reclaim()
  }
}

/// Registers the thread-local cache with the reactor's idle reclaim tick once.
///
/// Registration needs an entered `hio` context, so a call from outside the
/// reactor retries on the next evaluation instead of disabling reclaim.
fn ensure_thread_reclaim() {
  THREAD_REGEX_TRIED.with(|tried| {
    if tried.get() {
      return;
    }
    let store = THREAD_REGEX_CACHE.with(Rc::clone);
    if let Ok(id) = try_register_reclaim(Rc::new(RegexReclaim { store })) {
      tried.set(true);
      THREAD_REGEX_RECLAIM.with(|slot| slot.set(Some(id)));
    }
  });
}

thread_local! {
  static THREAD_REGEX_CACHE: Rc<RefCell<RegexStore>> =
    Rc::new(RefCell::new(RegexStore::with_capacity(THREAD_REGEX_CACHE_CAP)));
  static THREAD_REGEX_RECLAIM: Cell<Option<ReclaimId>> = const { Cell::new(None) };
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

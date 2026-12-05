//! Single-row evaluator with a flat, fixed-frame work stack.
//!
//! The evaluator walks [`ExprIr`] iteratively: every node pushes explicit
//! [`Task`] frames instead of recursing, so deep generated expressions cannot
//! overflow the call stack. Hot arithmetic and comparison nodes only touch the
//! value stack and never allocate.

use core::cell::{Cell, RefCell};

use anydb_base::{Datum, SqlArrayRef, SqlDecimal, SqlType};
use coarsetime::Clock;

use crate::{
  effect::EvalEffect,
  error::{Error, Result},
  scratch::Scratch,
};

/// Maximum number of pending frames for one expression.
pub const MAX_FRAME: usize = 512;

mod array;
mod fts;
mod func_call;
mod json;
mod math;
pub(crate) mod op;
mod regex_cache;
mod row;
pub(crate) mod text;
mod time;
mod vector;

pub(crate) use op::type_name;
pub(crate) use regex_cache::CompiledRegex;
pub use regex_cache::RegexStore;
pub use row::eval_row;

/// Engine-neutral runtime policy for dialect-specific expression semantics.
///
/// The defaults are strict PostgreSQL behaviour, so an evaluator that never
/// installs a policy keeps the original semantics. Dialect crates build a
/// policy from their compile-time constants and attach it to [`EvalCtx`], which
/// keeps `core/*` free of any dependency on `sql/*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvalPolicy {
  /// Whether `''` is indistinguishable from SQL `NULL` (Oracle).
  pub empty_str_is_null: bool,
  /// Whether `NULL` propagates through `||` (PostgreSQL/MariaDB) instead of
  /// acting as the empty string (Oracle).
  pub concat_null_propagates: bool,
  /// Whether division or modulo by zero yields `NULL` (MariaDB) instead of an
  /// error (PostgreSQL/Oracle).
  pub div_by_zero_null: bool,
  /// Whether integer overflow saturates at the type bound (MariaDB) instead of
  /// raising numeric-out-of-range.
  pub overflow_saturate: bool,
}

impl EvalPolicy {
  /// Strict PostgreSQL semantics.
  pub const PG: Self = Self {
    empty_str_is_null: false,
    concat_null_propagates: true,
    div_by_zero_null: false,
    overflow_saturate: false,
  };

  /// Oracle semantics: empty string is `NULL` and `||` ignores `NULL`.
  pub const ORACLE: Self = Self {
    empty_str_is_null: true,
    concat_null_propagates: false,
    div_by_zero_null: false,
    overflow_saturate: false,
  };

  /// MariaDB semantics: division by zero yields `NULL` and overflow saturates.
  pub const MARIADB: Self = Self {
    empty_str_is_null: false,
    concat_null_propagates: true,
    div_by_zero_null: true,
    overflow_saturate: true,
  };

  /// Replaces the empty-string policy.
  #[must_use]
  pub const fn with_empty_str_is_null(mut self, value: bool) -> Self {
    self.empty_str_is_null = value;
    self
  }

  /// Replaces the concatenation policy.
  #[must_use]
  pub const fn with_concat_null_propagates(mut self, value: bool) -> Self {
    self.concat_null_propagates = value;
    self
  }

  /// Replaces the division-by-zero policy.
  #[must_use]
  pub const fn with_div_by_zero_null(mut self, value: bool) -> Self {
    self.div_by_zero_null = value;
    self
  }

  /// Replaces the overflow policy.
  #[must_use]
  pub const fn with_overflow_saturate(mut self, value: bool) -> Self {
    self.overflow_saturate = value;
    self
  }
}

impl Default for EvalPolicy {
  fn default() -> Self {
    Self::PG
  }
}

/// Evaluation context: column slots, parameter slots and the result arena.
///
/// The arena means string and `numeric` results can borrow from the context
/// for the lifetime of one `eval_row` call, while arithmetic stays untouched.
/// Result arena owned by the context or borrowed from a batch driver.
enum ScratchSlot<'a> {
  Owned(Scratch),
  Borrowed(&'a Scratch),
}

impl ScratchSlot<'_> {
  #[inline]
  fn get(&self) -> &Scratch {
    match self {
      Self::Owned(scratch) => scratch,
      Self::Borrowed(scratch) => scratch,
    }
  }
}

pub struct EvalCtx<'a> {
  col_li: &'a [Datum<'a>],
  param_li: &'a [Datum<'a>],
  scratch: ScratchSlot<'a>,
  now_micro: Cell<Option<i64>>,
  ext_regex: Option<&'a RefCell<RegexStore>>,
  effect: Option<&'a RefCell<EvalEffect>>,
  policy: EvalPolicy,
}

impl<'a> EvalCtx<'a> {
  /// Builds a context over column and parameter values.
  pub fn new(col_li: &'a [Datum<'a>], param_li: &'a [Datum<'a>]) -> Self {
    Self {
      col_li,
      param_li,
      scratch: ScratchSlot::Owned(Scratch::default()),
      now_micro: Cell::new(None),
      ext_regex: None,
      effect: None,
      policy: EvalPolicy::PG,
    }
  }

  /// Builds a context reusing a shared cross-row compiled regex cache.
  pub fn with_regex(
    col_li: &'a [Datum<'a>],
    param_li: &'a [Datum<'a>],
    ext_regex: &'a RefCell<RegexStore>,
  ) -> Self {
    Self::new(col_li, param_li).with_regex_store(ext_regex)
  }

  /// Builds a context with an explicit statement timestamp.
  pub fn with_now(col_li: &'a [Datum<'a>], param_li: &'a [Datum<'a>], now_micro: i64) -> Self {
    Self::new(col_li, param_li).with_now_micro(now_micro)
  }

  /// Builds a context borrowing a batch-wide result arena.
  pub(crate) fn with_scratch(
    col_li: &'a [Datum<'a>],
    param_li: &'a [Datum<'a>],
    scratch: &'a Scratch,
  ) -> Self {
    Self {
      col_li,
      param_li,
      scratch: ScratchSlot::Borrowed(scratch),
      now_micro: Cell::new(None),
      ext_regex: None,
      effect: None,
      policy: EvalPolicy::PG,
    }
  }

  /// Freezes the statement timestamp when the caller supplies one.
  #[must_use]
  pub fn with_now_opt(self, now_micros: Option<i64>) -> Self {
    if let Some(ts) = now_micros {
      self.now_micro.set(Some(ts));
    }
    self
  }

  /// Installs the dialect expression policy.
  #[must_use]
  pub const fn with_policy(mut self, policy: EvalPolicy) -> Self {
    self.policy = policy;
    self
  }

  /// Installs the statement timestamp.
  #[must_use]
  pub fn with_now_micro(self, now_micro: i64) -> Self {
    self.now_micro.set(Some(now_micro));
    self
  }

  /// Installs the shared compiled-regex cache.
  #[must_use]
  pub const fn with_regex_store(mut self, ext_regex: &'a RefCell<RegexStore>) -> Self {
    self.ext_regex = Some(ext_regex);
    self
  }

  /// Binds the collector owned by the executing session.
  #[must_use]
  pub const fn with_effect(mut self, effect: &'a RefCell<EvalEffect>) -> Self {
    self.effect = Some(effect);
    self
  }

  /// Dialect expression policy in effect.
  #[inline]
  pub const fn policy(&self) -> EvalPolicy {
    self.policy
  }

  /// Statement timestamp in microseconds since the Unix epoch.
  #[inline]
  pub fn now_micro(&self) -> i64 {
    match self.now_micro.get() {
      Some(ts) => ts,
      None => {
        let ts = coarse_now_micro();
        self.now_micro.set(Some(ts));
        ts
      }
    }
  }

  /// Records one `pg_notify` effect against the bound session collector.
  ///
  /// # Errors
  ///
  /// Fails when the statement was evaluated without a session collector.
  pub(crate) fn effect_notify(&self, channel: &str, payload: &str) -> Result<()> {
    let Some(effect) = self.effect else {
      return Err(Error::InvalidArgument(
        "system function requires session context",
      ));
    };
    effect.borrow_mut().push_notify(channel, payload);
    Ok(())
  }

  /// Adds one `pg_sleep` duration to the bound session collector.
  ///
  /// # Errors
  ///
  /// Fails when the statement was evaluated without a session collector.
  pub(crate) fn effect_sleep(&self, sec: f64) -> Result<()> {
    let Some(effect) = self.effect else {
      return Err(Error::InvalidArgument(
        "system function requires session context",
      ));
    };
    effect.borrow_mut().add_sleep(sec);
    Ok(())
  }

  /// Column value at `slot`.
  #[inline]
  pub(crate) fn column(&self, slot: u32) -> Result<Datum<'a>> {
    self
      .col_li
      .get(slot as usize)
      .copied()
      .ok_or(Error::BadColumn(slot))
  }

  /// Parameter value at `slot`.
  #[inline]
  pub(crate) fn param(&self, slot: u32) -> Result<Datum<'a>> {
    self
      .param_li
      .get(slot as usize)
      .copied()
      .ok_or(Error::BadParam(slot))
  }

  /// Copies text into the result arena.
  #[inline]
  pub(crate) fn alloc_text(&self, text: &str) -> &str {
    self.scratch.get().alloc_text(text)
  }

  /// Adopts an existing string without copying it.
  #[inline]
  pub(crate) fn alloc_text_owned(&self, text: String) -> &str {
    self.scratch.get().alloc_text_owned(text)
  }

  /// Copies bytes into the result arena.
  #[inline]
  pub(crate) fn alloc_raw(&self, raw: &[u8]) -> &[u8] {
    self.scratch.get().alloc_raw(raw)
  }

  /// Adopts an existing byte vector without copying its contents.
  #[inline]
  pub(crate) fn alloc_raw_owned(&self, raw: Vec<u8>) -> &[u8] {
    self.scratch.get().alloc_raw_owned(raw)
  }

  /// Allocates a value owned by the arena.
  #[inline]
  pub(crate) fn alloc_numeric(&self, value: SqlDecimal) -> &SqlDecimal {
    self.scratch.get().alloc_numeric(value)
  }

  /// Copies packed array bytes into the result arena and returns a borrowed [`SqlArrayRef`].
  #[inline]
  pub(crate) fn alloc_array(&self, raw: &[u8]) -> Option<SqlArrayRef<'_>> {
    SqlArrayRef::from_bytes(self.scratch.get().alloc_raw(raw))
  }

  /// Copies vector elements into the result arena and returns a borrowed slice.
  #[inline]
  pub(crate) fn alloc_vector(&self, value_li: &[f32]) -> &[f32] {
    self.scratch.get().alloc_vector(value_li)
  }

  /// Adopts an existing vector without copying its elements.
  #[inline]
  pub(crate) fn alloc_vector_owned(&self, value_li: Vec<f32>) -> &[f32] {
    self.scratch.get().alloc_vector_owned(value_li)
  }

  /// Drops allocated results while keeping their capacity.
  #[inline]
  pub fn reset(&mut self) {
    if let ScratchSlot::Owned(scratch) = &mut self.scratch {
      scratch.reset();
    }
  }

  /// Runs `f` with a borrowed cached compiled regular expression, preferring
  /// linear-time `regex` DFA and falling back to `fancy_regex` only for lookarounds or backreferences.
  pub(crate) fn with_compiled_regex<R>(
    &self,
    pattern: &str,
    flag: &str,
    f: impl FnOnce(&CompiledRegex) -> Result<R>,
  ) -> Result<R> {
    regex_cache::with_store(self.ext_regex, pattern, flag, f)
  }
}

/// Casts one borrowed datum into `to` using `ctx` for text/numeric arena outputs.
pub fn cast_datum<'a>(value: Datum<'a>, to: SqlType, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  op::cast_value(value, to, ctx)
}

/// Folds an empty text value into SQL `NULL` under Oracle semantics.
#[inline]
pub(crate) fn normalize<'a>(ctx: &EvalCtx<'a>, value: Datum<'a>) -> Datum<'a> {
  if ctx.policy().empty_str_is_null && matches!(value, Datum::Text("")) {
    Datum::Null
  } else {
    value
  }
}

/// Coarse wall-clock timestamp in microseconds.
fn coarse_now_micro() -> i64 {
  i64::try_from(Clock::now_since_epoch().as_micros()).unwrap_or(i64::MAX)
}

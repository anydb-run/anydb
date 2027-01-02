//! Single-row evaluator with a flat, fixed-frame work stack.
//!
//! The evaluator walks [`ExprIr`] iteratively: every node pushes explicit
//! [`Task`] frames instead of recursing, so deep generated expressions cannot
//! overflow the call stack. Hot arithmetic and comparison nodes only touch the
//! value stack and never allocate.

use core::cell::{Cell, RefCell};

use anydb_base::{
  BitRef, Datum, JsonbDoc, JsonbRef, SqlArrayRef, SqlDecimal, TsQueryRef, TsVectorRef, now_us,
};
use anydb_spi_type::SqlType;
use itoa::Buffer;
use jiff::tz::TimeZone;

use crate::{
  effect::EvalEffect,
  error::{Error, Result},
  func::RoutineId,
  scratch::Scratch,
};

/// Maximum number of pending frames for one expression.
pub(crate) const MAX_FRAME: usize = 512;

mod array;
mod format_core;
mod fts;
mod func_call;
mod json;
mod json_mutate;
mod json_strip;
mod math;
pub(crate) mod op;
#[cfg(feature = "oracle")]
mod oracle;
mod regex_cache;
mod row;
pub(crate) mod text;
mod time;
mod time_extract;
mod vector;
pub(crate) mod zone;

pub(crate) use op::type_name;
pub use op::{float_ordering, row_cmp_equal, row_cmp_step};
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
  /// Whether `NULL` propagates through the `concat` function. PostgreSQL and
  /// Oracle skip `NULL` arguments, while MariaDB propagates them.
  pub concat_fn_null_propagates: bool,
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
    concat_fn_null_propagates: false,
    div_by_zero_null: false,
    overflow_saturate: false,
  };

  /// Oracle semantics: the empty string is `NULL` and `||` treats `NULL` as
  /// the empty string.
  pub const ORACLE: Self = Self {
    empty_str_is_null: true,
    concat_null_propagates: false,
    concat_fn_null_propagates: false,
    div_by_zero_null: false,
    overflow_saturate: false,
  };
}

impl Default for EvalPolicy {
  fn default() -> Self {
    Self::PG
  }
}

/// Callback that evaluates one user-defined routine with its arguments.
///
/// A plain function pointer keeps the evaluator free of `dyn` dispatch and
/// allocation; the host reaches session state through its own thread-local
/// execution context.
pub type UdfHook = for<'a> fn(RoutineId, &[Datum<'a>]) -> Result<Datum<'a>>;

/// Evaluation context: column slots, parameter slots and the result arena.
///
/// The arena means string and `numeric` results can borrow from the context
/// for the lifetime of one `eval_row` call, while arithmetic stays untouched.
pub struct EvalCtx<'a> {
  col_li: &'a [Datum<'a>],
  param_li: &'a [Datum<'a>],
  scratch: Scratch,
  now_micro: Cell<Option<i64>>,
  ext_regex: Option<&'a RefCell<RegexStore>>,
  effect: Option<&'a RefCell<EvalEffect>>,
  policy: EvalPolicy,
  time_zone: Option<&'a TimeZone>,
  udf: Option<UdfHook>,
}

impl<'a> EvalCtx<'a> {
  /// Builds a context over column and parameter values.
  pub fn new(col_li: &'a [Datum<'a>], param_li: &'a [Datum<'a>]) -> Self {
    Self {
      col_li,
      param_li,
      scratch: Scratch::default(),
      now_micro: Cell::new(None),
      ext_regex: None,
      effect: None,
      policy: EvalPolicy::PG,
      time_zone: None,
      udf: None,
    }
  }

  /// Builds a context reusing a shared cross-row compiled regex cache.
  pub fn with_regex(
    col_li: &'a [Datum<'a>],
    param_li: &'a [Datum<'a>],
    ext_regex: &'a RefCell<RegexStore>,
  ) -> Self {
    let mut ctx = Self::new(col_li, param_li);
    ctx.ext_regex = Some(ext_regex);
    ctx
  }

  /// Freezes the statement timestamp when the caller supplies one.
  #[must_use]
  pub fn with_now_opt(self, now_micro: Option<i64>) -> Self {
    if let Some(ts) = now_micro {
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

  /// Installs the session time zone used by calendar built-ins.
  #[must_use]
  pub const fn with_time_zone(mut self, time_zone: Option<&'a TimeZone>) -> Self {
    self.time_zone = time_zone;
    self
  }

  /// Session time zone, defaulting to UTC when the caller supplies none.
  ///
  /// The executing session normally binds its zone to the statement's
  /// [`EvalEffect`], so expression kernels inherit it without a new parameter.
  #[inline]
  pub(crate) fn time_zone(&self) -> TimeZone {
    if let Some(zone) = self.time_zone {
      return zone.clone();
    }
    self
      .effect
      .and_then(|effect| effect.borrow().time_zone())
      .unwrap_or(TimeZone::UTC)
  }

  /// Installs the user-defined routine callback.
  #[must_use]
  pub const fn with_udf(mut self, udf: UdfHook) -> Self {
    self.udf = Some(udf);
    self
  }

  /// Invokes the installed user-defined routine callback.
  pub(crate) fn call_udf<'b>(&self, id: RoutineId, arg_li: &[Datum<'b>]) -> Result<Datum<'b>> {
    match self.udf {
      Some(hook) => hook(id, arg_li),
      None => Err(Error::InvalidArgument("no SQL UDF callback is installed")),
    }
  }

  /// Binds the collector owned by the executing session.
  #[must_use]
  pub const fn with_effect(mut self, effect: &'a RefCell<EvalEffect>) -> Self {
    self.effect = Some(effect);
    self
  }

  /// Dialect expression policy in effect.
  #[inline]
  pub(crate) const fn policy(&self) -> EvalPolicy {
    self.policy
  }

  /// Statement timestamp in microseconds since the Unix epoch.
  #[inline]
  pub(crate) fn now_micro(&self) -> i64 {
    match self.now_micro.get() {
      Some(ts) => ts,
      None => {
        let ts = now_us();
        self.now_micro.set(Some(ts));
        ts
      }
    }
  }

  /// Records one `notify` effect against the bound session collector.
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

  /// Adds one `sleep` duration to the bound session collector.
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

  /// Adopts an existing string without copying it.
  #[inline]
  pub(crate) fn alloc_text_owned(&self, text: String) -> &str {
    self.scratch.alloc_text_owned(text)
  }

  /// Copies bytes into the result arena.
  #[inline]
  pub(crate) fn alloc_raw(&self, raw: &[u8]) -> &[u8] {
    self.scratch.alloc_raw(raw)
  }

  /// Adopts an existing byte vector without copying its contents.
  #[inline]
  pub(crate) fn alloc_raw_owned(&self, raw: Vec<u8>) -> &[u8] {
    self.scratch.alloc_raw_owned(raw)
  }

  /// Adopts one validated JSONB document and returns a view valid for `'a`.
  ///
  /// The arena copy is revalidated before the view is handed out.
  #[inline]
  pub(crate) fn alloc_jsonb_owned(&self, doc: JsonbDoc) -> Result<JsonbRef<'_>> {
    self.scratch.alloc_jsonb_owned(doc)
  }

  /// Allocates a value owned by the arena.
  #[inline]
  pub(crate) fn alloc_numeric(&self, value: SqlDecimal) -> &SqlDecimal {
    self.scratch.alloc_numeric(value)
  }

  /// Copies packed array bytes into the result arena and returns a borrowed [`SqlArrayRef`].
  #[inline]
  pub(crate) fn alloc_array(&self, raw: &[u8]) -> Option<SqlArrayRef<'_>> {
    SqlArrayRef::from_bytes(self.scratch.alloc_raw(raw))
  }

  /// Copies vector elements into the result arena and returns a borrowed slice.
  #[inline]
  pub(crate) fn alloc_vector(&self, value_li: &[f32]) -> &[f32] {
    self.scratch.alloc_vector(value_li)
  }

  /// Adopts an existing vector without copying its elements.
  #[inline]
  pub(crate) fn alloc_vector_owned(&self, value_li: Vec<f32>) -> &[f32] {
    self.scratch.alloc_vector_owned(value_li)
  }

  /// Copies `bit` / `varbit` wire bytes into the result arena and returns a view.
  #[inline]
  pub(crate) fn alloc_bit(&self, raw: &[u8]) -> Result<BitRef<'_>> {
    self.scratch.alloc_bit(raw)
  }

  /// Adopts owned `bit` / `varbit` wire bytes into the result arena and returns a view.
  #[inline]
  pub(crate) fn alloc_bit_owned(&self, raw: Vec<u8>) -> Result<BitRef<'_>> {
    self.scratch.alloc_bit_owned(raw)
  }

  /// Copies `tsvector` wire bytes into the result arena and returns a view.
  #[inline]
  pub(crate) fn alloc_tsvector(&self, raw: &[u8]) -> Result<TsVectorRef<'_>> {
    self.scratch.alloc_tsvector(raw)
  }

  /// Adopts owned `tsvector` wire bytes into the result arena and returns a view.
  #[inline]
  pub(crate) fn alloc_tsvector_owned(&self, raw: Vec<u8>) -> Result<TsVectorRef<'_>> {
    self.scratch.alloc_tsvector_owned(raw)
  }

  /// Copies `tsquery` wire bytes into the result arena and returns a view.
  #[inline]
  pub(crate) fn alloc_tsquery(&self, raw: &[u8]) -> Result<TsQueryRef<'_>> {
    self.scratch.alloc_tsquery(raw)
  }

  /// Adopts owned `tsquery` wire bytes into the result arena and returns a view.
  #[inline]
  pub(crate) fn alloc_tsquery_owned(&self, raw: Vec<u8>) -> Result<TsQueryRef<'_>> {
    self.scratch.alloc_tsquery_owned(raw)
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

  /// Returns `(bytes_chunks, vector_chunks, numeric_chunks)` allocated in the scratch arena.
  pub fn scratch_chunk_counts(&self) -> (usize, usize, usize) {
    self.scratch.chunk_counts()
  }
}

/// Casts one borrowed datum into `to` using `ctx` for text/numeric arena outputs.
pub fn cast_datum<'a>(value: Datum<'a>, to: SqlType, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  cast_datum_mod(value, to, -1, ctx)
}

/// Casts one borrowed datum into `to` under an optional type modifier.
pub fn cast_datum_mod<'a>(
  value: Datum<'a>,
  to: SqlType,
  type_mod: i32,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  // Mirror `eval_row`: an empty input and an empty output both collapse to
  // NULL under the Oracle policy.
  let value = normalize(ctx, value);
  Ok(normalize(
    ctx,
    op::cast_value_mod(value, to, type_mod, ctx)?,
  ))
}

/// Appends one two-digit zero-padded decimal component.
#[inline]
pub(crate) fn push_two_digit(out: &mut String, value: u64) {
  let mut buf = Buffer::new();
  let digit_text = buf.format(value);
  if digit_text.len() < 2 {
    out.push('0');
  }
  out.push_str(digit_text);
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

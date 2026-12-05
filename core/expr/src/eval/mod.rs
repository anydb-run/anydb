//! Single-row evaluator with a flat, fixed-frame work stack.
//!
//! The evaluator walks [`ExprIr`] iteratively: every node pushes explicit
//! [`Task`] frames instead of recursing, so deep generated expressions cannot
//! overflow the call stack. Hot arithmetic and comparison nodes only touch the
//! value stack and never allocate.

use coarsetime::Clock;
use fancy_regex::Regex as FancyRegexRegex;
use ihash::HashMap;
use regex::Regex as RegexRegex;
use uuid::Uuid;
mod array;
mod fts;
mod func_call;
mod json;
mod math;
pub(crate) mod ops;
mod string;
mod time;
mod vector;

use core::{
  cell::{Cell, RefCell},
  ops::Range,
};
use std::thread_local;

use anydb_base::{Datum, PgArrayRef, PgNumeric, SqlType};
pub(crate) use ops::type_name;
use smallvec::SmallVec;

use crate::{
  error::{Error, Result},
  func::FuncId,
  ir::{BinaryOp, ExprId, ExprIr, ExprNode, UnaryOp},
  scratch::Scratch,
};

/// Maximum number of pending frames for one expression.
pub const MAX_FRAME: usize = 512;

/// Maximum entries retained in the thread-local regex cache.
const THREAD_REGEX_CACHE_CAP: usize = 64;

/// Regular-expression cache keyed by pattern and then by inline flags.
type RegexCache<T> = HashMap<String, HashMap<String, T>>;

/// Compiled regular expression tiered between linear-time DFA (`regex`)
/// and backtracking (`fancy_regex`) engines.
#[derive(Debug, Clone)]
pub(crate) enum CompiledRegex {
  Fast(RegexRegex),
  Fancy(FancyRegexRegex),
}

/// Lifetime-independent cache of compiled regular expressions shared across rows.
#[derive(Debug, Clone, Default)]
pub struct RegexStore {
  regex_li: RegexCache<CompiledRegex>,
  entry_cnt: usize,
}

impl RegexStore {
  fn get(&self, pattern: &str, flag: &str) -> Option<&CompiledRegex> {
    self
      .regex_li
      .get(pattern)
      .and_then(|flag_map| flag_map.get(flag))
  }

  fn insert(&mut self, pattern: &str, flag: &str, compiled: CompiledRegex, cap: Option<usize>) {
    if cap.is_some_and(|limit| self.entry_cnt >= limit) {
      self.regex_li.clear();
      self.entry_cnt = 0;
    }
    let prev = self
      .regex_li
      .entry(pattern.to_owned())
      .or_default()
      .insert(flag.to_owned(), compiled);
    if prev.is_none() {
      self.entry_cnt += 1;
    }
  }
}

thread_local! {
  static THREAD_REGEX_CACHE: RefCell<RegexStore> = RefCell::new(RegexStore::default());
}

fn with_regex_cache<R>(
  cache: &RefCell<RegexStore>,
  cap: Option<usize>,
  pattern: &str,
  flag: &str,
  f: impl FnOnce(&CompiledRegex) -> Result<R>,
) -> Result<R> {
  if let Some(hit) = cache.borrow().get(pattern, flag) {
    return f(hit);
  }
  let source = flagged_source(pattern, flag);
  let compiled = match RegexRegex::new(&source) {
    Ok(fast) => CompiledRegex::Fast(fast),
    Err(_) => CompiledRegex::Fancy(FancyRegexRegex::new(&source)?),
  };
  cache.borrow_mut().insert(pattern, flag, compiled, cap);
  let store = cache.borrow();
  let hit = store
    .get(pattern, flag)
    .ok_or(Error::InvalidArgument("regex cache entry missing"))?;
  f(hit)
}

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
pub struct EvalCtx<'a> {
  col_li: &'a [Datum<'a>],
  param_li: &'a [Datum<'a>],
  scratch: Scratch,
  now_micros: Cell<Option<i64>>,
  ext_regex: Option<&'a RefCell<RegexStore>>,
  policy: EvalPolicy,
}

impl<'a> EvalCtx<'a> {
  /// Builds a context over column and parameter values.
  pub fn new(col_li: &'a [Datum<'a>], param_li: &'a [Datum<'a>]) -> Self {
    Self {
      col_li,
      param_li,
      scratch: Scratch::default(),
      now_micros: Cell::new(None),
      ext_regex: None,
      policy: EvalPolicy::PG,
    }
  }

  /// Builds a context reusing a shared cross-row compiled regex cache.
  pub fn with_regex(
    col_li: &'a [Datum<'a>],
    param_li: &'a [Datum<'a>],
    ext_regex: &'a RefCell<RegexStore>,
  ) -> Self {
    Self {
      col_li,
      param_li,
      scratch: Scratch::default(),
      now_micros: Cell::new(None),
      ext_regex: Some(ext_regex),
      policy: EvalPolicy::PG,
    }
  }

  /// Builds a context with an explicit statement timestamp.
  pub fn with_now(col_li: &'a [Datum<'a>], param_li: &'a [Datum<'a>], now_micros: i64) -> Self {
    Self {
      col_li,
      param_li,
      scratch: Scratch::default(),
      now_micros: Cell::new(Some(now_micros)),
      ext_regex: None,
      policy: EvalPolicy::PG,
    }
  }

  /// Freezes the statement timestamp when the caller supplies one.
  #[must_use]
  pub fn with_now_opt(self, now_micros: Option<i64>) -> Self {
    if let Some(ts) = now_micros {
      self.now_micros.set(Some(ts));
    }
    self
  }

  /// Installs the dialect expression policy.
  #[must_use]
  pub const fn with_policy(mut self, policy: EvalPolicy) -> Self {
    self.policy = policy;
    self
  }

  /// Dialect expression policy in effect.
  #[inline]
  pub const fn policy(&self) -> EvalPolicy {
    self.policy
  }

  /// Statement timestamp in microseconds since the Unix epoch.
  #[inline]
  pub fn now_micros(&self) -> i64 {
    match self.now_micros.get() {
      Some(ts) => ts,
      None => {
        let ts = coarse_now_micros();
        self.now_micros.set(Some(ts));
        ts
      }
    }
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
    self.scratch.alloc_text(text)
  }

  /// Copies bytes into the result arena.
  #[inline]
  pub(crate) fn alloc_bytes(&self, raw: &[u8]) -> &[u8] {
    self.scratch.alloc_bytes(raw)
  }

  /// Allocates a value owned by the arena.
  #[inline]
  pub(crate) fn alloc_numeric(&self, value: PgNumeric) -> &PgNumeric {
    self.scratch.alloc_numeric(value)
  }

  /// Copies packed array bytes into the result arena and returns a borrowed [`PgArrayRef`].
  #[inline]
  pub(crate) fn alloc_array(&self, raw: &[u8]) -> Option<PgArrayRef<'_>> {
    PgArrayRef::from_bytes(self.scratch.alloc_bytes(raw))
  }

  /// Copies vector elements into the result arena and returns a borrowed slice.
  #[inline]
  pub(crate) fn alloc_vector(&self, value_li: &[f32]) -> &[f32] {
    self.scratch.alloc_vector(value_li)
  }

  /// Drops allocated results while keeping their capacity.
  #[inline]
  pub fn reset(&mut self) {
    self.scratch.reset();
  }

  /// Runs `f` with a borrowed cached compiled regular expression, preferring
  /// linear-time `regex` DFA and falling back to `fancy_regex` only for lookarounds or backreferences.
  pub(crate) fn with_compiled_regex<R>(
    &self,
    pattern: &str,
    flag: &str,
    f: impl FnOnce(&CompiledRegex) -> Result<R>,
  ) -> Result<R> {
    if let Some(ext) = self.ext_regex {
      return with_regex_cache(ext, None, pattern, flag, f);
    }
    THREAD_REGEX_CACHE
      .with(|cache| with_regex_cache(cache, Some(THREAD_REGEX_CACHE_CAP), pattern, flag, f))
  }
}

/// Casts one borrowed datum into `to` using `ctx` for text/numeric arena outputs.
pub fn cast_datum<'a>(value: Datum<'a>, to: SqlType, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  ops::cast_value(value, to, ctx)
}

/// Prepends inline flags to a regular expression source.
fn flagged_source(pattern: &str, flag: &str) -> String {
  if flag.is_empty() {
    pattern.to_owned()
  } else {
    let mut source = String::with_capacity(pattern.len() + flag.len() + 4);
    source.push_str("(?");
    source.push_str(flag);
    source.push(')');
    source.push_str(pattern);
    source
  }
}

/// One pending action on the evaluation work stack.
enum Task<'a> {
  /// Evaluate a node.
  Eval(ExprId),
  /// Apply a unary operator to the top value.
  Unary(UnaryOp),
  /// Apply a binary operator to the top two values.
  Binary(BinaryOp),
  /// Cast the top value.
  Cast(SqlType),
  /// Apply a built-in to the top `arg_len` values.
  Func {
    /// Function id.
    id: FuncId,
    /// Argument count.
    arg_len: u32,
  },
  /// Inspect the left `AND` operand and schedule the right one when needed.
  AndTest(ExprId),
  /// Combine a `NULL` left operand with the right one.
  AndCombine(Datum<'a>),
  /// Inspect the left `OR` operand.
  OrTest(ExprId),
  /// Combine a `NULL` left operand with the right one.
  OrCombine(Datum<'a>),
  /// Finish `IS [NOT] DISTINCT FROM`.
  IsDistinct(bool),
  /// Finish `NULLIF`.
  NullIf,
  /// Continue a `CASE` after one condition.
  CaseTest {
    /// Pair range in the argument slice.
    when_li: Range<u32>,
    /// Fallback result.
    default: ExprId,
    /// Index of the condition just evaluated.
    pos: u32,
  },
  /// Continue `COALESCE` after one argument.
  Coalesce {
    /// Argument range.
    arg_li: Range<u32>,
    /// Index of the argument just evaluated.
    pos: u32,
  },
}

/// Evaluates a flat expression for one row.
pub fn eval_row<'a>(ir: &ExprIr<'_>, root: ExprId, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let mut task_li: SmallVec<[Task<'a>; 24]> = SmallVec::new();
  let mut val_li: SmallVec<[Datum<'a>; 16]> = SmallVec::new();
  task_li.push(Task::Eval(root));
  while let Some(task) = task_li.pop() {
    if task_li.len() > MAX_FRAME {
      return Err(Error::StackOverflow(MAX_FRAME));
    }
    match task {
      Task::Eval(id) => eval_node(ir, id, ctx, &mut task_li, &mut val_li)?,
      Task::Unary(op) => {
        let value = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        val_li.push(ops::eval_unary(op, value, ctx)?);
      }
      Task::Binary(op) => {
        let right = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        let left = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        val_li.push(ops::eval_binary(op, left, right, ctx)?);
      }
      Task::Cast(to) => {
        let value = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        val_li.push(ops::cast_value(value, to, ctx)?);
      }
      Task::Func { id, arg_len } => {
        let len = arg_len as usize;
        let start = val_li
          .len()
          .checked_sub(len)
          .ok_or(Error::InvalidArgument("missing function arguments"))?;
        let value = func_call::call(id, &val_li[start..], ctx)?;
        val_li.truncate(start);
        val_li.push(value);
      }
      Task::AndTest(right) => {
        let left = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        match left {
          Datum::Bool(false) => val_li.push(Datum::Bool(false)),
          Datum::Bool(true) => {
            task_li.push(Task::AndCombine(Datum::Bool(true)));
            task_li.push(Task::Eval(right));
          }
          Datum::Null => {
            task_li.push(Task::AndCombine(Datum::Null));
            task_li.push(Task::Eval(right));
          }
          other => {
            return Err(Error::TypeMismatch {
              expected: "bool",
              actual: ops::type_name(other),
            });
          }
        }
      }
      Task::AndCombine(left) => {
        let right = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        val_li.push(and_checked(left, right)?);
      }
      Task::OrTest(right) => {
        let left = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        match left {
          Datum::Bool(true) => val_li.push(Datum::Bool(true)),
          Datum::Bool(false) => {
            task_li.push(Task::OrCombine(Datum::Bool(false)));
            task_li.push(Task::Eval(right));
          }
          Datum::Null => {
            task_li.push(Task::OrCombine(Datum::Null));
            task_li.push(Task::Eval(right));
          }
          other => {
            return Err(Error::TypeMismatch {
              expected: "bool",
              actual: ops::type_name(other),
            });
          }
        }
      }
      Task::OrCombine(left) => {
        let right = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        val_li.push(or_checked(left, right)?);
      }
      Task::IsDistinct(negated) => {
        let right = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        let left = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        let distinct = !ops::value_equal(left, right, ctx)?;
        val_li.push(Datum::Bool(distinct != negated));
      }
      Task::NullIf => {
        let right = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        let left = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing operand"))?;
        let equal = ops::value_equal(left, right, ctx)?;
        val_li.push(if equal { Datum::Null } else { left });
      }
      Task::CaseTest {
        when_li,
        default,
        pos,
      } => {
        let condition = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing condition"))?;
        if matches!(condition, Datum::Bool(true)) {
          let then_id = arg_at(ir, when_li.start + pos * 2 + 1)?;
          task_li.push(Task::Eval(then_id));
        } else if when_li.start + (pos + 1) * 2 < when_li.end {
          task_li.push(Task::CaseTest {
            when_li: when_li.clone(),
            default,
            pos: pos + 1,
          });
          let next = arg_at(ir, when_li.start + (pos + 1) * 2)?;
          task_li.push(Task::Eval(next));
        } else {
          task_li.push(Task::Eval(default));
        }
      }
      Task::Coalesce { arg_li, pos } => {
        let value = val_li
          .pop()
          .ok_or(Error::InvalidArgument("missing argument"))?;
        if !value.is_null() {
          val_li.push(value);
        } else if pos + 1 < arg_li.end - arg_li.start {
          task_li.push(Task::Coalesce {
            arg_li: arg_li.clone(),
            pos: pos + 1,
          });
          let next = arg_at(ir, arg_li.start + pos + 1)?;
          task_li.push(Task::Eval(next));
        } else {
          val_li.push(Datum::Null);
        }
      }
    }
  }
  if val_li.len() != 1 {
    return Err(Error::InvalidArgument(
      "expression did not produce one value",
    ));
  }
  let value = val_li
    .pop()
    .ok_or(Error::InvalidArgument("empty expression"))?;
  // Oracle collapses every empty text result, not only literals.
  if ctx.policy().empty_str_is_null && matches!(value, Datum::Text("")) {
    return Ok(Datum::Null);
  }
  Ok(value)
}

/// Reads an argument slot, reporting the numeric index on failure.
#[inline]
fn arg_at(ir: &ExprIr<'_>, index: u32) -> Result<ExprId> {
  ir.arg(index).ok_or(Error::BadExprId(index))
}

/// Schedules work for one node.
fn eval_node<'a>(
  ir: &ExprIr<'_>,
  id: ExprId,
  ctx: &'a EvalCtx<'a>,
  task_li: &mut SmallVec<[Task<'a>; 24]>,
  val_li: &mut SmallVec<[Datum<'a>; 16]>,
) -> Result<()> {
  let node = ir.node(id).ok_or(Error::BadExprId(id.0))?;
  match node {
    ExprNode::Null => val_li.push(Datum::Null),
    ExprNode::Bool(value) => val_li.push(Datum::Bool(*value)),
    ExprNode::Int1(value) => val_li.push(Datum::Int1(*value)),
    ExprNode::Uint1(value) => val_li.push(Datum::Uint1(*value)),
    ExprNode::Int2(value) => val_li.push(Datum::Int2(*value)),
    ExprNode::Uint2(value) => val_li.push(Datum::Uint2(*value)),
    ExprNode::Int4(value) => val_li.push(Datum::Int4(*value)),
    ExprNode::Uint4(value) => val_li.push(Datum::Uint4(*value)),
    ExprNode::Int8(value) => val_li.push(Datum::Int8(*value)),
    ExprNode::Uint8(value) => val_li.push(Datum::Uint8(*value)),
    ExprNode::Int128(value) => val_li.push(Datum::Int128(*value)),
    ExprNode::Uint128(value) => val_li.push(Datum::Uint128(*value)),
    ExprNode::Float4(value) => val_li.push(Datum::Float4(*value)),
    ExprNode::Float8(value) => val_li.push(Datum::Float8(*value)),
    ExprNode::Text(text) => {
      if ctx.policy().empty_str_is_null && text.is_empty() {
        val_li.push(Datum::Null);
      } else {
        val_li.push(Datum::Text(text));
      }
    }
    ExprNode::Bytea(raw) => val_li.push(Datum::Bytea(raw)),
    ExprNode::Uuid(raw) => val_li.push(Datum::Uuid(Uuid::from_bytes(*raw))),
    ExprNode::Column(slot) => val_li.push(ctx.column(*slot)?),
    ExprNode::Param(slot) => val_li.push(ctx.param(*slot)?),
    ExprNode::Unary { op, arg } => {
      task_li.push(Task::Unary(*op));
      task_li.push(Task::Eval(*arg));
    }
    ExprNode::Binary { op, left, right } => {
      task_li.push(Task::Binary(*op));
      task_li.push(Task::Eval(*right));
      task_li.push(Task::Eval(*left));
    }
    ExprNode::And(left, right) => {
      task_li.push(Task::AndTest(*right));
      task_li.push(Task::Eval(*left));
    }
    ExprNode::Or(left, right) => {
      task_li.push(Task::OrTest(*right));
      task_li.push(Task::Eval(*left));
    }
    ExprNode::Not(arg) => {
      task_li.push(Task::Unary(UnaryOp::Not));
      task_li.push(Task::Eval(*arg));
    }
    ExprNode::IsDistinct {
      left,
      right,
      negated,
    } => {
      task_li.push(Task::IsDistinct(*negated));
      task_li.push(Task::Eval(*right));
      task_li.push(Task::Eval(*left));
    }
    ExprNode::Case { when_li, default } => {
      if when_li.start > when_li.end {
        return Err(Error::InvalidArgument("CASE range is inverted"));
      }
      if when_li.len() % 2 != 0 {
        return Err(Error::InvalidArgument("CASE arms must be pairs"));
      }
      if when_li.is_empty() {
        task_li.push(Task::Eval(*default));
      } else {
        task_li.push(Task::CaseTest {
          when_li: when_li.clone(),
          default: *default,
          pos: 0,
        });
        task_li.push(Task::Eval(arg_at(ir, when_li.start)?));
      }
    }
    ExprNode::Coalesce(arg_li) => {
      if arg_li.start > arg_li.end {
        return Err(Error::InvalidArgument("COALESCE range is inverted"));
      }
      if arg_li.is_empty() {
        val_li.push(Datum::Null);
      } else {
        task_li.push(Task::Coalesce {
          arg_li: arg_li.clone(),
          pos: 0,
        });
        task_li.push(Task::Eval(arg_at(ir, arg_li.start)?));
      }
    }
    ExprNode::NullIf(left, right) => {
      task_li.push(Task::NullIf);
      task_li.push(Task::Eval(*right));
      task_li.push(Task::Eval(*left));
    }
    ExprNode::Cast { arg, to } => {
      task_li.push(Task::Cast(*to));
      task_li.push(Task::Eval(*arg));
    }
    ExprNode::FuncCall { id, arg_li } => {
      if arg_li.start > arg_li.end {
        return Err(Error::InvalidArgument("function range is inverted"));
      }
      let arg_len = arg_li.end - arg_li.start;
      if arg_len == 0 {
        val_li.push(func_call::call(*id, &[], ctx)?);
      } else {
        task_li.push(Task::Func { id: *id, arg_len });
        let mut index = arg_li.end;
        while index > arg_li.start {
          index -= 1;
          task_li.push(Task::Eval(arg_at(ir, index)?));
        }
      }
    }
  }
  Ok(())
}

/// Three-valued `AND`.
fn and_value<'a>(left: Datum<'a>, right: Datum<'a>) -> Datum<'a> {
  match (left, right) {
    (Datum::Bool(false), _) | (_, Datum::Bool(false)) => Datum::Bool(false),
    (Datum::Bool(true), Datum::Bool(true)) => Datum::Bool(true),
    _ => Datum::Null,
  }
}

/// Validates the right operand before combining an `AND`.
fn and_checked<'a>(left: Datum<'a>, right: Datum<'a>) -> Result<Datum<'a>> {
  match right {
    Datum::Bool(_) | Datum::Null => Ok(and_value(left, right)),
    other => Err(Error::TypeMismatch {
      expected: "bool",
      actual: ops::type_name(other),
    }),
  }
}

/// Validates the right operand before combining an `OR`.
fn or_checked<'a>(left: Datum<'a>, right: Datum<'a>) -> Result<Datum<'a>> {
  match right {
    Datum::Bool(_) | Datum::Null => Ok(or_value(left, right)),
    other => Err(Error::TypeMismatch {
      expected: "bool",
      actual: ops::type_name(other),
    }),
  }
}

/// Coarse wall-clock timestamp in microseconds.
fn coarse_now_micros() -> i64 {
  i64::try_from(Clock::now_since_epoch().as_micros()).unwrap_or(i64::MAX)
}

/// Three-valued `OR`.
fn or_value<'a>(left: Datum<'a>, right: Datum<'a>) -> Datum<'a> {
  match (left, right) {
    (Datum::Bool(true), _) | (_, Datum::Bool(true)) => Datum::Bool(true),
    (Datum::Bool(false), Datum::Bool(false)) => Datum::Bool(false),
    _ => Datum::Null,
  }
}

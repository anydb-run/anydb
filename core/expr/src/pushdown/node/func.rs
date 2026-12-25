//! Built-in function classification.

use core::ops::Range;

use anydb_base::SqlType;
use smallvec::SmallVec;

use super::{
  super::{
    CollationHint, ParamValue, PushdownGuard, SchemaHint, TiKvPushdownPolicy,
    kind::{
      comparison_class, is_float, is_integer, is_signed_integer, is_text, is_unsigned_integer,
      merge_bound, merge_collation, merge_kind, same_integer_sign,
    },
  },
  NodeInfo, child_info, neg_abs_policy,
};
use crate::{
  eval::EvalPolicy,
  func::FuncId,
  ir::{ExprId, ExprIr, ExprNode},
};

/// Facts for a built-in function call.
pub(super) fn func_info(
  id: FuncId,
  arg_li: Range<u32>,
  ir: &ExprIr<'_>,
  memo: &[Option<NodeInfo>],
  hint: &SchemaHint<'_>,
  eval_policy: EvalPolicy,
) -> NodeInfo {
  let mut base = TiKvPushdownPolicy::ExactPushable;
  let mut collation = CollationHint::C;
  let mut numeric_prec = None;
  let mut numeric_scale = None;
  let mut prec_seen = false;
  let mut scale_seen = false;
  let mut arg_info_li: SmallVec<[NodeInfo; 8]> = SmallVec::new();
  if let Some(arg_li) = ir.arg_slice(arg_li.clone()) {
    for expr_id in arg_li {
      let child = child_info(memo, *expr_id);
      arg_info_li.push(child);
      base = base.merge(child.policy);
      collation = merge_collation(collation, child.collation);
      numeric_prec = merge_bound(numeric_prec, child.numeric_prec, child.kind, &mut prec_seen);
      numeric_scale = merge_bound(
        numeric_scale,
        child.numeric_scale,
        child.kind,
        &mut scale_seen,
      );
    }
  }
  let literal_ok = match id {
    FuncId::Substr | FuncId::Substring => {
      substring_args_exact(&arg_info_li, eval_policy, ir, hint, arg_li.clone())
    }
    FuncId::RegexpReplace => regexp_replace_args_exact(ir, hint, eval_policy, arg_li),
    FuncId::DateTruncTs | FuncId::ExtractTs => {
      temporal_ts_args_exact(id, &arg_info_li, ir, hint, eval_policy, arg_li)
    }
    _ => true,
  };
  let (policy, kind) = func_class(id, &arg_info_li, base, collation, eval_policy, literal_ok);
  // `ExtractTs` lowers to `DECIMAL(2, 0)` over plain microsecond timestamps;
  // `DateTruncTs` returns a plain `timestamp` with no decimal bounds.
  let (numeric_prec, numeric_scale) = match id {
    FuncId::ExtractTs => (Some(2), Some(0)),
    FuncId::DateTruncTs => (None, None),
    _ => (numeric_prec, numeric_scale),
  };
  NodeInfo {
    policy,
    kind: Some(kind),
    collation,
    numeric_prec,
    numeric_scale,
    // A function result can end in an unescaped `\`, so a LIKE pattern built
    // from it must stay local.
    tail_escape: true,
  }
}

/// Classifies one built-in with the facts of its arguments.
fn func_class(
  id: FuncId,
  arg_li: &[NodeInfo],
  base: TiKvPushdownPolicy,
  collation: CollationHint,
  eval_policy: EvalPolicy,
  literal_ok: bool,
) -> (TiKvPushdownPolicy, SqlType) {
  let local = TiKvPushdownPolicy::LocalOnly;
  if is_vector_func(id) {
    if !vector_arg_ok(id, arg_li) {
      return (local, id.signature().ret);
    }
    return (base.merge(vector_guard(id)), id.signature().ret);
  }
  match id {
    FuncId::Like => {
      let safe = arg_li.len() == 2
        && arg_li.iter().all(|info| is_text(info.kind))
        && collation == CollationHint::C
        && arg_li.get(1).is_none_or(|info| !info.tail_escape)
        && !eval_policy.empty_str_is_null;
      (if safe { base } else { local }, SqlType::Bool)
    }
    // TiKV 9 has no case-insensitive `LikeSig` equivalent.
    FuncId::LikeInsensitive => (local, SqlType::Bool),
    // `concat` skips NULL, while TiKV's `Concat` propagates it.
    FuncId::Concat => (local, SqlType::Text),
    FuncId::Abs => {
      let Some(child) = arg_li.first().copied() else {
        return (local, SqlType::AnyElement);
      };
      let kind = child.kind.unwrap_or(SqlType::AnyElement);
      // `abs` keeps the operand type; NULL input stays NULL on both sides.
      let policy = if eval_policy.overflow_saturate {
        local
      } else {
        neg_abs_policy(child, base)
      };
      (policy, kind)
    }
    // TiKV skips NULL operands instead of propagating them.
    FuncId::Greatest | FuncId::Least => (local, SqlType::AnyElement),
    FuncId::Mod => mod_policy(arg_li, base, eval_policy),
    // `ceil`, `ceiling`, `floor` and one-argument `round` map exactly onto
    // TiKV's real signatures. `trunc` needs a second scale argument, and the
    // remaining math built-ins disagree on domain errors or return types.
    FuncId::Ceil | FuncId::Ceiling | FuncId::Floor | FuncId::Round => math_policy(arg_li, base),
    FuncId::Trunc
    | FuncId::Sqrt
    | FuncId::Exp
    | FuncId::Log10
    | FuncId::Sign
    | FuncId::Power
    | FuncId::Pow => (local, SqlType::Float8),
    // TiKV `BitLength` takes bytes and returns byte length times eight, which
    // matches the local octet semantics for text and bytea.
    FuncId::BitLength => {
      let safe = arg_li.len() == 1
        && arg_li
          .first()
          .is_some_and(|info| is_text(info.kind) || info.kind == Some(SqlType::Bytea));
      (if safe { base } else { local }, SqlType::Int4)
    }
    // TiKV's `Lower` and `Upper` signatures are identity no-ops over binary
    // strings, so case folding must always stay local.
    FuncId::Lower | FuncId::Upper => (local, SqlType::Text),
    // TiKV's `Rtrim` removes only trailing ASCII spaces and propagates NULL,
    // which matches PostgreSQL's single-argument `rtrim` under the C collation.
    FuncId::Rtrim => {
      let safe = arg_li.len() == 1
        && arg_li.first().is_some_and(|info| is_text(info.kind))
        && collation == CollationHint::C
        && !eval_policy.empty_str_is_null;
      (if safe { base } else { local }, SqlType::Text)
    }
    // `length` and its aliases count characters, matching TiKV's UTF-8
    // `CharLengthUtf8`; an empty string cannot become `NULL`.
    FuncId::Length | FuncId::CharLength | FuncId::CharacterLength => {
      let safe = arg_li.len() == 1
        && arg_li.first().is_some_and(|info| is_text(info.kind))
        && !eval_policy.empty_str_is_null;
      (if safe { base } else { local }, SqlType::Int4)
    }
    // `octet_length` counts bytes and accepts both text and binary strings.
    FuncId::OctetLength => {
      let safe = arg_li.len() == 1
        && arg_li.first().is_some_and(|info| match info.kind {
          Some(SqlType::Bytea) => true,
          kind => is_text(kind) && !eval_policy.empty_str_is_null,
        });
      (if safe { base } else { local }, SqlType::Int4)
    }
    // PostgreSQL clamps a negative start differently from MySQL, so only a
    // positive literal start with a non-negative literal length is exact.
    FuncId::Substr | FuncId::Substring => (if literal_ok { base } else { local }, SqlType::Text),
    // `position` and `strpos` locate a byte substring under the C collation.
    FuncId::Position | FuncId::Strpos => {
      let safe = arg_li.len() == 2
        && arg_li.iter().all(|info| is_text(info.kind))
        && collation == CollationHint::C
        && !eval_policy.empty_str_is_null;
      (if safe { base } else { local }, SqlType::Int4)
    }
    // TiKV replaces every match by default while PostgreSQL replaces the first
    // one; an anchored pattern has at most one match, and the literal checks
    // keep TiKV's replacement parser and capture errors equivalent.
    FuncId::RegexpReplace => {
      let safe = arg_li.len() == 3
        && arg_li.iter().all(|info| is_text(info.kind))
        && collation == CollationHint::C
        && !eval_policy.empty_str_is_null
        && literal_ok;
      (if safe { base } else { local }, SqlType::Text)
    }
    // `crc32` hashes the same bytes, but TiKV returns a signed 64-bit value
    // while the local result is `int4`, so the signatures do not match.
    FuncId::Crc32 => (local, SqlType::Int4),
    // Fixed-width `timestamp without time zone` units lower to exact TiKV
    // integer arithmetic; session-zone and calendar units stay local.
    FuncId::DateTruncTs | FuncId::ExtractTs => {
      (if literal_ok { base } else { local }, id.signature().ret)
    }
    FuncId::DateTrunc
    | FuncId::DateTruncTz
    | FuncId::DateTruncInterval
    | FuncId::DatePart
    | FuncId::DatePartTs
    | FuncId::Extract => (local, id.signature().ret),
    _ => (local, id.signature().ret),
  }
}

/// Fixed-width clock units lowered for `DateTruncTs` over microsecond storage.
const DATE_TRUNC_TS_UNIT_LI: &[(&str, i64)] = &[
  ("microsecond", 1),
  ("millisecond", 1_000),
  ("second", 1_000_000),
  ("minute", 60_000_000),
  ("hour", 3_600_000_000),
  ("day", 86_400_000_000),
];

/// Integer-valued units lowered for `ExtractTs` over microsecond storage.
const EXTRACT_TS_UNIT_LI: &[(&str, i64, i64)] =
  &[("minute", 60_000_000, 60), ("hour", 3_600_000_000, 24)];

/// Microsecond width of a `DateTruncTs` unit eligible for TiKV integer lowering.
pub fn date_trunc_ts_unit_micro(unit: &str) -> Option<i64> {
  let singular = unit.strip_suffix(['s', 'S']).unwrap_or(unit);
  DATE_TRUNC_TS_UNIT_LI
    .iter()
    .find_map(|&(name, micro)| singular.eq_ignore_ascii_case(name).then_some(micro))
}

/// `(unit_micro, modulo)` of an `ExtractTs` unit eligible for TiKV integer lowering.
pub fn extract_ts_unit_spec(unit: &str) -> Option<(i64, i64)> {
  let singular = unit.strip_suffix(['s', 'S']).unwrap_or(unit);
  EXTRACT_TS_UNIT_LI
    .iter()
    .find_map(|&(name, micro, modulo)| {
      singular
        .eq_ignore_ascii_case(name)
        .then_some((micro, modulo))
    })
}

/// Whether `DateTruncTs` or `ExtractTs` carries a supported constant unit and
/// a plain microsecond `timestamp` operand.
fn temporal_ts_args_exact(
  id: FuncId,
  arg_li: &[NodeInfo],
  ir: &ExprIr<'_>,
  hint: &SchemaHint<'_>,
  eval_policy: EvalPolicy,
  arg_range: Range<u32>,
) -> bool {
  if arg_li.len() != 2
    || arg_li
      .get(1)
      .is_none_or(|info| info.kind != Some(SqlType::Timestamp))
  {
    return false;
  }
  let Some(arg_id_li) = ir.arg_slice(arg_range) else {
    return false;
  };
  let Some(unit) = text_literal_value(ir, arg_id_li[0], hint, eval_policy) else {
    return false;
  };
  match id {
    FuncId::DateTruncTs => date_trunc_ts_unit_micro(unit).is_some(),
    FuncId::ExtractTs => extract_ts_unit_spec(unit).is_some(),
    _ => false,
  }
}

/// Whether `substr`/`substring` arguments stay inside the PostgreSQL domain.
///
/// TiKV follows MySQL, where a negative start counts from the end and a
/// negative length is accepted; PostgreSQL clamps the start and rejects a
/// negative length. Only constant arguments inside the shared domain are exact.
fn substring_args_exact(
  arg_li: &[NodeInfo],
  eval_policy: EvalPolicy,
  ir: &ExprIr<'_>,
  hint: &SchemaHint<'_>,
  arg_range: Range<u32>,
) -> bool {
  if eval_policy.empty_str_is_null
    || !matches!(arg_li.len(), 2 | 3)
    || !arg_li.first().is_some_and(|info| is_text(info.kind))
  {
    return false;
  }
  let Some(arg_id_li) = ir.arg_slice(arg_range) else {
    return false;
  };
  let Some(start) = arg_id_li
    .get(1)
    .and_then(|id| int_literal_value(ir, *id, hint))
  else {
    return false;
  };
  if start < 1 {
    return false;
  }
  match arg_id_li.get(2) {
    Some(len_id) => int_literal_value(ir, *len_id, hint).is_some_and(|len| len >= 0),
    None => true,
  }
}

/// Whether `regexp_replace` literals have identical TiKV and PostgreSQL semantics.
fn regexp_replace_args_exact(
  ir: &ExprIr<'_>,
  hint: &SchemaHint<'_>,
  eval_policy: EvalPolicy,
  arg_range: Range<u32>,
) -> bool {
  let Some(arg_id_li) = ir.arg_slice(arg_range) else {
    return false;
  };
  if arg_id_li.len() != 3 {
    return false;
  }
  let Some(pattern) = text_literal_value(ir, arg_id_li[1], hint, eval_policy) else {
    return false;
  };
  let Some(replacement) = text_literal_value(ir, arg_id_li[2], hint, eval_policy) else {
    return false;
  };
  regexp_replace_literal_safe(pattern, replacement)
}

/// Reads a text literal from a direct node or a bound parameter slot.
///
/// A parameter value is accepted only when its declared hint is a text type
/// and its bound value is exactly `ParamValue::Text`; runtime parameters,
/// mistyped values and Oracle-style empty-string folding stay local.
fn text_literal_value<'a>(
  ir: &ExprIr<'a>,
  id: ExprId,
  hint: &SchemaHint<'a>,
  eval_policy: EvalPolicy,
) -> Option<&'a str> {
  match ir.node(id)? {
    ExprNode::Text(text) => Some(text),
    ExprNode::Param(slot) => {
      let param_hint = hint.param(*slot)?;
      if !is_text(Some(param_hint.kind)) {
        return None;
      }
      let ParamValue::Text(text) = hint.param_value(*slot)? else {
        return None;
      };
      if eval_policy.empty_str_is_null && text.is_empty() {
        return None;
      }
      Some(text)
    }
    _ => None,
  }
}

/// Checks anchored patterns and simple templates across both regex engines.
fn regexp_replace_literal_safe(pattern: &str, replacement: &str) -> bool {
  let Ok(regex) = regex::Regex::new(pattern) else {
    return false;
  };
  if !pattern.starts_with('^') || pattern.contains('\n') || has_top_level_alternation(pattern) {
    return false;
  }
  if !pattern_flags_safe(pattern) {
    return false;
  }
  let mut reference_li = SmallVec::<[u8; 4]>::new();
  let mut chars = replacement.chars();
  while let Some(ch) = chars.next() {
    if ch != '\\' {
      continue;
    }
    match chars.next() {
      Some('\\') => {}
      Some(digit @ '1'..='9') => reference_li.push(digit as u8 - b'0'),
      _ => return false,
    }
  }
  let group_cnt = regex.captures_len().saturating_sub(1);
  if reference_li
    .iter()
    .any(|digit| usize::from(*digit) > group_cnt)
  {
    return false;
  }
  if reference_li.is_empty() {
    return true;
  }
  // TiKV errors on a non-participating capture group while PostgreSQL expands
  // it as empty; only a single mandatory group one is proven equivalent.
  regex.captures_len() == 2
    && reference_li.iter().all(|digit| *digit == 1)
    && capture_group_mandatory(pattern)
}

/// Whether an unescaped `|` appears outside every group and character class.
fn has_top_level_alternation(pattern: &str) -> bool {
  let bytes = pattern.as_bytes();
  let mut depth = 0_u32;
  let mut index = 0;
  while index < bytes.len() {
    match bytes[index] {
      b'\\' => index += 2,
      b'[' => {
        index += 1;
        while index < bytes.len() && bytes[index] != b']' {
          if bytes[index] == b'\\' {
            index += 1;
          }
          index += 1;
        }
        index += 1;
      }
      b'(' => {
        depth = depth.saturating_add(1);
        index += 1;
      }
      b')' => {
        depth = depth.saturating_sub(1);
        index += 1;
      }
      b'|' if depth == 0 => return true,
      _ => index += 1,
    }
  }
  false
}

/// Rejects inline regex flags and lookaround groups TiKV cannot compile.
fn pattern_flags_safe(pattern: &str) -> bool {
  let bytes = pattern.as_bytes();
  let mut index = 0;
  while index + 1 < bytes.len() {
    match bytes[index] {
      b'\\' => index += 2,
      b'[' => {
        index += 1;
        while index < bytes.len() && bytes[index] != b']' {
          if bytes[index] == b'\\' {
            index += 1;
          }
          index += 1;
        }
        index += 1;
      }
      b'(' if bytes[index + 1] == b'?' && bytes.get(index + 2) != Some(&b':') => {
        return false;
      }
      _ => index += 1,
    }
  }
  true
}

/// Whether the pattern's sole capture group always participates in a match.
fn capture_group_mandatory(pattern: &str) -> bool {
  struct CaptureGroup {
    end: usize,
    noncapturing: bool,
    parent: Option<usize>,
    optional: bool,
    has_alt: bool,
  }
  let bytes = pattern.as_bytes();
  let mut group_li: Vec<CaptureGroup> = Vec::new();
  let mut stack: Vec<usize> = Vec::new();
  let mut capture_index = None;
  let mut index = 0;
  while index < bytes.len() {
    match bytes[index] {
      b'\\' => index += 2,
      b'[' => {
        index += 1;
        while index < bytes.len() && bytes[index] != b']' {
          if bytes[index] == b'\\' {
            index += 1;
          }
          index += 1;
        }
        index += 1;
      }
      b'(' => {
        let noncapturing =
          bytes.get(index + 1) == Some(&b'?') && bytes.get(index + 2) == Some(&b':');
        if !noncapturing && capture_index.is_none() {
          capture_index = Some(group_li.len());
        }
        let parent = stack.last().copied();
        group_li.push(CaptureGroup {
          end: index,
          noncapturing,
          parent,
          optional: false,
          has_alt: false,
        });
        stack.push(group_li.len() - 1);
        index += if noncapturing { 3 } else { 1 };
      }
      b')' => {
        if let Some(group) = stack.pop() {
          let after = &bytes[index + 1..];
          let optional = matches!(after.first(), Some(b'?' | b'*'))
            || (after.first() == Some(&b'{')
              && after
                .iter()
                .position(|byte| *byte == b'}')
                .map(|end| &after[1..end])
                .and_then(|inner| inner.split(|byte| *byte == b',').next())
                .is_some_and(|min| min.trim_ascii() == b"0".as_slice()));
          let capture_group = &mut group_li[group];
          capture_group.end = index;
          capture_group.optional = optional;
        }
        index += 1;
      }
      b'|' => {
        if let Some(&top) = stack.last() {
          group_li[top].has_alt = true;
        }
        index += 1;
      }
      _ => index += 1,
    }
  }
  let Some(capture) = capture_index else {
    return false;
  };
  if capture >= group_li.len() || group_li[capture].noncapturing || group_li[capture].optional {
    return false;
  }
  let mut parent = group_li[capture].parent;
  while let Some(group) = parent {
    let CaptureGroup {
      end: _,
      noncapturing: _,
      parent: next_parent,
      optional,
      has_alt,
    } = group_li[group];
    if optional || has_alt {
      return false;
    }
    parent = next_parent;
  }
  true
}

/// Integer value of a literal node or a bound integer parameter slot,
/// looking through a widening cast.
///
/// A parameter value must match its declared integer family exactly; decimal
/// strings and mismatched families are rejected instead of being parsed.
fn int_literal_value(ir: &ExprIr<'_>, id: ExprId, hint: &SchemaHint<'_>) -> Option<i64> {
  match ir.node(id)? {
    ExprNode::Int1(value) => Some(i64::from(*value)),
    ExprNode::Int2(value) => Some(i64::from(*value)),
    ExprNode::Int4(value) => Some(i64::from(*value)),
    ExprNode::Int8(value) => Some(*value),
    ExprNode::Uint1(value) => Some(i64::from(*value)),
    ExprNode::Uint2(value) => Some(i64::from(*value)),
    ExprNode::Uint4(value) => Some(i64::from(*value)),
    ExprNode::Uint8(value) => i64::try_from(*value).ok(),
    ExprNode::Cast { arg, .. } => int_literal_value(ir, *arg, hint),
    ExprNode::Param(slot) => {
      let param_hint = hint.param(*slot)?;
      if !param_hint.is_numeric_pushable() {
        return None;
      }
      match hint.param_value(*slot)? {
        ParamValue::Int(value) if is_signed_integer(Some(param_hint.kind)) => Some(value),
        ParamValue::Uint(value) if is_unsigned_integer(Some(param_hint.kind)) => {
          i64::try_from(value).ok()
        }
        _ => None,
      }
    }
    _ => None,
  }
}

/// Whether `id` is one of the vector distance built-ins.
fn is_vector_func(id: FuncId) -> bool {
  matches!(
    id,
    FuncId::VecL1Distance
      | FuncId::VecL2Distance
      | FuncId::VecCosineDistance
      | FuncId::VecNegativeInnerProduct
      | FuncId::VecL2Norm
      | FuncId::VecDims
  )
}

/// Whether every vector argument has the exact expected arity and type.
fn vector_arg_ok(id: FuncId, arg_li: &[NodeInfo]) -> bool {
  arg_li.len() == id.signature().arg_li.len()
    && arg_li.iter().all(|info| info.kind == Some(SqlType::Vector))
}

/// Guard required by one vector built-in.
fn vector_guard(id: FuncId) -> TiKvPushdownPolicy {
  match id {
    // `f32` accumulation can overflow to infinity even for finite inputs, and
    // TiKV maps a non-finite `f64` result to SQL `NULL`.
    FuncId::VecL1Distance | FuncId::VecL2Distance | FuncId::VecNegativeInnerProduct => {
      TiKvPushdownPolicy::GuardPushable(PushdownGuard::SAFE_FLOAT_ARITH)
    }
    FuncId::VecCosineDistance => TiKvPushdownPolicy::GuardPushable(
      PushdownGuard::NON_ZERO_VECTOR | PushdownGuard::SAFE_FLOAT_ARITH,
    ),
    // `f64` accumulation cannot overflow for representable dimensions.
    _ => TiKvPushdownPolicy::ExactPushable,
  }
}

/// Policy for `mod(a, b)`.
fn mod_policy(
  arg_li: &[NodeInfo],
  base: TiKvPushdownPolicy,
  eval_policy: EvalPolicy,
) -> (TiKvPushdownPolicy, SqlType) {
  let [left, right] = arg_li else {
    return (TiKvPushdownPolicy::LocalOnly, SqlType::AnyElement);
  };
  // Overflow and division by zero follow the host dialect policy.
  if eval_policy.overflow_saturate {
    return (TiKvPushdownPolicy::LocalOnly, SqlType::AnyElement);
  }
  let kind = merge_kind(left.kind, right.kind).unwrap_or(SqlType::AnyElement);
  // TiKV picks one typed signature from the first operand, so both operands
  // must share a comparison class.
  if comparison_class(left.kind).is_none()
    || comparison_class(left.kind) != comparison_class(right.kind)
  {
    return (TiKvPushdownPolicy::LocalOnly, kind);
  }
  if is_float(Some(kind)) {
    // PostgreSQL has no floating-point modulo overload.
    return (TiKvPushdownPolicy::LocalOnly, kind);
  }
  if kind == SqlType::Numeric {
    // TiKV turns a division-by-zero into a warning that yields NULL, so only
    // a dialect with the same NULL semantics may push a `numeric` remainder.
    return if eval_policy.div_by_zero_null && left.numeric_safe() && right.numeric_safe() {
      (
        base.merge(TiKvPushdownPolicy::GuardPushable(
          PushdownGuard::SAFE_NUMERIC,
        )),
        kind,
      )
    } else {
      (TiKvPushdownPolicy::LocalOnly, kind)
    };
  }
  if eval_policy.div_by_zero_null {
    return (TiKvPushdownPolicy::LocalOnly, kind);
  }
  if is_integer(left.kind) && is_integer(right.kind) && same_integer_sign(left.kind, right.kind) {
    return (
      base.merge(TiKvPushdownPolicy::GuardPushable(
        PushdownGuard::SAFE_INTEGER_DIV | PushdownGuard::SAFE_INTEGER_ARITH,
      )),
      kind,
    );
  }
  (TiKvPushdownPolicy::LocalOnly, kind)
}

/// Policy for the float-only math built-ins with an exact TiKV signature.
fn math_policy(arg_li: &[NodeInfo], base: TiKvPushdownPolicy) -> (TiKvPushdownPolicy, SqlType) {
  // Every TiKV signature here takes exactly one real operand. `round` with a
  // scale argument uses a different TiKV signature and stays local.
  if arg_li.len() != 1 || !arg_li.iter().all(|info| is_float(info.kind)) {
    return (TiKvPushdownPolicy::LocalOnly, SqlType::Float8);
  }
  (
    base.merge(TiKvPushdownPolicy::GuardPushable(
      PushdownGuard::NON_NAN_FLOAT | PushdownGuard::SAFE_FLOAT_ARITH,
    )),
    SqlType::Float8,
  )
}

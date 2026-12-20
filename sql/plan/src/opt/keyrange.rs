//! SARGable predicate extraction and Mode A key-range clamping.
//!
//! TiKV stores a Mode A row under `0x04 || u64_be(scope_id) || row`. The
//! optimizer must therefore intersect every pruned range with that scope
//! prefix, and register the virtual `SCOPE_COL_ID`. For `TableScan`,
//! `SCOPE_COL_ID` leads the common handle; for `IndexScan`, wire builders place
//! `SCOPE_COL_ID` at key column index 0 and omit it from `primary_column_ids`.

use core::{cmp::Ordering, mem};
use std::{borrow::Cow, str};

use anydb_base::{ColId, KeyBound, KeyRange, ScopeId, SqlType, strinc};
use anydb_expr::{BinaryOp, ExprId, ExprNode, ParamValue};
use anydb_tuple::{
  INT_TAG, UINT_TAG, decode_i64, encode_i64, encode_key, encode_scope_datum, scope_prefix_range,
};
pub use anydb_tuple::{SCOPE_UPPER_TAG, UINT_TAG as SCOPE_KEY_PREFIX};

mod extract;
mod value;

use extract::{PruneKey, intersect_range, next_fixed_tail_key, range_expr};
use value::{
  is_fixed_tail_type, is_int_type, is_uint_type, key_datum, literal_value, lower_cmp, overlaps,
  signed_int_rank, signed_max, unsigned_int_rank, unsigned_max, upper_cmp,
};

use crate::{
  Result,
  ir::{BoundValue, PlanRef, Slot},
};

/// Virtual column carrying the Mode A scope in a decoded common handle.
pub const SCOPE_COL_ID: ColId = ColId(0);

/// An `IN` list at or above this many `OR` leaves becomes a runtime Bloom hint.
pub(crate) const OR_CHAIN_LIMIT: usize = 128;
/// Width of one tagged fixed-width key column: one tag byte plus `u64`.
const FIXED_KEY_LEN: usize = 1 + mem::size_of::<u64>();

/// Encoded prefix shared by every row of one Mode A scope.
pub fn scope_prefix(scope_id: ScopeId) -> Vec<u8> {
  encode_scope_datum(scope_id.get()).to_vec()
}

/// Half-open key range holding every row of one Mode A scope.
pub fn scope_range(scope_id: ScopeId) -> KeyRange {
  scope_prefix_range(scope_id.get())
}

/// Intersects one range with the Mode A scope, dropping empty results.
pub fn clamp_range(range: &KeyRange, scope_id: ScopeId) -> Option<KeyRange> {
  let scope = scope_range(scope_id);
  let begin = max_lower(range.begin.clone(), scope.begin);
  let end = min_upper(range.end.clone(), scope.end);
  let clamped = KeyRange { begin, end };
  (!clamped.is_empty()).then_some(clamped)
}

/// Orders two lower bounds and returns the tighter endpoint.
pub fn max_lower(left: KeyBound, right: KeyBound) -> KeyBound {
  if lower_cmp(&left, &right) == Ordering::Less {
    right
  } else {
    left
  }
}

/// Orders two upper bounds and returns the tighter endpoint.
pub fn min_upper(left: KeyBound, right: KeyBound) -> KeyBound {
  if upper_cmp(&left, &right) == Ordering::Greater {
    right
  } else {
    left
  }
}

/// Prepends an enclosing key prefix to one raw key fragment.
pub fn prefix_key(prefix: &[u8], key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(prefix.len().saturating_add(key.len()));
  out.extend_from_slice(prefix);
  out.extend_from_slice(key);
  out
}

/// Prepends an enclosing key prefix to one bounded endpoint.
pub fn prefix_bound(prefix: &[u8], bound: KeyBound) -> KeyBound {
  match bound {
    KeyBound::Unbounded => KeyBound::Unbounded,
    KeyBound::Included(key) => KeyBound::Included(prefix_key(prefix, &key)),
    KeyBound::Excluded(key) => KeyBound::Excluded(prefix_key(prefix, &key)),
  }
}

/// Whether two types share the family whose equality is value-preserving.
pub fn same_type_family(left: SqlType, right: SqlType) -> bool {
  if left == right {
    return true;
  }
  let int_pair = matches!(
    left,
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Int128
  ) && matches!(
    right,
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Int128
  );
  let text_pair = matches!(left, SqlType::Text | SqlType::Varchar | SqlType::Name)
    && matches!(right, SqlType::Text | SqlType::Varchar | SqlType::Name);
  int_pair || text_pair
}

/// Peels a chain of value- and order-preserving casts from a column expression.
///
/// Returns the innermost non-cast expression, or `None` when a cast could
/// change value or ordering.
pub fn strip_lossless_cast(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<ExprId> {
  while let Some(node) = plan.expr.node(expr) {
    match node {
      ExprNode::Cast { arg, to, type_mod } => {
        let from_ty = plan.expr_ty(*arg).sql_type;
        if is_lossless_widening_cast(from_ty, *to, *type_mod) {
          expr = *arg;
        } else {
          return None;
        }
      }
      _ => return Some(expr),
    }
  }
  None
}

/// Extracts a text literal through only byte-preserving text casts.
pub fn literal_text<'a>(plan: &'a PlanRef<'_>, mut expr: ExprId) -> Option<&'a str> {
  loop {
    match plan.expr.node(expr)? {
      ExprNode::Text(text) => return Some(text),
      ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
        Slot::Literal(BoundValue::Text(text)) => return Some(text.as_str()),
        _ => return None,
      },
      ExprNode::Cast { arg, to, type_mod } => {
        let from_ty = plan.expr_ty(*arg).sql_type;
        if is_lossless_text_cast(from_ty, *to, *type_mod) {
          expr = *arg;
        } else {
          return None;
        }
      }
      _ => return None,
    }
  }
}

/// Registers the virtual scope column at position zero.
///
/// For `TableScan`, `SCOPE_COL_ID` leads the common row handle; for
/// `IndexScan`, the DAG wire builder promotes `SCOPE_COL_ID` to key column
/// index 0 and strips it from `primary_column_ids`.
pub fn register_scope_col(primary_col_id_li: &mut Vec<ColId>, scope_id: Option<ScopeId>) -> usize {
  match scope_id {
    Some(_) => {
      if primary_col_id_li.first() != Some(&SCOPE_COL_ID) {
        primary_col_id_li.insert(0, SCOPE_COL_ID);
      }
      1
    }
    None => 0,
  }
}

/// Number of handle columns after the virtual scope column is registered.
pub fn index_scope_col_len(base_len: u32, scope_id: Option<ScopeId>) -> u32 {
  if scope_id.is_some() {
    base_len.saturating_add(1)
  } else {
    base_len
  }
}

/// One pruned scan: sorted, non-overlapping ranges inside the scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PruneResult {
  /// Extracted ranges. Empty with `full == true` means the predicate is
  /// unsatisfiable; empty with `full == false` means the scan is unprunable.
  pub range_li: Vec<KeyRange>,
  /// Mode A scope that was applied.
  pub scope_id: Option<ScopeId>,
  /// Whether every predicate was SARGable.
  pub full: bool,
}

/// Extracts SARGable ranges from one scan filter.
///
/// `key_slot` is the slot of the primary-key column inside the scan row. The
/// returned ranges are sorted, non-overlapping and clamped to the Mode A
/// scope when the table is shared.
pub fn prune_scan(
  plan: &PlanRef<'_>,
  filter: Option<ExprId>,
  key_slot: u32,
  scope_id: Option<ScopeId>,
) -> Result<PruneResult> {
  prune_scan_with_params(plan, filter, key_slot, scope_id, &[])
}

/// Extracts SARGable ranges while resolving runtime parameter slots.
///
/// Auto-parameterized queries bind plain literals to `$n`, so the splitter
/// must consult the parameter values of the current execution before pruning
/// a primary-key range. A missing or unsupported value falls back to the full
/// scan range rather than narrowing with an unknown bound.
pub fn prune_scan_with_params(
  plan: &PlanRef<'_>,
  filter: Option<ExprId>,
  key_slot: u32,
  scope_id: Option<ScopeId>,
  param_value_li: &[Option<ParamValue<'_>>],
) -> Result<PruneResult> {
  let scope_range = || match scope_id {
    Some(scope) => scope_range(scope),
    None => KeyRange::all(),
  };
  let Some(filter) = filter else {
    return Ok(PruneResult {
      range_li: vec![scope_range()],
      scope_id,
      full: false,
    });
  };
  let key = PruneKey { key_slot, scope_id };
  let Some(out) = range_expr(plan, filter, key, param_value_li)? else {
    return Ok(PruneResult {
      range_li: vec![scope_range()],
      scope_id,
      full: false,
    });
  };
  Ok(PruneResult {
    range_li: normalize(out.range_li),
    scope_id,
    full: out.full,
  })
}


/// Intersects two sorted, normalized range lists with a linear two-pointer
/// merge.
///
/// Both inputs must already satisfy [`normalize`]'s postcondition: ascending
/// lower bounds with no overlapping ranges. The intersection then consumes
/// one endpoint per step instead of comparing every pair.
pub fn intersect_list(left: &[KeyRange], right: &[KeyRange]) -> Vec<KeyRange> {
  let mut out = Vec::new();
  let (mut left_pos, mut right_pos) = (0usize, 0usize);
  while let (Some(left_range), Some(right_range)) = (left.get(left_pos), right.get(right_pos)) {
    if let Some(range) = intersect_range(left_range, right_range) {
      out.push(range);
    }
    match upper_cmp(&left_range.end, &right_range.end) {
      Ordering::Less => left_pos += 1,
      Ordering::Greater => right_pos += 1,
      Ordering::Equal => {
        left_pos += 1;
        right_pos += 1;
      }
    }
  }
  out
}


/// Bounds of one comparison predicate in column-key space.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnRange {
  /// The predicate is unsatisfiable (a strict bound at the domain maximum).
  Empty,
  /// Column-local endpoints before any enclosing prefix is applied.
  Bounds { begin: KeyBound, end: KeyBound },
}

/// Advances one encoded key column the way a strict endpoint must.
///
/// Integer columns advance in their logical domain and re-encode, so a tagged
/// key whose payload ends in `0xFF` is never truncated by `strinc`. Other
/// key-column encodings advance to their memcomparable prefix successor.
pub fn key_successor(col_ty: SqlType, key: &[u8]) -> Option<Vec<u8>> {
  if is_int_type(col_ty) {
    if key.len() != FIXED_KEY_LEN || key.first() != Some(&INT_TAG) {
      return None;
    }
    let value = decode_i64(&key[1..]).ok()?;
    if i128::from(value) >= signed_max(col_ty)? {
      return None;
    }
    let next = value.checked_add(1)?;
    let mut out = Vec::with_capacity(FIXED_KEY_LEN);
    out.push(INT_TAG);
    out.extend_from_slice(&encode_i64(next));
    return Some(out);
  }
  if is_uint_type(col_ty) {
    if key.len() != FIXED_KEY_LEN || key.first() != Some(&UINT_TAG) {
      return None;
    }
    let value = u64::from_be_bytes(key[1..].try_into().ok()?);
    if u128::from(value) >= unsigned_max(col_ty)? {
      return None;
    }
    let next = value.checked_add(1)?;
    let mut out = Vec::with_capacity(FIXED_KEY_LEN);
    out.push(UINT_TAG);
    out.extend_from_slice(&next.to_be_bytes());
    return Some(out);
  }
  if is_fixed_tail_type(col_ty) {
    return (key.len() == FIXED_KEY_LEN)
      .then(|| next_fixed_tail_key(key))
      .flatten();
  }
  strinc(key)
}



/// Builds the canonical bounds of one comparison over an already-encoded key
/// column, without any enclosing prefix.
///
/// Returns `None` when `op` is not one of `=`, `<`, `<=`, `>`, `>=`.
pub fn comparison_column_range(
  col_ty: SqlType,
  encoded_col: &[u8],
  op: BinaryOp,
) -> Option<ColumnRange> {
  let successor = || key_successor(col_ty, encoded_col);
  Some(match op {
    BinaryOp::Eq => ColumnRange::Bounds {
      begin: KeyBound::Included(encoded_col.to_vec()),
      end: successor().map_or(KeyBound::Unbounded, KeyBound::Excluded),
    },
    BinaryOp::Lt => ColumnRange::Bounds {
      begin: KeyBound::Unbounded,
      end: KeyBound::Excluded(encoded_col.to_vec()),
    },
    BinaryOp::Le => ColumnRange::Bounds {
      begin: KeyBound::Unbounded,
      end: successor().map_or(KeyBound::Unbounded, KeyBound::Excluded),
    },
    BinaryOp::Gt => match successor() {
      Some(next) => ColumnRange::Bounds {
        begin: KeyBound::Included(next),
        end: KeyBound::Unbounded,
      },
      None => ColumnRange::Empty,
    },
    BinaryOp::Ge => ColumnRange::Bounds {
      begin: KeyBound::Included(encoded_col.to_vec()),
      end: KeyBound::Unbounded,
    },
    _ => return None,
  })
}

/// Advances one raw `IntHandle` key (big-endian `encode_i64`) by one value.
pub fn int_handle_successor(key: &[u8]) -> Option<Vec<u8>> {
  if key.len() != mem::size_of::<u64>() {
    return None;
  }
  let value = decode_i64(key).ok()?;
  let next = value.checked_add(1)?;
  Some(encode_i64(next).to_vec())
}


/// Relationship between a `LIKE` pattern's literal prefix and its match set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LikePrefix<'a> {
  /// A literal prefix followed by one trailing `%`; its range is exact.
  Exact(Cow<'a, str>),
  /// A literal prefix whose range is a necessary condition only.
  Necessary(Cow<'a, str>),
  /// No safe literal prefix can be derived from the pattern.
  Unprunable,
}

/// Key bounds derived from one `LIKE` pattern and how tight they are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LikeRange {
  /// The bounds admit exactly the strings matching the pattern.
  Exact {
    /// Inclusive lower endpoint.
    begin: KeyBound,
    /// Exclusive upper endpoint.
    end: KeyBound,
  },
  /// Every match lies inside the bounds, but extra keys may too.
  Necessary {
    /// Inclusive lower endpoint.
    begin: KeyBound,
    /// Exclusive upper endpoint.
    end: KeyBound,
  },
  /// The pattern cannot yield a safe key range.
  Unprunable,
}

/// Extracts the literal prefix of a `LIKE` pattern, honouring `\` escapes,
/// and reports whether the prefix captures the match set exactly.
///
/// A trailing `%` after the literal prefix is the only wildcard form whose
/// key range is exact; any other pattern only bounds a superset, so the caller
/// must keep the original predicate. A pattern without a literal prefix or
/// with a dangling escape cannot be pruned.
pub fn like_prefix(pattern: &str) -> LikePrefix<'_> {
  let mut owned: Option<String> = None;
  let mut chars = pattern.char_indices().peekable();
  while let Some((index, ch)) = chars.next() {
    if ch == '\\' {
      let Some((_, escaped)) = chars.next() else {
        return LikePrefix::Unprunable;
      };
      if owned.is_none() {
        let mut out = String::with_capacity(pattern.len());
        out.push_str(&pattern[..index]);
        owned = Some(out);
      }
      if let Some(out) = owned.as_mut() {
        out.push(escaped);
      }
      continue;
    }
    if ch == '%' || ch == '_' {
      let exact = ch == '%' && chars.peek().is_none();
      let prefix = match owned {
        Some(out) => Cow::Owned(out),
        None => Cow::Borrowed(&pattern[..index]),
      };
      if prefix.is_empty() {
        return LikePrefix::Unprunable;
      }
      return if exact {
        LikePrefix::Exact(prefix)
      } else {
        LikePrefix::Necessary(prefix)
      };
    }
    if let Some(out) = owned.as_mut() {
      out.push(ch);
    }
  }
  let prefix = match owned {
    Some(out) => Cow::Owned(out),
    None => Cow::Borrowed(pattern),
  };
  if prefix.is_empty() {
    LikePrefix::Unprunable
  } else {
    LikePrefix::Necessary(prefix)
  }
}

/// Builds canonical `LIKE` prefix bounds by mapping raw text bytes through
/// `encode` into one key column.
pub fn like_column_range(pattern: &str, encode: impl Fn(&[u8]) -> Option<Vec<u8>>) -> LikeRange {
  let (prefix, exact) = match like_prefix(pattern) {
    LikePrefix::Exact(prefix) => (prefix, true),
    LikePrefix::Necessary(prefix) => (prefix, false),
    LikePrefix::Unprunable => return LikeRange::Unprunable,
  };
  let Some(lower) = encode(prefix.as_bytes()) else {
    return LikeRange::Unprunable;
  };
  let upper = strinc(prefix.as_bytes()).and_then(|next| encode(&next));
  let exact = exact && upper.is_some();
  let begin = KeyBound::Included(lower);
  let end = upper.map_or(KeyBound::Unbounded, KeyBound::Excluded);
  if exact {
    LikeRange::Exact { begin, end }
  } else {
    LikeRange::Necessary { begin, end }
  }
}


/// Returns the equivalent operator after swapping operands, or `None` when
/// the operator is not commutative.
///
/// `LIKE` is deliberately absent: `pattern LIKE column` is not the same
/// predicate as `column LIKE pattern`.
pub const fn commute_comparison(op: BinaryOp) -> Option<BinaryOp> {
  Some(match op {
    BinaryOp::Eq => BinaryOp::Eq,
    BinaryOp::Lt => BinaryOp::Gt,
    BinaryOp::Le => BinaryOp::Ge,
    BinaryOp::Gt => BinaryOp::Lt,
    BinaryOp::Ge => BinaryOp::Le,
    _ => return None,
  })
}


/// Encodes one literal as a memcomparable key without a scope prefix.
pub fn literal_key_bytes(plan: &PlanRef<'_>, col_ty: SqlType, literal: ExprId) -> Option<Vec<u8>> {
  let value = literal_value(plan, literal, &[])?;
  let datum = key_datum(col_ty, &value)?;
  let mut out = Vec::new();
  encode_key(&datum, &mut out).ok()?;
  Some(out)
}


/// Whether `ty` is a text or bytea column type whose keys preserve LIKE prefixes.
pub const fn is_text_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Char
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Bytea
  )
}


/// Whether `ty` is a character-string type whose casts can change stored bytes.
pub fn is_text_cast_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::Name
  )
}

/// Whether a text cast leaves every string byte-for-byte unchanged.
///
/// Fixed-width `char`/`bpchar` values pad and trim trailing spaces, and `name`
/// truncates values above its limit, so only unmodified casts among `text`,
/// `varchar`, and `name` (and never a length-modified type) stay exact.
pub fn is_lossless_text_cast(from: SqlType, to: SqlType, type_mod: i32) -> bool {
  if type_mod >= 0 || !is_text_cast_type(from) || !is_text_cast_type(to) {
    return false;
  }
  from == to
    || matches!(
      (from, to),
      (
        SqlType::Text | SqlType::Varchar | SqlType::Name,
        SqlType::Text | SqlType::Varchar
      )
    )
}



/// Whether a column-side cast preserves every value and its sort order.
///
/// Only unspecified-width widening between same-signedness integer types and
/// byte-identical text widening qualify; narrowing casts and the trailing-space
/// semantics of `char`/`bpchar` must keep the cast in the residual filter.
pub fn is_lossless_widening_cast(from: SqlType, to: SqlType, type_mod: i32) -> bool {
  if from == SqlType::Unknown || type_mod >= 0 {
    return false;
  }
  if from == to {
    return true;
  }
  if let (Some(from_rank), Some(to_rank)) = (signed_int_rank(from), signed_int_rank(to)) {
    return from_rank < to_rank;
  }
  if let (Some(from_rank), Some(to_rank)) = (unsigned_int_rank(from), unsigned_int_rank(to)) {
    return from_rank < to_rank;
  }
  is_lossless_text_cast(from, to, type_mod)
}

/// Sorts and merges ranges into a non-overlapping sequence.
pub fn normalize(mut range_li: Vec<KeyRange>) -> Vec<KeyRange> {
  range_li.sort_by(|left, right| lower_cmp(&left.begin, &right.begin));
  let mut out: Vec<KeyRange> = Vec::with_capacity(range_li.len());
  for range in range_li {
    let Some(last) = out.last_mut() else {
      out.push(range);
      continue;
    };
    if overlaps(last, &range) {
      if upper_cmp(&range.end, &last.end) == Ordering::Greater {
        last.end = range.end;
      }
    } else {
      out.push(range);
    }
  }
  out
}

//! Precompiled point-probe plans and encoding for primary-key and unique probes.

use std::borrow::Cow;

use anydb_base::{ColId, Datum, OwnedDatum};
use anydb_catalog::{ColumnMeta, HandleLayout, IndexMeta, TableMeta};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_plan::PlanRef;
use anydb_spi_type::SqlType;
use anydb_tuple::{
  ID_LEN, INDEX_TAG, KeyDatum, PREFIX_LEN, TABLE_PREFIX, TupleBuf, encode_date_wire, encode_key,
  record_prefix_arr,
};
use ordkey::encode_i64_arr;
use uuid::Uuid;

use super::{
  super::{prelude::*, *},
  plan::is_point_unique_key_type,
  probe_key::{PointKeySet, ProbeKeyBuf},
};
use crate::sql::dml_host::coerce_for_lookup;

/// Prefix width of one unique-index key.
const INDEX_PREFIX_LEN: usize = PREFIX_LEN + ID_LEN;

/// Pre-evaluated scalar or parameter source for one probe value.
#[derive(Clone)]
enum PointValueSrc {
  Const(OwnedDatum),
  Param(u32),
  Expr(ExprId),
}

/// One value binding of a probe branch, either scalar or `= ANY(array)`.
#[derive(Clone)]
enum PointBind {
  Scalar(PointValueSrc),
  AnyArray(PointValueSrc),
}

/// One complete candidate branch with bindings aligned to the target key columns.
struct PointBranch {
  binds: Vec<PointBind>,
}

/// Static predicate shape keyed by an ordered target column list.
struct PointShape {
  branches: Vec<PointBranch>,
}

/// Encoder selected by the probe target layout.
enum ProbeEncodeMode {
  PkInt,
  PkCommon(Vec<SqlType>),
  Unique(Vec<ColumnMeta>),
}

impl ProbeEncodeMode {
  /// Appends one key-column value, returning false when the value cannot encode.
  fn encode(&self, col_idx: usize, key: &mut ProbeKeyBuf, val: Datum<'_>) -> bool {
    match self {
      Self::PkInt => {
        let Some(num) = probe_signed(val) else {
          return false;
        };
        key.extend_from_slice(&encode_i64_arr(num));
        true
      }
      Self::PkCommon(ty_li) => {
        let Some(ty) = ty_li.get(col_idx).copied() else {
          return false;
        };
        let Some(datum) = probe_key_datum(&val, ty) else {
          return false;
        };
        encode_key(&datum, key).is_ok()
      }
      Self::Unique(col_meta_li) => {
        let Some(col_meta) = col_meta_li.get(col_idx) else {
          return false;
        };
        // Borrow directly when `val` already encodes for the column type to avoid cloning.
        if let Some(datum) = probe_key_datum(&val, col_meta.pg_type) {
          return encode_key(&datum, key).is_ok();
        }
        let Ok(coerced) = coerce_for_lookup(col_meta, val.into_owned()) else {
          return false;
        };
        if coerced.is_null() {
          return false;
        }
        let coerced_datum = coerced.as_datum();
        let Some(datum) = probe_key_datum(&coerced_datum, col_meta.pg_type) else {
          return false;
        };
        encode_key(&datum, key).is_ok()
      }
    }
  }
}

/// Precompiled primary-key probe with fixed row prefix and binding slots.
pub(super) struct PkProbePlan {
  shape: PointShape,
  prefix: [u8; PREFIX_LEN],
  mode: ProbeEncodeMode,
  covered: bool,
}

impl PkProbePlan {
  /// Builds a primary-key probe plan when every key column can be resolved.
  pub(super) fn build(
    plan: &PlanRef<'_>,
    pred_li: &[ExprId],
    meta: &TableMeta,
    projection: &[ColId],
  ) -> Option<Self> {
    let pk_li = pk_col_li(meta)?;
    if pk_li.is_empty() || pk_li.len() > 64 {
      return None;
    }
    if !pk_li.iter().all(|cid| {
      meta
        .column(*cid)
        .is_some_and(|col| !col.dropped && is_point_unique_key_type(col.pg_type))
    }) {
      return None;
    }
    let col_ty_li: Vec<SqlType> = pk_li
      .iter()
      .map(|cid| meta.column(*cid).map(|col| col.pg_type))
      .collect::<Option<Vec<_>>>()?;
    let mode = match meta.handle_layout().ok()? {
      HandleLayout::IntPk(col_id) if pk_li.len() == 1 && pk_li[0] == col_id => {
        ProbeEncodeMode::PkInt
      }
      HandleLayout::CommonPk(_) => ProbeEncodeMode::PkCommon(col_ty_li),
      _ => return None,
    };
    let analyzed = analyze_shape(plan, pred_li, meta, projection, pk_li)?;
    Some(Self {
      shape: analyzed.shape,
      prefix: record_prefix_arr(meta.phys_table_id),
      mode,
      covered: analyzed.covered,
    })
  }

  /// Whether every predicate is fully covered by the primary-key probe.
  pub(super) fn is_covered(&self) -> bool {
    self.covered
  }

  /// Resolves the precompiled bindings into encoded row keys.
  pub(super) fn resolve(
    &self,
    plan: &PlanRef<'_>,
    slot: &SlotValue,
    now_micro: i64,
  ) -> Option<PointKeySet> {
    resolve_shape(plan, &self.shape, &self.prefix, &self.mode, slot, now_micro)
  }
}

/// Precompiled unique-index probe with fixed index prefix and column metadata.
pub(super) struct UniqueProbePlan {
  shape: PointShape,
  prefix: [u8; INDEX_PREFIX_LEN],
  mode: ProbeEncodeMode,
  covered: bool,
  index_name: String,
}

impl UniqueProbePlan {
  /// Builds a unique-index probe plan when every index key column resolves.
  pub(super) fn build(
    plan: &PlanRef<'_>,
    pred_li: &[ExprId],
    meta: &TableMeta,
    projection: &[ColId],
    index: &IndexMeta,
  ) -> Option<Self> {
    let key_li = index.key_col_li.as_slice();
    if key_li.is_empty() || key_li.len() > 64 {
      return None;
    }
    let col_meta_li: Vec<ColumnMeta> = key_li
      .iter()
      .map(|cid| meta.column(*cid).cloned())
      .collect::<Option<Vec<_>>>()?;
    let analyzed = analyze_shape(plan, pred_li, meta, projection, key_li)?;
    Some(Self {
      shape: analyzed.shape,
      prefix: index_prefix_arr(
        meta.phys_table_id,
        i64::try_from(index.index_id.get()).ok()?,
      ),
      mode: ProbeEncodeMode::Unique(col_meta_li),
      covered: analyzed.covered,
      index_name: index.name.as_str().to_owned(),
    })
  }

  /// Index name used by `EXPLAIN` annotations.
  pub(super) fn index_name(&self) -> &str {
    self.index_name.as_str()
  }

  /// Whether every predicate is fully covered by the unique-index probe.
  pub(super) fn is_covered(&self) -> bool {
    self.covered
  }

  /// Resolves the precompiled bindings into encoded unique-index keys.
  pub(super) fn resolve(
    &self,
    plan: &PlanRef<'_>,
    slot: &SlotValue,
    now_micro: i64,
  ) -> Option<PointKeySet> {
    resolve_shape(plan, &self.shape, &self.prefix, &self.mode, slot, now_micro)
  }
}

struct AnalyzedShape {
  shape: PointShape,
  covered: bool,
}

type PartialBind = Vec<(ColId, PointBind)>;

fn analyze_shape(
  plan: &PlanRef<'_>,
  pred_li: &[ExprId],
  meta: &TableMeta,
  projection: &[ColId],
  target_li: &[ColId],
) -> Option<AnalyzedShape> {
  let mut alts: Vec<PartialBind> = vec![Vec::new()];
  let mut covered = true;
  for expr in collect_conjunct_li(&plan.expr, pred_li) {
    match parse_key_conj(plan, expr, meta, projection, target_li) {
      Some(next) => {
        alts = merge_alts(alts, next)?;
      }
      None => covered = false,
    }
  }
  let mut branches = Vec::with_capacity(alts.len());
  for alt in alts {
    if alt.len() != target_li.len() {
      return None;
    }
    let mut binds = Vec::with_capacity(target_li.len());
    for cid in target_li {
      let pos = alt.iter().position(|(col_id, _)| col_id == cid)?;
      binds.push(alt[pos].1.clone());
    }
    branches.push(PointBranch { binds });
  }
  if branches.is_empty() || branches.len() > MAX_POINT_GET_KEY_CNT {
    return None;
  }
  Some(AnalyzedShape {
    shape: PointShape { branches },
    covered,
  })
}

fn merge_alts(left: Vec<PartialBind>, right: Vec<PartialBind>) -> Option<Vec<PartialBind>> {
  let cap = left.len().checked_mul(right.len())?;
  if cap > MAX_POINT_GET_KEY_CNT {
    return None;
  }
  let mut out = Vec::with_capacity(cap);
  for base in &left {
    for extra in &right {
      let mut merged = base.clone();
      for (cid, bind) in extra {
        if merged.iter().any(|(existing, _)| existing == cid) {
          return None;
        }
        merged.push((*cid, bind.clone()));
      }
      out.push(merged);
      if out.len() > MAX_POINT_GET_KEY_CNT {
        return None;
      }
    }
  }
  (!out.is_empty()).then_some(out)
}

fn parse_key_conj(
  plan: &PlanRef<'_>,
  expr: ExprId,
  meta: &TableMeta,
  projection: &[ColId],
  target_li: &[ColId],
) -> Option<Vec<PartialBind>> {
  match plan.expr.node(expr)? {
    ExprNode::Or(..) => {
      let disjunct_li = collect_disjunct_li(&plan.expr, expr);
      if disjunct_li.is_empty() {
        return None;
      }
      let mut out = Vec::new();
      for branch in disjunct_li {
        let branch_alts = parse_key_conj(plan, branch, meta, projection, target_li)?;
        out.extend(branch_alts);
        if out.len() > MAX_POINT_GET_KEY_CNT {
          return None;
        }
      }
      (!out.is_empty()).then_some(out)
    }
    ExprNode::And(..) => {
      let mut alts: Vec<PartialBind> = vec![Vec::new()];
      for conjunct in collect_conjunct_li(&plan.expr, &[expr]) {
        let next = parse_key_conj(plan, conjunct, meta, projection, target_li)?;
        alts = merge_alts(alts, next)?;
      }
      Some(alts)
    }
    _ => parse_key_atom(plan, expr, meta, projection, target_li).map(|bind| vec![bind]),
  }
}

fn parse_key_atom(
  plan: &PlanRef<'_>,
  expr: ExprId,
  meta: &TableMeta,
  projection: &[ColId],
  target_li: &[ColId],
) -> Option<PartialBind> {
  match plan.expr.node(expr)? {
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    } => {
      let (cid, val_expr) =
        if let Some(cid) = unwrap_same_family_col(plan, *left, meta, Some(projection)) {
          (cid, *right)
        } else {
          let cid = unwrap_same_family_col(plan, *right, meta, Some(projection))?;
          (cid, *left)
        };
      if !target_li.contains(&cid) || !expr_is_const(plan, val_expr) {
        return None;
      }
      let src = classify_value(plan, val_expr)?;
      Some(vec![(cid, PointBind::Scalar(src))])
    }
    ExprNode::FuncCall { id, arg_li } => {
      let args = plan.expr.arg_slice(arg_li.clone())?;
      let (left, array) = match id {
        FuncId::ArrayAnyOp if args.len() == 3 => {
          if !matches!(plan.expr.node(args[2]), Some(ExprNode::Int4(0))) {
            return None;
          }
          (args[0], args[1])
        }
        FuncId::ArrayAnyEq if args.len() == 2 => (args[0], args[1]),
        _ => return None,
      };
      let cid = unwrap_same_family_col(plan, left, meta, Some(projection))?;
      if !target_li.contains(&cid) || !expr_is_const(plan, array) {
        return None;
      }
      let src = classify_value(plan, array)?;
      Some(vec![(cid, PointBind::AnyArray(src))])
    }
    _ => None,
  }
}

fn classify_value(plan: &PlanRef<'_>, expr: ExprId) -> Option<PointValueSrc> {
  match plan.expr.node(expr)? {
    ExprNode::Null => Some(PointValueSrc::Const(OwnedDatum::Null)),
    ExprNode::Bool(value) => Some(PointValueSrc::Const(OwnedDatum::Bool(*value))),
    ExprNode::Int1(value) => Some(PointValueSrc::Const(OwnedDatum::Int1(*value))),
    ExprNode::Uint1(value) => Some(PointValueSrc::Const(OwnedDatum::Uint1(*value))),
    ExprNode::Int2(value) => Some(PointValueSrc::Const(OwnedDatum::Int2(*value))),
    ExprNode::Uint2(value) => Some(PointValueSrc::Const(OwnedDatum::Uint2(*value))),
    ExprNode::Int4(value) => Some(PointValueSrc::Const(OwnedDatum::Int4(*value))),
    ExprNode::Uint4(value) => Some(PointValueSrc::Const(OwnedDatum::Uint4(*value))),
    ExprNode::Int8(value) => Some(PointValueSrc::Const(OwnedDatum::Int8(*value))),
    ExprNode::Uint8(value) => Some(PointValueSrc::Const(OwnedDatum::Uint8(*value))),
    ExprNode::Int128(value) => Some(PointValueSrc::Const(OwnedDatum::Int128(*value))),
    ExprNode::Uint128(value) => Some(PointValueSrc::Const(OwnedDatum::Uint128(*value))),
    ExprNode::Text(value) => Some(PointValueSrc::Const(OwnedDatum::from(Datum::Text(value)))),
    ExprNode::Bytea(value) => Some(PointValueSrc::Const(OwnedDatum::from(Datum::Bytea(value)))),
    ExprNode::Uuid(value) => Some(PointValueSrc::Const(OwnedDatum::Uuid(Uuid::from_bytes(
      *value,
    )))),
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
      Slot::Literal(bound) => Some(PointValueSrc::Const(bound.to_datum()?)),
      Slot::Param(id) => Some(PointValueSrc::Param(*id)),
      _ => None,
    },
    _ => Some(PointValueSrc::Expr(expr)),
  }
}

fn with_eval_source<R>(
  plan: &PlanRef<'_>,
  slot: &SlotValue,
  now_micro: i64,
  src: &PointValueSrc,
  consume: impl FnOnce(&OwnedDatum) -> Option<R>,
) -> Option<R> {
  match src {
    PointValueSrc::Const(value) => consume(value),
    PointValueSrc::Param(id) => consume(slot.param(*id)),
    PointValueSrc::Expr(expr) => {
      let value = eval_const_expr(plan, *expr, slot, Some(now_micro))?;
      consume(&value)
    }
  }
}

struct ProbeResolveCtx<'a, 'p> {
  plan: &'a PlanRef<'p>,
  slot: &'a SlotValue,
  now_micro: i64,
  keys: PointKeySet,
}

impl ProbeResolveCtx<'_, '_> {
  fn encode_branch(
    &mut self,
    mode: &ProbeEncodeMode,
    branch: &PointBranch,
    col_idx: usize,
    key: &mut ProbeKeyBuf,
  ) -> Option<()> {
    if self.keys.len() >= MAX_POINT_GET_KEY_CNT {
      return None;
    }
    if col_idx >= branch.binds.len() {
      self.keys.push_unique(key.as_slice());
      return Some(());
    }
    let plan = self.plan;
    let slot = self.slot;
    let now_micro = self.now_micro;
    match &branch.binds[col_idx] {
      PointBind::Scalar(src) => with_eval_source(plan, slot, now_micro, src, |value| {
        if value.is_null() {
          return Some(());
        }
        if !mode.encode(col_idx, key, value.as_datum()) {
          return None;
        }
        self.encode_branch(mode, branch, col_idx + 1, key)
      }),
      PointBind::AnyArray(src) => with_eval_source(plan, slot, now_micro, src, |value| {
        if value.is_null() {
          return Some(());
        }
        let OwnedDatum::Array(array) = value else {
          return None;
        };
        let array = array.as_ref();
        let mark = key.len();
        for idx in 0..array.len() {
          if array.is_null(idx) {
            continue;
          }
          if let Some(element) = array.get_datum(idx) {
            if element.is_null() {
              continue;
            }
            key.truncate(mark);
            if !mode.encode(col_idx, key, element) {
              return None;
            }
          } else {
            let element = array.get_owned(idx)?;
            if element.is_null() {
              continue;
            }
            key.truncate(mark);
            if !mode.encode(col_idx, key, element.as_datum()) {
              return None;
            }
          }
          self.encode_branch(mode, branch, col_idx + 1, key)?;
        }
        Some(())
      }),
    }
  }
}

fn resolve_shape(
  plan: &PlanRef<'_>,
  shape: &PointShape,
  prefix: &[u8],
  mode: &ProbeEncodeMode,
  slot: &SlotValue,
  now_micro: i64,
) -> Option<PointKeySet> {
  let mut ctx = ProbeResolveCtx {
    plan,
    slot,
    now_micro,
    keys: PointKeySet::empty(),
  };
  let mut key = ProbeKeyBuf::new();
  for branch in &shape.branches {
    key.clear();
    key.extend_from_slice(prefix);
    ctx.encode_branch(mode, branch, 0, &mut key)?;
  }
  Some(ctx.keys)
}

fn index_prefix_arr(table_id: i64, index_id: i64) -> [u8; INDEX_PREFIX_LEN] {
  let mut out = [0_u8; INDEX_PREFIX_LEN];
  out[0] = TABLE_PREFIX;
  let id_start = 1;
  let id_end = id_start + ID_LEN;
  out[id_start..id_end].copy_from_slice(&(table_id as u64).to_be_bytes());
  out[id_end] = INDEX_TAG;
  let index_start = id_end + 1;
  out[index_start..].copy_from_slice(&(index_id as u64).to_be_bytes());
  out
}

fn probe_signed(val: Datum<'_>) -> Option<i64> {
  match val {
    Datum::Bool(value) => Some(i64::from(u8::from(value))),
    Datum::Int1(value) => Some(i64::from(value)),
    Datum::Int2(value) => Some(i64::from(value)),
    Datum::Int4(value) => Some(i64::from(value)),
    Datum::Int8(value) => Some(value),
    Datum::Int128(value) => i64::try_from(value.get()).ok(),
    Datum::Uint1(value) => Some(i64::from(value)),
    Datum::Uint2(value) => Some(i64::from(value)),
    Datum::Uint4(value) => Some(i64::from(value)),
    Datum::Uint8(value) => i64::try_from(value).ok(),
    Datum::Uint128(value) => i64::try_from(value.get()).ok(),
    Datum::Oid(value) => Some(i64::from(value)),
    _ => None,
  }
}

fn probe_unsigned(val: Datum<'_>) -> Option<u64> {
  match val {
    Datum::Bool(value) => Some(u64::from(u8::from(value))),
    Datum::Int1(value) => u64::try_from(value).ok(),
    Datum::Int2(value) => u64::try_from(value).ok(),
    Datum::Int4(value) => u64::try_from(value).ok(),
    Datum::Int8(value) => u64::try_from(value).ok(),
    Datum::Int128(value) => u64::try_from(value.get()).ok(),
    Datum::Uint1(value) => Some(u64::from(value)),
    Datum::Uint2(value) => Some(u64::from(value)),
    Datum::Uint4(value) => Some(u64::from(value)),
    Datum::Uint8(value) => Some(value),
    Datum::Uint128(value) => u64::try_from(value.get()).ok(),
    Datum::Oid(value) => Some(u64::from(value)),
    _ => None,
  }
}

fn probe_key_datum<'a>(val: &'a Datum<'_>, col_ty: SqlType) -> Option<KeyDatum<'a>> {
  Some(match col_ty {
    SqlType::Bool => {
      let flag = match *val {
        Datum::Bool(value) => value,
        other => probe_signed(other)? != 0,
      };
      KeyDatum::Int(i64::from(flag))
    }
    SqlType::Int1 => KeyDatum::Int(i64::from(i8::try_from(probe_signed(*val)?).ok()?)),
    SqlType::Int2 => KeyDatum::Int(i64::from(i16::try_from(probe_signed(*val)?).ok()?)),
    SqlType::Int4 => KeyDatum::Int(i64::from(i32::try_from(probe_signed(*val)?).ok()?)),
    SqlType::Int8 => KeyDatum::Int(probe_signed(*val)?),
    SqlType::Uint1 => KeyDatum::Uint(u64::from(u8::try_from(probe_unsigned(*val)?).ok()?)),
    SqlType::Uint2 => KeyDatum::Uint(u64::from(u16::try_from(probe_unsigned(*val)?).ok()?)),
    SqlType::Uint4 => KeyDatum::Uint(u64::from(u32::try_from(probe_unsigned(*val)?).ok()?)),
    SqlType::Uint8 => KeyDatum::Uint(probe_unsigned(*val)?),
    SqlType::Oid => KeyDatum::Uint(u64::from(u32::try_from(probe_unsigned(*val)?).ok()?)),
    SqlType::Date => {
      let days = match *val {
        Datum::Date(value) => value,
        other => i32::try_from(probe_signed(other)?).ok()?,
      };
      KeyDatum::Int(encode_date_wire(days))
    }
    SqlType::Time => {
      let micros = match *val {
        Datum::Time(value) => value,
        other => probe_signed(other)?,
      };
      KeyDatum::Int(micros)
    }
    SqlType::Timestamp | SqlType::TimestampTz => match *val {
      Datum::Timestamp(value) => KeyDatum::Int(value.as_microsecond()),
      other => KeyDatum::Int(probe_signed(other)?),
    },
    SqlType::Text | SqlType::Varchar => match *val {
      Datum::Text(value) => KeyDatum::Bytea(Cow::Borrowed(value.as_bytes())),
      _ => return None,
    },
    SqlType::Bytea => match *val {
      Datum::Bytea(value) => KeyDatum::Bytea(Cow::Borrowed(value)),
      _ => return None,
    },
    SqlType::Uuid => match val {
      Datum::Uuid(value) => KeyDatum::Bytea(Cow::Borrowed(&value.as_bytes()[..])),
      _ => return None,
    },
    _ => return None,
  })
}

//! Plan identities, slots and value metadata shared by every plan node.

use core::ops::Range;

use anydb_base::{OwnedDatum, SqlInterval, TableId, write_date, write_timestamp};
use anydb_spi_type::SqlType;
use hipstr::LocalHipStr;

/// Index of one plan node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct PlanId(pub u32);

impl PlanId {
  /// Index as a `usize`.
  #[inline]
  pub const fn index(self) -> usize {
    self.0 as usize
  }
}

/// Owned text used for names embedded in a plan.
///
/// Short names inline inside [`LocalHipStr`], so the common column and function
/// name costs no heap allocation.
pub type Name = LocalHipStr<'static>;

/// One bound literal kept outside the expression node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundValue {
  /// `text`, `varchar`, `char`, `name`, `regclass` and `regtype` literal.
  Text(String),
  /// `bytea` literal.
  Bytea(Vec<u8>),
  /// `numeric` literal kept in source notation.
  Numeric(String),
  /// `date` literal as days since the Unix epoch.
  Date(i32),
  /// `timestamp` literal as microseconds since the Unix epoch.
  Timestamp(i64),
  /// `interval` literal.
  Interval(SqlInterval),
}

impl BoundValue {
  /// Decodes the same typed value for folding, cost estimation and execution.
  pub fn to_datum(&self) -> Option<OwnedDatum> {
    Some(match self {
      Self::Text(text) => OwnedDatum::Text(text.as_str().into()),
      Self::Bytea(raw) => OwnedDatum::Bytea(raw.as_slice().into()),
      Self::Numeric(text) => OwnedDatum::Numeric(text.trim().parse().ok()?),
      Self::Date(day) => OwnedDatum::Date(*day),
      Self::Timestamp(micro) => OwnedDatum::timestamp_micros(*micro)?,
      Self::Interval(interval) => OwnedDatum::Interval(*interval),
    })
  }

  /// Renders the literal as canonical text.
  pub fn text(&self) -> String {
    match self {
      Self::Text(text) | Self::Numeric(text) => text.clone(),
      Self::Bytea(raw) => String::from_utf8_lossy(raw).into_owned(),
      Self::Date(day) => {
        let mut text = String::with_capacity(16);
        if write_date(&mut text, *day).is_err() {
          return day.to_string();
        }
        text
      }
      Self::Timestamp(micro) => {
        let mut text = String::with_capacity(32);
        if write_timestamp(&mut text, *micro).is_err() {
          return micro.to_string();
        }
        text
      }
      Self::Interval(interval) => interval.to_string(),
    }
  }

  /// Heap bytes behind the literal body.
  ///
  /// The slot table charges only the inline variant, so a byte-bound cache
  /// adds the text or raw-byte buffer a large literal carries beside it.
  pub fn heap_bytes(&self) -> usize {
    match self {
      Self::Text(text) | Self::Numeric(text) => text.capacity(),
      Self::Bytea(raw) => raw.capacity(),
      Self::Date(_) | Self::Timestamp(_) | Self::Interval(_) => 0,
    }
  }
}

/// Reference to a column in an enclosing query scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OuterRef {
  /// One for the directly enclosing query, two for the next one out.
  pub depth: u16,
  /// Slot of the column in that scope's row.
  pub col_slot: u32,
}

/// Kind of subquery referenced by an expression leaf.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubqueryKind {
  /// Scalar subquery result.
  Scalar,
  /// `[NOT] EXISTS`.
  Exists,
  /// `expr [NOT] IN (...)`.
  In,
  /// `(a, b, ...) = ANY (SELECT ...)` comparing whole tuples.
  RowIn,
  /// `ARRAY(SELECT ...)` collecting the first output column.
  Array,
  /// `expr <op> ANY/ALL (SELECT ...)` quantified scalar comparison.
  Quantified {
    /// Wire operator code (`0..=13`, matching `FuncId::ArrayAnyOp`/`ArrayAllOp`).
    op_code: i32,
    /// `true` for `ALL`, `false` for `ANY`.
    all: bool,
  },
}

/// Reference to a subquery plan used as an expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubqueryRef {
  /// Plan node producing the subquery rows.
  pub plan: PlanId,
  /// Evaluation kind.
  pub kind: SubqueryKind,
  /// Left operands of an `IN` test, one per compared column.
  pub left_li: Range<u32>,
  /// Element type collected by [`SubqueryKind::Array`]; [`SqlType::Unknown`]
  /// for every other kind.
  pub elem_ty: SqlType,
}

/// Runtime-resolved expression leaf.
#[derive(Debug, Clone, PartialEq)]
pub enum Slot {
  /// Bound literal value.
  Literal(BoundValue),
  /// Positional or named query parameter.
  Param(u32),
  /// Column from an enclosing scope.
  OuterRef(OuterRef),
  /// Aggregate result produced by `PlanRef::agg_item_li`.
  Aggregate(u32),
  /// Window result produced by `PlanRef::window_item_li`.
  Window(u32),
  /// Subquery result.
  Subquery(SubqueryRef),
}

impl Slot {
  pub(crate) fn typed_literal(&self) -> Option<(OwnedDatum, SqlType)> {
    let Self::Literal(value) = self else {
      return None;
    };
    let datum = value.to_datum()?;
    let ty = datum.sql_type()?;
    Some((datum, ty))
  }
}

/// Static type and nullability of one bound expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExprTy {
  /// Result type; [`SqlType::Unknown`] until inference completes.
  pub sql_type: SqlType,
  /// Whether the value may be `NULL`.
  pub nullable: bool,
}

impl ExprTy {
  /// Unknown and nullable.
  pub const UNKNOWN: Self = Self {
    sql_type: SqlType::Unknown,
    nullable: true,
  };
}

/// Inferred type of one query parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParamInfo {
  /// Zero-based parameter slot.
  pub id: u32,
  /// Name table index for a named parameter, `None` for positional.
  pub name_id: Option<u32>,
  /// Inferred type.
  pub sql_type: SqlType,
  /// Whether `NULL` is accepted.
  pub nullable: bool,
}

/// One output column of the bound statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputCol {
  /// Name table index.
  pub name_id: u32,
  /// Result type.
  pub sql_type: SqlType,
  /// Type modifier such as `bit(8)`, or `-1` when unspecified.
  pub type_mod: i32,
  /// Element type when `sql_type` is an array, preserving polymorphic arrays.
  pub elem_type: Option<SqlType>,
  /// User-defined enum type OID for enum columns and enum arrays.
  pub enum_type_oid: Option<u32>,
  /// Whether the column may be `NULL`.
  pub nullable: bool,
  /// Whether the column is hidden from `*` expansion.
  pub hidden: bool,
}

/// Table version pinned by the plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SourceRef {
  /// Referenced table.
  pub table_id: TableId,
  /// Schema signature observed while binding.
  pub schema_sig: u64,
}

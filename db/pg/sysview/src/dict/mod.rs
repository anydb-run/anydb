//! Compile-time PostgreSQL 19 builtin catalog dictionaries.
//!
//! `pg_type`, `pg_proc`, `pg_operator`, `pg_am`, `pg_cast`, `pg_language`,
//! `pg_collation`, `pg_tablespace`, `pg_aggregate`, `pg_opclass`,
//! `pg_opfamily`, `pg_amop` and `pg_amproc` are static slices. Name lookups use
//! `phf`, so no dictionary row is ever built on the heap.
use anydb_pg_err::OidMap;

use crate::relation::DictKind;

/// `_int4` array type OID.
pub const INT4_ARRAY: u32 = 1_007;
/// `_name` array type OID.
pub const NAME_ARRAY: u32 = 1_003;

macro_rules! ty {
  ($oid:expr, $name:literal, $len:expr, $typtype:literal, $category:literal, $elem:expr, $array:expr) => {
    PgTypeRow {
      oid: $oid,
      name: $name,
      len: $len,
      typtype: $typtype,
      category: $category,
      elem: $elem,
      array: $array,
      relid: 0,
      basetype: 0,
      notnull: false,
      // Fixed-width scalars up to 8 bytes are passed by value, and `tid` (27)
      // is PostgreSQL's six-byte by-value tuple identifier.
      byval: matches!($len, 1 | 2 | 4 | 8) || $oid == 27,
      // `name` (19) and `uuid` (2950) are byte-aligned; `tid` (27) is short,
      // `macaddr` (829) is int-aligned, and variable-length types use `i`.
      align: if $len == 1 || $oid == 19 || $oid == 2_950 {
        'c'
      } else if $oid == 27 || $len == 2 {
        's'
      } else if $len == -2 {
        'c'
      } else if $len == 4 || $oid == 829 || $len < 0 {
        'i'
      } else {
        'd'
      },
      storage: $len,
    }
  };
}

macro_rules! p {
  ($oid:expr, $name:literal, $rettype:expr, $arg_li:expr, $kind:literal, $volatile:literal, $secdef:expr) => {
    PgProcRow {
      oid: $oid,
      name: $name,
      rettype: $rettype,
      arg_li: $arg_li,
      kind: $kind,
      volatile: $volatile,
      secdef: $secdef,
      src: $name,
      lang: 12,
    }
  };
}

mod catalog_table;
mod proc_table;
mod type_table;

pub use self::{catalog_table::*, proc_table::*, type_table::*};

/// Resolves the row source of a dictionary relation.
pub fn dict_row_li(kind: DictKind) -> DictRowList {
  match kind {
    DictKind::Type => DictRowList::Type(TYPE_LI),
    DictKind::Operator => DictRowList::Operator(OPERATOR_LI),
    DictKind::Proc => DictRowList::Proc(PROC_LI),
    DictKind::Am => DictRowList::Am(AM_LI),
    DictKind::Cast => DictRowList::Cast(CAST_LI),
    DictKind::Language => DictRowList::Language(LANGUAGE_LI),
    DictKind::Collation => DictRowList::Collation(COLLATION_LI),
    DictKind::TableSpace => DictRowList::TableSpace(TABLESPACE_LI),
    DictKind::Aggregate => DictRowList::Aggregate(AGGREGATE_LI),
    DictKind::Opclass => DictRowList::Opclass(OPCLASS_LI),
    DictKind::Opfamily => DictRowList::Opfamily(OPFAMILY_LI),
    DictKind::Amop => DictRowList::Amop(AMOP_LI),
    DictKind::Amproc => DictRowList::Amproc(AMPROC_LI),
  }
}

/// Typed static dictionary slice.
#[derive(Debug, Clone, Copy)]
pub enum DictRowList {
  /// `pg_type`.
  Type(&'static [PgTypeRow]),
  /// `pg_operator`.
  Operator(&'static [PgOperatorRow]),
  /// `pg_proc`.
  Proc(&'static [PgProcRow]),
  /// `pg_am`.
  Am(&'static [PgAmRow]),
  /// `pg_cast`.
  Cast(&'static [PgCastRow]),
  /// `pg_language`.
  Language(&'static [PgLanguageRow]),
  /// `pg_collation`.
  Collation(&'static [PgCollationRow]),
  /// `pg_tablespace`.
  TableSpace(&'static [PgTablespaceRow]),
  /// `pg_aggregate`.
  Aggregate(&'static [PgAggregateRow]),
  /// `pg_opclass`.
  Opclass(&'static [PgOpclassRow]),
  /// `pg_opfamily`.
  Opfamily(&'static [PgOpfamilyRow]),
  /// `pg_amop`.
  Amop(&'static [PgAmopRow]),
  /// `pg_amproc`.
  Amproc(&'static [PgAmprocRow]),
}

impl DictRowList {
  /// Whether the dictionary is empty.
  pub const fn is_empty(self) -> bool {
    self.len() == 0
  }

  /// Number of dictionary rows.
  pub const fn len(self) -> usize {
    match self {
      Self::Type(row_li) => row_li.len(),
      Self::Operator(row_li) => row_li.len(),
      Self::Proc(row_li) => row_li.len(),
      Self::Am(row_li) => row_li.len(),
      Self::Cast(row_li) => row_li.len(),
      Self::Language(row_li) => row_li.len(),
      Self::Collation(row_li) => row_li.len(),
      Self::TableSpace(row_li) => row_li.len(),
      Self::Aggregate(row_li) => row_li.len(),
      Self::Opclass(row_li) => row_li.len(),
      Self::Opfamily(row_li) => row_li.len(),
      Self::Amop(row_li) => row_li.len(),
      Self::Amproc(row_li) => row_li.len(),
    }
  }

  /// OID of the row at `index`.
  pub fn oid_at(self, index: usize) -> Option<u32> {
    match self {
      Self::Type(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Operator(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Proc(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Am(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Cast(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Language(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Collation(row_li) => row_li.get(index).map(|row| row.oid),
      Self::TableSpace(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Aggregate(row_li) => row_li.get(index).map(|row| row.func),
      Self::Opclass(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Opfamily(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Amop(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Amproc(row_li) => row_li.get(index).map(|row| row.oid),
    }
  }

  /// Index of the row with `oid`.
  pub fn index_of(self, oid: u32) -> Option<usize> {
    (0..self.len()).find(|index| self.oid_at(*index) == Some(oid))
  }
}

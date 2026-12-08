//! Optional dialect extension records carried in the table TLV trailer.

use anydb_base::ColId;
use hipstr::LocalHipStr;

use super::table::TableMeta;
use crate::model::partition::PartitionMeta;

/// PostgreSQL-only facts carried in the optional dialect TLV trailer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PgTableExt {
  /// Raw `pg_class.reloptions` bytes.
  pub reloption_raw: Vec<u8>,
  /// `pg_class.reltoastrelid`.
  pub toast_rel_id: u32,
}

/// MariaDB-only facts carried in the optional dialect TLV trailer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MariaDbTableExt {
  /// Storage engine name such as `InnoDB` or `Aria`.
  pub engine: LocalHipStr<'static>,
  /// `ROW_FORMAT` discriminant.
  pub row_format: u8,
  /// Table-level character set.
  pub charset: LocalHipStr<'static>,
  /// Table-level collation.
  pub collate: LocalHipStr<'static>,
}

/// Oracle-only facts carried in the optional dialect TLV trailer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OracleTableExt {
  /// Target tablespace name.
  pub tablespace: LocalHipStr<'static>,
  /// Pluggable database owning the table.
  pub pdb_id: u64,
  /// Whether table compression is enabled.
  pub compress: bool,
  /// Requested parallel degree.
  pub parallel_degree: u16,
}

/// User-defined enum bindings carried in the optional dialect TLV trailer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EnumOidExt {
  /// `(column, enum type oid)` pairs for columns declared with an enum type.
  pub entry_li: Vec<(ColId, u32)>,
}

impl EnumOidExt {
  /// Builds the record from `meta`, or `None` when no column is enum-typed.
  pub fn of(meta: &TableMeta) -> Option<Self> {
    let entry_li: Vec<(ColId, u32)> = meta
      .column_li
      .iter()
      .filter_map(|col| col.enum_type_oid.map(|oid| (col.col_id, oid)))
      .collect();
    (!entry_li.is_empty()).then_some(Self { entry_li })
  }

  /// Whether no column carries an enum type.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry_li.is_empty()
  }
}

/// One optional dialect extension record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableExt {
  /// PostgreSQL-specific table facts.
  Pg(PgTableExt),
  /// MariaDB-specific table facts.
  MariaDb(MariaDbTableExt),
  /// Oracle-specific table facts.
  Oracle(OracleTableExt),
  /// Per-column user-defined enum bindings.
  EnumOid(EnumOidExt),
  /// Durable partition scheme.
  Partition(PartitionMeta),
}

/// Ordered list of optional dialect extension records.
///
/// An empty list encodes the canonical body without a trailer; any record
/// appends a TLV trailer. The fixed Mode A/B body is never widened by
/// dialect-specific fields.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableExtList {
  /// Extension records, in write order.
  pub ext_li: Vec<TableExt>,
}

impl TableExtList {
  /// Builds a list from the supplied records.
  #[inline]
  pub fn new(ext_li: Vec<TableExt>) -> Self {
    Self { ext_li }
  }

  /// Number of extension records.
  #[inline]
  pub fn len(&self) -> usize {
    self.ext_li.len()
  }

  /// Whether no extension is present.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.ext_li.is_empty()
  }

  /// Appends one extension record.
  #[inline]
  pub fn push(&mut self, ext: TableExt) {
    self.ext_li.push(ext);
  }

  /// Borrows the PostgreSQL extension, if present.
  #[inline]
  pub fn pg(&self) -> Option<&PgTableExt> {
    self.ext_li.iter().find_map(|ext| match ext {
      TableExt::Pg(pg) => Some(pg),
      _ => None,
    })
  }

  /// Borrows the MariaDB extension, if present.
  #[inline]
  pub fn maria_db(&self) -> Option<&MariaDbTableExt> {
    self.ext_li.iter().find_map(|ext| match ext {
      TableExt::MariaDb(mdb) => Some(mdb),
      _ => None,
    })
  }

  /// Borrows the enum OID extension, if present.
  #[inline]
  pub fn enum_oid(&self) -> Option<&EnumOidExt> {
    self.ext_li.iter().find_map(|ext| match ext {
      TableExt::EnumOid(item) => Some(item),
      _ => None,
    })
  }

  /// Borrows the Oracle extension, if present.
  #[inline]
  pub fn oracle(&self) -> Option<&OracleTableExt> {
    self.ext_li.iter().find_map(|ext| match ext {
      TableExt::Oracle(oracle) => Some(oracle),
      _ => None,
    })
  }

  /// Borrows the persisted partition scheme, if present.
  #[inline]
  pub fn partition(&self) -> Option<&PartitionMeta> {
    self.ext_li.iter().find_map(|ext| match ext {
      TableExt::Partition(part) => Some(part),
      _ => None,
    })
  }
}

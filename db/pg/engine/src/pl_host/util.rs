//! Shared result and diagnostic helpers for the live PL/pgSQL host.

use anydb_base::OwnedDatum;
use anydb_engine_spi::SessionIdentity;
use anydb_pg_err::OidMap;
use anydb_plan::BindContext;
use anydb_plpgsql::Error as PlError;
use anydb_sql_dialect::PgDialect;
use anydb_sql_vm::{Diagnostic, Error, SqlState};
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::sql::util::effective_search_path;

/// One column returned by an embedded SQL statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnDesc {
  /// Column name as reported by the executor.
  pub name: String,
  /// PostgreSQL type OID, zero when unknown.
  pub type_oid: u32,
}

/// Rows plus command tag produced by one SQL statement.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct SqlOutcome {
  /// Command tag such as `SELECT 3` or `INSERT 0 1`.
  pub tag: String,
  /// Result columns; empty for statements without a result set.
  pub column_li: Vec<ColumnDesc>,
  /// Materialized rows.
  pub row_li: Vec<Vec<OwnedDatum>>,
}

impl SqlOutcome {
  /// Builds an outcome carrying only a command tag.
  pub(crate) fn tagged(tag: impl Into<String>) -> Self {
    Self {
      tag: tag.into(),
      ..Self::default()
    }
  }

  /// Rows affected or returned, as reported by `GET DIAGNOSTICS ROW_COUNT`.
  pub(crate) fn row_count(&self) -> usize {
    for token in self.tag.split_ascii_whitespace().rev() {
      if let Ok(value) = token.parse::<usize>() {
        return value;
      }
    }
    if self.column_li.is_empty() {
      0
    } else {
      self.row_li.len()
    }
  }

  /// First scalar cell of the result set, or `NULL` when empty.
  pub(crate) fn first_datum(&self) -> OwnedDatum {
    self
      .row_li
      .first()
      .and_then(|row| row.first())
      .cloned()
      .unwrap_or(OwnedDatum::Null)
  }
}

/// Maps a dynamic SQLSTATE string onto a static code trusted by the wire layer.
///
/// `HostFailure` only exposes `&'static str`, so the common codes a routine can
/// raise are enumerated; anything else collapses to `XX000`.
pub(crate) fn static_sqlstate(code: &str) -> &'static str {
  match code {
    "02000" => "02000",
    "0A000" => "0A000",
    "21000" => "21000",
    "22000" => "22000",
    "22012" => "22012",
    "22023" => "22023",
    "2202E" => "2202E",
    "23502" => "23502",
    "23503" => "23503",
    "23505" => "23505",
    "23514" => "23514",
    "25000" => "25000",
    "25001" => "25001",
    "25P02" => "25P02",
    "25P04" => "25P04",
    "34000" => "34000",
    "3D000" => "3D000",
    "3F000" => "3F000",
    "40001" => "40001",
    "42501" => "42501",
    "42601" => "42601",
    "42701" => "42701",
    "42703" => "42703",
    "42704" => "42704",
    "42804" => "42804",
    "42883" => "42883",
    "428C9" => "428C9",
    "42P01" => "42P01",
    "42P02" => "42P02",
    "42P07" => "42P07",
    "54000" => "54000",
    "54001" => "54001",
    "55P03" => "55P03",
    "57014" => "57014",
    "P0001" => "P0001",
    "P0002" => "P0002",
    "P0003" => "P0003",
    "XX000" => "XX000",
    "XXA01" => "XXA01",
    _ => "XX000",
  }
}

pub(super) fn bind_context(
  auth: &SessionIdentity,
  guc: &HashMap<String, String>,
) -> BindContext<PgDialect> {
  let search_li = effective_search_path(Some(guc));
  let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
  let tz = guc.get("timezone").map_or("UTC", String::as_str);
  BindContext::new(
    auth.tenant_id,
    auth.db_id,
    auth.db_name.as_str(),
    auth.role_name.as_str(),
  )
  .with_search_path(&path_ref_li)
  .with_time_zone(tz)
}

pub(super) fn column_desc(
  output_li: &[anydb_plan::OutputCol],
  name_li: &[LocalHipStr<'static>],
) -> Vec<ColumnDesc> {
  output_li
    .iter()
    .map(|out| ColumnDesc {
      name: name_li
        .get(out.name_id as usize)
        .map_or_else(String::new, |name| name.as_str().to_owned()),
      type_oid: OidMap::oid(out.sql_type).get(),
    })
    .collect()
}

pub(super) fn pl_diag(diag: Box<anydb_pg_err::PgDiag>) -> PlError {
  if diag.sqlstate == "25P04" {
    PlError::SequenceRefill
  } else {
    PlError::raise(diag.sqlstate, diag.message.to_string())
  }
}

pub(super) fn vm_error(error: PlError) -> Error {
  match error {
    PlError::SequenceRefill => Error::Raised(Box::new(Diagnostic::new(
      SqlState::TRANSACTION_TIMEOUT,
      LocalHipStr::from("sequence refill required"),
    ))),
    other => Error::Raised(Box::new(other.to_diag())),
  }
}

/// Whether `sql` starts a statement the DDL dispatcher owns.
pub(super) fn is_pl_utility_ddl(sql: &str) -> bool {
  let trimmed = sql.trim_start_matches(|ch: char| ch.is_whitespace());
  let kw_end = trimmed
    .as_bytes()
    .iter()
    .position(|b| !b.is_ascii_alphanumeric() && *b != b'_')
    .unwrap_or(trimmed.len());
  let kw = &trimmed[..kw_end];
  [
    "create", "alter", "drop", "grant", "revoke", "reassign", "truncate", "comment", "refresh",
  ]
  .iter()
  .any(|keyword| kw.eq_ignore_ascii_case(keyword))
}

//! `COPY FROM`/`COPY TO` with pipelined and pessimistic write paths.

use core::mem::take as mem_take;
use std::rc::Rc;

use anydb_base::{ColId, JsonbDoc, OwnedDatum, PgNumeric, SqlType};
use anydb_index::Handle;
use anydb_sql_dialect::SqlDialect;
use anydb_store::{SqlTxn, TableStore};
use hio::sync::Mutex;

use crate::{
  chunk::DataRow,
  context::ExecContext,
  dml::{compile_probe_li, unique_conflict},
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, datum_text},
  runtime_filter::canonical_encode,
};

/// Wire format of one `COPY` stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyFormat {
  /// PostgreSQL text format.
  Text,
  /// Comma-separated values.
  Csv,
  /// PostgreSQL binary format.
  Binary,
}

impl CopyFormat {
  fn delimiter(self) -> u8 {
    match self {
      Self::Csv => b',',
      Self::Text | Self::Binary => b'\t',
    }
  }
}

/// Result of one `COPY FROM` command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopyReport {
  /// Rows accepted.
  pub row_cnt: u64,
  /// Whether the pipelined path was used.
  pub pipelined: bool,
  /// Pipelined flushes performed.
  pub flush_cnt: u64,
}

/// Static schema of one `COPY FROM` target.
#[derive(Clone, Debug)]
pub struct CopyCfg {
  /// Columns present in each input row.
  pub col_li: Vec<ColId>,
  /// Types of those columns.
  pub col_ty: Vec<SqlType>,
  /// Full table column order.
  pub table_col_li: Vec<ColId>,
  /// Primary-key column.
  pub handle_col: ColId,
}

/// `COPY FROM` executor.
pub struct CopyFromExec {
  store: TableStore,
  txn: Rc<Mutex<SqlTxn>>,
  cfg: CopyCfg,
  format: CopyFormat,
  data: Vec<u8>,
  check: Option<Predicate>,
}

impl CopyFromExec {
  /// Creates a `COPY FROM` executor.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    cfg: CopyCfg,
    format: CopyFormat,
    data: Vec<u8>,
  ) -> Self {
    Self {
      store,
      txn,
      cfg,
      format,
      data,
      check: None,
    }
  }

  /// Attaches an RLS `WITH CHECK` predicate enforced for every copied row.
  pub fn with_check(mut self, check: Predicate) -> Self {
    self.check = Some(check);
    self
  }

  /// Parses and inserts every input row.
  ///
  /// The parser yields one row at a time, so a large `COPY` never materializes
  /// the whole relation first. The pipelined `flush_chunk` path is used only
  /// when the transaction is optimistic, lock-free and savepoint-free; a
  /// pessimistic `BEGIN` falls back to bounded local batches.
  pub async fn run<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<CopyReport> {
    let pipelined = {
      let txn = ctx.race(self.txn.lock()).await?;
      txn.can_pipeline()
    };
    let mut report = CopyReport {
      row_cnt: 0,
      pipelined,
      flush_cnt: 0,
    };
    let projection = self.store.full_projection();
    let probe_li = compile_probe_li(&self.store, &projection)?;
    let mut parser = CopyParser::new(&self.data, self.format, &self.cfg.col_ty)?;
    let mut pending = 0usize;
    while let Some(input_row) = parser.next_row()? {
      ctx.checkpoint().await?;
      let value_li: Vec<(ColId, OwnedDatum)> =
        self.cfg.col_li.iter().copied().zip(input_row).collect();
      let full_row = self.full_row(&value_li);
      for (col, val) in self.store.meta().column_li.iter().zip(&full_row) {
        if !col.dropped && col.not_null && val.is_null() {
          return Err(Error::Invalid(
            "null value in column violates not-null constraint",
          ));
        }
      }
      if let Some(check) = &self.check
        && !check.matches_in(&full_row, ctx)?
      {
        return Err(Error::PolicyViolation);
      }
      let handle = self.handle_of(&value_li)?;
      {
        let mut txn = ctx.race(self.txn.lock()).await?;
        if ctx
          .race(self.store.get(&mut txn, &handle, &projection))
          .await?
          .map_err(Error::Store)?
          .is_some()
        {
          return Err(Error::DuplicateKey);
        }
        if unique_conflict(
          &self.store,
          &mut txn,
          &probe_li,
          None,
          (&full_row, &projection),
          ctx,
        )
        .await?
        .is_some()
        {
          return Err(Error::DuplicateKey);
        }
        self
          .store
          .insert(&mut txn, &handle, &value_li)
          .map_err(Error::Store)?;
      }
      report.row_cnt = report.row_cnt.saturating_add(1);
      pending += 1;
      if pending >= 1024 {
        if pipelined {
          let mut txn = ctx.race(self.txn.lock()).await?;
          ctx.race(txn.flush_chunk()).await?.map_err(Error::Store)?;
          report.flush_cnt = report.flush_cnt.saturating_add(1);
        }
        pending = 0;
      }
    }
    if pipelined && pending > 0 {
      let mut txn = ctx.race(self.txn.lock()).await?;
      ctx.race(txn.flush_chunk()).await?.map_err(Error::Store)?;
      report.flush_cnt = report.flush_cnt.saturating_add(1);
    }
    Ok(report)
  }

  fn full_row(&self, value_li: &[(ColId, OwnedDatum)]) -> DataRow {
    self
      .cfg
      .table_col_li
      .iter()
      .map(|col| {
        value_li
          .iter()
          .rev()
          .find(|(supplied, _)| supplied == col)
          .map(|(_, value)| value.clone())
          .or_else(|| {
            self
              .store
              .meta()
              .column(*col)
              .and_then(|meta| meta.default_val.clone())
          })
          .unwrap_or(OwnedDatum::Null)
      })
      .collect()
  }

  fn handle_of(&self, value_li: &[(ColId, OwnedDatum)]) -> Result<Handle> {
    let value = value_li
      .iter()
      .find(|(col, _)| *col == self.cfg.handle_col)
      .map_or(&OwnedDatum::Null, |(_, value)| value);
    Ok(match value {
      OwnedDatum::Int1(value) => Handle::Int(i64::from(*value)),
      OwnedDatum::Int2(value) => Handle::Int(i64::from(*value)),
      OwnedDatum::Int4(value) => Handle::Int(i64::from(*value)),
      OwnedDatum::Int8(value) => Handle::Int(*value),
      OwnedDatum::Null => return Err(Error::Invalid("COPY row has no primary key")),
      other => Handle::Common(
        canonical_encode(other, SqlType::Unknown)
          .ok_or(Error::Invalid("unsupported COPY primary key type"))?,
      ),
    })
  }
}

/// Rejects `COPY <virtual relation> FROM`, including billing views.
///
/// `reject_write` carries the session's read-only diagnostic so this crate
/// never names a protocol-specific authentication type.
pub fn reject_copy_from_system<P: SysViewHostSpi>(
  oid: u32,
  relation: &str,
  reject_write: impl FnOnce(&str) -> Result<()>,
) -> Result<()> {
  if P::is_billing_view(oid) || oid < 16384 {
    return reject_write(relation);
  }
  Ok(())
}

/// Formats rows as PostgreSQL `COPY TO` text.
///
/// Every non-text datum goes through the canonical PostgreSQL text
/// representation and then field escaping, so `numeric`, `bytea`, temporal and
/// boolean values never leak a debug rendering.
pub fn copy_to_text(row_li: &[DataRow], delimiter: char) -> String {
  let mut out = String::new();
  for row in row_li {
    format_copy_text_row(row, delimiter, &mut out);
  }
  out
}

/// Formats each row as one `\n`-terminated PostgreSQL `COPY TO` text frame.
pub fn copy_to_text_row_li(row_li: &[DataRow], delimiter: char) -> Vec<Vec<u8>> {
  let mut out = Vec::with_capacity(row_li.len());
  for row in row_li {
    let mut line = String::new();
    format_copy_text_row(row, delimiter, &mut line);
    out.push(line.into_bytes());
  }
  out
}

fn format_copy_text_row(row: &[OwnedDatum], delimiter: char, out: &mut String) {
  for (index, value) in row.iter().enumerate() {
    if index != 0 {
      out.push(delimiter);
    }
    if value.is_null() {
      out.push_str("\\N");
      continue;
    }
    let text = datum_text(value);
    for ch in text.chars() {
      match ch {
        '\\' => out.push_str("\\\\"),
        '\n' => out.push_str("\\n"),
        '\r' => out.push_str("\\r"),
        '\t' => out.push_str("\\t"),
        value if value == delimiter => {
          out.push('\\');
          out.push(value);
        }
        value => out.push(value),
      }
    }
  }
  out.push('\n');
}

/// Parses one `COPY FROM` payload into rows.
pub fn parse_copy(data: &[u8], format: CopyFormat, col_ty: &[SqlType]) -> Result<Vec<DataRow>> {
  let mut parser = CopyParser::new(data, format, col_ty)?;
  let mut out = Vec::new();
  while let Some(row) = parser.next_row()? {
    out.push(row);
  }
  Ok(out)
}

/// Incremental text/CSV parser.
///
/// CSV fields may be quoted, contain the delimiter and span several lines;
/// `""` inside a quoted field is one literal double quote.
struct CopyParser<'a> {
  data: &'a [u8],
  pos: usize,
  format: CopyFormat,
  col_ty: &'a [SqlType],
}

impl<'a> CopyParser<'a> {
  fn new(data: &'a [u8], format: CopyFormat, col_ty: &'a [SqlType]) -> Result<Self> {
    if format == CopyFormat::Binary {
      return Err(Error::Unsupported("binary COPY FROM"));
    }
    Ok(Self {
      data,
      pos: 0,
      format,
      col_ty,
    })
  }

  fn next_row(&mut self) -> Result<Option<DataRow>> {
    while self.pos < self.data.len() {
      if self.data.get(self.pos) == Some(&b'\n') {
        self.pos += 1;
        continue;
      }
      let field_li = match self.format {
        CopyFormat::Csv => self.csv_row()?,
        CopyFormat::Text => self.text_row()?,
        CopyFormat::Binary => return Err(Error::Unsupported("binary COPY FROM")),
      };
      if field_li.len() != self.col_ty.len() {
        return Err(Error::Invalid(
          "COPY field count does not match the column list",
        ));
      }
      let mut row = Vec::with_capacity(self.col_ty.len());
      for (field, ty) in field_li.into_iter().zip(self.col_ty) {
        row.push(parse_field(&field, *ty)?);
      }
      return Ok(Some(row));
    }
    Ok(None)
  }

  fn text_row(&mut self) -> Result<Vec<String>> {
    let delimiter = self.format.delimiter();
    let mut field_li = Vec::new();
    let mut field: Vec<u8> = Vec::new();
    while let Some(byte) = self.data.get(self.pos).copied() {
      self.pos += 1;
      match byte {
        b'\n' => {
          field_li.push(take(&mut field)?);
          return Ok(field_li);
        }
        b'\r' => {}
        b'\\' => {
          let next = self.data.get(self.pos).copied();
          self.pos += usize::from(next.is_some());
          match next {
            Some(b'n') => field.push(b'\n'),
            Some(b'r') => field.push(b'\r'),
            Some(b't') => field.push(b'\t'),
            Some(b'b') => field.push(8),
            Some(b'f') => field.push(12),
            Some(b'v') => field.push(11),
            Some(b'\\') => field.push(b'\\'),
            Some(b'N') => field.extend_from_slice(b"\\N"),
            Some(other) => field.push(other),
            None => field.push(b'\\'),
          }
        }
        value if value == delimiter => field_li.push(take(&mut field)?),
        value => field.push(value),
      }
    }
    if field.is_empty() && field_li.is_empty() {
      return Ok(Vec::new());
    }
    field_li.push(take(&mut field)?);
    Ok(field_li)
  }

  fn csv_row(&mut self) -> Result<Vec<String>> {
    let delimiter = self.format.delimiter();
    let mut field_li = Vec::new();
    let mut field: Vec<u8> = Vec::new();
    let mut quoted = false;
    while let Some(byte) = self.data.get(self.pos).copied() {
      self.pos += 1;
      match byte {
        b'"' if quoted => {
          if self.data.get(self.pos) == Some(&b'"') {
            self.pos += 1;
            field.push(b'"');
          } else {
            quoted = false;
          }
        }
        b'"' if field.is_empty() => quoted = true,
        b'\n' if !quoted => {
          field_li.push(take(&mut field)?);
          return Ok(field_li);
        }
        b'\r' if !quoted => {}
        value if value == delimiter && !quoted => field_li.push(take(&mut field)?),
        value => field.push(value),
      }
    }
    field_li.push(take(&mut field)?);
    Ok(field_li)
  }
}

fn take(field: &mut Vec<u8>) -> Result<String> {
  String::from_utf8(mem_take(field)).map_err(|_| Error::Invalid("COPY payload is not UTF-8"))
}

fn parse_field(field: &str, ty: SqlType) -> Result<OwnedDatum> {
  if field == "\\N" || field.eq_ignore_ascii_case("null") {
    return Ok(OwnedDatum::Null);
  }
  Ok(match ty {
    SqlType::Bool => OwnedDatum::Bool(matches!(
      field.to_ascii_lowercase().as_str(),
      "t" | "true" | "on" | "yes" | "1"
    )),
    SqlType::Int1 => OwnedDatum::Int1(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY i8 value is invalid"))?,
    ),
    SqlType::Uint1 => OwnedDatum::Uint1(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY u8 value is invalid"))?,
    ),
    SqlType::Int2 => OwnedDatum::Int2(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY int2 value is invalid"))?,
    ),
    SqlType::Uint2 => OwnedDatum::Uint2(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY u16 value is invalid"))?,
    ),
    SqlType::Int4 => OwnedDatum::Int4(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY int4 value is invalid"))?,
    ),
    SqlType::Uint4 => OwnedDatum::Uint4(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY u32 value is invalid"))?,
    ),
    SqlType::Int8 => OwnedDatum::Int8(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY int8 value is invalid"))?,
    ),
    SqlType::Uint8 => OwnedDatum::Uint8(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY u64 value is invalid"))?,
    ),
    SqlType::Int128 => OwnedDatum::Int128(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY i128 value is invalid"))?,
    ),
    SqlType::Uint128 => OwnedDatum::Uint128(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY u128 value is invalid"))?,
    ),
    SqlType::Oid => OwnedDatum::Oid(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY oid value is invalid"))?,
    ),
    SqlType::Float4 => OwnedDatum::Float4(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY float4 value is invalid"))?,
    ),
    SqlType::Float8 => OwnedDatum::Float8(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY float8 value is invalid"))?,
    ),
    SqlType::Numeric => match field.parse::<bigdecimal::BigDecimal>() {
      Ok(decimal) => OwnedDatum::Numeric(PgNumeric::finite(decimal)),
      Err(_) => return Err(Error::Invalid("COPY numeric value is invalid")),
    },
    SqlType::Vector => {
      let inner = field
        .trim_ascii()
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .ok_or(Error::Invalid("COPY vector value is invalid"))?;
      if inner.trim_ascii().is_empty() {
        OwnedDatum::Vector(Vec::new())
      } else {
        let mut out = Vec::new();
        for part in inner.split(',') {
          let val = part
            .trim_ascii()
            .parse::<f32>()
            .map_err(|_| Error::Invalid("COPY vector element is invalid"))?;
          if !val.is_finite() {
            return Err(Error::Invalid("COPY vector element must be finite"));
          }
          out.push(if val == 0.0 { 0.0 } else { val });
        }
        OwnedDatum::Vector(out)
      }
    }
    SqlType::Jsonb => {
      let doc = JsonbDoc::from_json_str(field)
        .map_err(|_| Error::Invalid("COPY jsonb value is invalid"))?;
      OwnedDatum::Jsonb(doc.into_bytes())
    }
    SqlType::Uuid => OwnedDatum::Uuid(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY uuid value is invalid"))?,
    ),
    SqlType::Inet | SqlType::Cidr => OwnedDatum::Inet(
      field
        .parse()
        .map_err(|_| Error::Invalid("COPY inet value is invalid"))?,
    ),
    SqlType::Bytea => OwnedDatum::Bytea(field.as_bytes().to_vec().into()),
    _ => OwnedDatum::Text(field.to_owned().into()),
  })
}

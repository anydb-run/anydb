//! `COPY TO STDOUT` / `COPY FROM STDIN` framing.

use core::fmt::Write as _;

use anydb_exec::{
  CopyFormat, CopyToExec, ExecContext, PhysExec, ScanExec, TableScanExec, ValuesExec,
};

use super::{util_bridge::command_tag, *};

pub(crate) async fn run_copy(
  bridge: &BridgeCtx<'_>,
  plan: &PlanIr,
  plan_ref: &PlanRef<'_>,
  param_li: &[OwnedDatum],
  copy: &CopyNode,
  raw_sql: &str,
) -> PgResult<DmlOut> {
  let (format, delimiter) = parse_copy_wire_format(raw_sql)?;
  if copy.from_stdin {
    let Some(table_id) = copy.table_id else {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "COPY (query) FROM STDIN is not supported",
      ));
    };
    let table = bridge.table_meta(table_id)?;
    let projection = col_ref_li(plan_ref, copy.col_li.clone())?;
    if projection.is_empty() {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "COPY FROM STDIN requires at least one column",
      ));
    }
    let schema = bridge
      .engine
      .dir
      .borrow()
      .schema_by_id(table.tenant_id, table.db_id, table.schema_id)
      .map(|schema| schema.name.as_str().to_owned());
    return Ok(DmlOut {
      copy_in: Some(CopyInPayload {
        insert_sql: copy_insert_sql(&table, schema.as_deref(), &projection)?,
        binary: format == CopyFormat::Binary,
        csv: format == CopyFormat::Csv,
        delimiter,
        col_cnt: projection.len(),
      }),
      ..DmlOut::default()
    });
  }

  let (col_cnt, input) = if let Some(query) = copy.query {
    let row_li = execute_query_plan(bridge, plan, param_li.to_vec(), Some(query), None).await?;
    let col_cnt = row_li
      .first()
      .map_or_else(|| plan.output_li().len(), Vec::len)
      .max(1);
    let input: Box<PhysExec> = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Unknown; col_cnt],
      row_li,
    )));
    (col_cnt, input)
  } else if let Some(table_id) = copy.table_id {
    let table = bridge.table_meta(table_id)?;
    let projection = col_ref_li(plan_ref, copy.col_li.clone())?;
    let col_cnt = projection.len().max(1);
    (
      col_cnt,
      Box::new(table_scan_exec(bridge, &table, &projection)?),
    )
  } else {
    (
      1,
      Box::new(PhysExec::Values(ValuesExec::new(Vec::new(), Vec::new()))),
    )
  };
  let mut exec_ctx = exec_context(bridge, None);
  let (row_cnt, chunk_li) = if format == CopyFormat::Binary {
    pull_binary_chunk_li(*input, &mut exec_ctx, col_cnt).await?
  } else {
    pull_formatted_chunk_li(*input, format, delimiter, &mut exec_ctx).await?
  };
  let col_format_li = match format {
    CopyFormat::Binary => vec![FormatCode::Binary; col_cnt],
    CopyFormat::Text | CopyFormat::Csv => vec![FormatCode::Text; col_cnt],
  };
  Ok(DmlOut {
    affected_cnt: row_cnt,
    row_li: Vec::new(),
    tag: command_tag("COPY", row_cnt),
    auto_id_fetch_cnt: 0,
    copy_in: None,
    copy_out: Some(CopyOutPayload {
      binary: format == CopyFormat::Binary,
      col_format_li,
      chunk_li,
    }),
  })
}

/// Builds the leaf-partition scan that feeds one `COPY TO` stream.
fn table_scan_exec(
  bridge: &BridgeCtx<'_>,
  table: &TableMeta,
  projection: &[ColId],
) -> PgResult<PhysExec> {
  let handle = handle_col(table);
  let store_li = super::partition::collect_target_store_li(bridge, table, handle)?;
  let out_ty: Vec<SqlType> = projection
    .iter()
    .map(|col| {
      table
        .column(*col)
        .map_or(SqlType::Unknown, |column| column.pg_type)
    })
    .collect();
  let initial = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  let mut scan = TableScanExec::new(initial, Rc::clone(&bridge.txn), projection.to_vec(), out_ty)
    .with_parent_meta(table.clone());
  let store_li: Vec<TableStore> = store_li.into_iter().map(|(_, _, store)| store).collect();
  // A partitioned table without leaves keeps the parent store, whose scan
  // emits no row, instead of an empty leaf list the scan cannot index.
  if !store_li.is_empty() {
    scan = scan.with_store_li(store_li);
  }
  Ok(PhysExec::Scan(Box::new(ScanExec::Table(scan))))
}

/// Pulls one scan through `COPY TO` formatting, one input chunk at a time.
async fn pull_formatted_chunk_li(
  scan: PhysExec,
  format: CopyFormat,
  delimiter: u8,
  exec_ctx: &mut ExecContext<PgDialect, PgSysViewProvider>,
) -> PgResult<(usize, Vec<Vec<u8>>)> {
  let copy = CopyToExec::new(Box::new(scan), format).with_delimiter(delimiter);
  let mut exec = PhysExec::CopyTo(Box::new(copy));
  let mut row_cnt = 0_usize;
  let mut chunk_li = Vec::new();
  while let Some(chunk) = exec.next_chunk(exec_ctx).await.map_err(exec_diag)? {
    for row in chunk.into_row_li() {
      if let Some(OwnedDatum::Text(payload)) = row.into_iter().next() {
        for record in split_record_li(payload.as_str().as_bytes(), format) {
          row_cnt = row_cnt.saturating_add(1);
          chunk_li.push(record);
        }
      }
    }
  }
  Ok((row_cnt, chunk_li))
}

/// Splits one `COPY TO` payload into one frame per record.
///
/// Text records escape embedded newlines, so every newline terminates one
/// record. CSV fields may contain quoted newlines, so only unquoted newlines
/// terminate a record.
fn split_record_li(payload: &[u8], format: CopyFormat) -> Vec<Vec<u8>> {
  let mut out = Vec::new();
  let mut start = 0_usize;
  let mut quoted = false;
  for (idx, &byte) in payload.iter().enumerate() {
    match byte {
      b'"' if format == CopyFormat::Csv => quoted = !quoted,
      b'\n' if !quoted => {
        let end = idx.saturating_add(1);
        out.push(payload[start..end].to_vec());
        start = end;
      }
      _ => {}
    }
  }
  if start < payload.len() {
    out.push(payload[start..].to_vec());
  }
  out
}

/// Pulls one scan and encodes PostgreSQL binary `COPY` frames per chunk.
async fn pull_binary_chunk_li(
  mut scan: PhysExec,
  exec_ctx: &mut ExecContext<PgDialect, PgSysViewProvider>,
  col_cnt: usize,
) -> PgResult<(usize, Vec<Vec<u8>>)> {
  let mut row_cnt = 0_usize;
  let mut chunk_li = Vec::new();
  let mut header = Some({
    let mut buf = Vec::with_capacity(19);
    buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    buf.extend_from_slice(&0_u32.to_be_bytes());
    buf.extend_from_slice(&0_u32.to_be_bytes());
    buf
  });
  while let Some(chunk) = scan.next_chunk(exec_ctx).await.map_err(exec_diag)? {
    let row_li = chunk.into_row_li();
    if row_li.is_empty() {
      continue;
    }
    let mut frame = Vec::with_capacity(row_li.len() * col_cnt * 12);
    let mut field_buf = Vec::with_capacity(64);
    for row in &row_li {
      let ncol = i16::try_from(row.len())
        .map_err(|_| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "too many COPY columns"))?;
      frame.extend_from_slice(&ncol.to_be_bytes());
      for cell in row {
        if cell.is_null() {
          frame.extend_from_slice(&(-1_i32).to_be_bytes());
          continue;
        }
        field_buf.clear();
        encode_datum_binary(cell.as_datum(), &mut field_buf)
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        let len = i32::try_from(field_buf.len())
          .map_err(|_| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "COPY field exceeds i32"))?;
        frame.extend_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(&field_buf);
      }
    }
    row_cnt = row_cnt.saturating_add(row_li.len());
    if let Some(header) = header.take() {
      let mut first = header;
      first.extend_from_slice(&frame);
      chunk_li.push(first);
    } else {
      chunk_li.push(frame);
    }
  }
  if let Some(header) = header {
    chunk_li.push(header);
  }
  chunk_li.push((-1_i16).to_be_bytes().to_vec());
  Ok((row_cnt, chunk_li))
}

/// Builds the parameterized `INSERT` that consumes one `COPY FROM STDIN` row.
fn copy_insert_sql(
  table: &TableMeta,
  schema: Option<&str>,
  projection: &[ColId],
) -> PgResult<String> {
  let mut sql = String::with_capacity(32 + projection.len() * 16);
  sql.push_str("INSERT INTO ");
  if let Some(schema) = schema {
    push_quoted_ident(&mut sql, schema);
    sql.push('.');
  }
  push_quoted_ident(&mut sql, table.name.as_str());
  sql.push_str(" (");
  for (idx, col_id) in projection.iter().enumerate() {
    let Some(col) = table.column(*col_id) else {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "COPY column does not exist",
      ));
    };
    if idx > 0 {
      sql.push_str(", ");
    }
    push_quoted_ident(&mut sql, col.name.as_str());
  }
  sql.push_str(") VALUES (");
  for idx in 0..projection.len() {
    if idx > 0 {
      sql.push_str(", ");
    }
    let _ = write!(sql, "${}", idx + 1);
  }
  sql.push(')');
  Ok(sql)
}

/// Appends one identifier quoted with the PostgreSQL double-quote rule.
fn push_quoted_ident(out: &mut String, name: &str) {
  out.push('"');
  for ch in name.chars() {
    if ch == '"' {
      out.push('"');
    }
    out.push(ch);
  }
  out.push('"');
}

/// Parses the wire format options of one `COPY` statement.
fn parse_copy_wire_format(raw_sql: &str) -> PgResult<(CopyFormat, u8)> {
  // The planner already parsed the statement, so a failure here is a real
  // internal inconsistency. Guessing a format would silently decode a binary
  // stream as text.
  let parsed = parse(raw_sql).map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  let mut format = CopyFormat::Text;
  let mut delimiter_opt = None;
  for stmt_id in &parsed.stmt_li {
    if let Stmt::Copy(copy) = parsed.arena.stmt(*stmt_id) {
      for opt_id in parsed.arena.list_slice(copy.option_li) {
        if let Node::CopyOption(CopyOption { name, value, .. }) = parsed.arena.node(*opt_id) {
          let key = name.as_str().to_ascii_lowercase();
          if key == "binary" {
            format = CopyFormat::Binary;
          } else if key == "format"
            && let Some(val) = value
          {
            let text = copy_value_text(val);
            if text.eq_ignore_ascii_case("binary") {
              format = CopyFormat::Binary;
            } else if text.eq_ignore_ascii_case("csv") {
              format = CopyFormat::Csv;
            } else if text.eq_ignore_ascii_case("text") {
              format = CopyFormat::Text;
            } else {
              return Err(pg_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                format!("COPY format \"{text}\" is not supported"),
              ));
            }
          } else if key == "delimiter"
            && let Some(val) = value
          {
            delimiter_opt = Some(copy_value_text(val));
          }
        }
      }
    }
  }
  let delimiter = match delimiter_opt {
    Some(text) => validate_delimiter(text, format)?,
    None => default_delimiter(format),
  };
  Ok((format, delimiter))
}

/// Extracts the text of one `COPY` option value.
fn copy_value_text<'a>(value: &'a CopyValue<'_>) -> &'a str {
  match value {
    CopyValue::Name(ident) => ident.as_str(),
    CopyValue::String(text) => text.as_str(),
    CopyValue::Bool(true) => "true",
    CopyValue::Bool(false) => "false",
    _ => "",
  }
}

/// Default delimiter of one wire format.
const fn default_delimiter(format: CopyFormat) -> u8 {
  match format {
    CopyFormat::Csv => b',',
    CopyFormat::Text | CopyFormat::Binary => b'\t',
  }
}

/// Validates an explicit `DELIMITER` option.
///
/// PostgreSQL requires a single one-byte character; a multi-byte character
/// cannot be represented in the wire format and is rejected instead of
/// silently falling back to the tab delimiter.
fn validate_delimiter(text: &str, format: CopyFormat) -> PgResult<u8> {
  let bytes = text.as_bytes();
  if bytes.len() != 1 {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "COPY delimiter must be a single one-byte character",
    ));
  }
  let byte = bytes[0];
  if byte == b'\n' || byte == b'\r' || (format == CopyFormat::Csv && byte == b'"') {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "COPY delimiter is not allowed by the wire format",
    ));
  }
  Ok(byte)
}

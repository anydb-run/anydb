//! `COPY TO STDOUT` / `COPY FROM STDIN` framing.

use core::fmt::Write as _;

use super::{util_bridge::command_tag, *};

pub(crate) async fn run_copy(
  bridge: &BridgeCtx<'_>,
  plan: &PlanIr,
  plan_ref: &PlanRef<'_>,
  param_li: &[OwnedDatum],
  copy: &CopyNode,
  raw_sql: &str,
) -> PgResult<DmlOut> {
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
    let (binary, delimiter) = parse_copy_wire_format(raw_sql);
    let schema = bridge
      .engine
      .dir
      .borrow()
      .schema_by_id(table.tenant_id, table.db_id, table.schema_id)
      .map(|schema| schema.name.as_str().to_owned());
    return Ok(DmlOut {
      copy_in: Some(CopyInPayload {
        insert_sql: copy_insert_sql(&table, schema.as_deref(), &projection)?,
        binary,
        delimiter: u8::try_from(delimiter).unwrap_or(b'\t'),
        col_cnt: projection.len(),
      }),
      ..DmlOut::default()
    });
  }
  let (row_li, fallback_col_cnt) = if let Some(query) = copy.query {
    let row_li = execute_query_plan(bridge, plan, param_li.to_vec(), Some(query), None).await?;
    let col_cnt = plan.output_li().len().max(1);
    (row_li, col_cnt)
  } else if let Some(table_id) = copy.table_id {
    let table = bridge.table_meta(table_id)?;
    let store = TableStore::new(table.clone(), handle_col(&table)).map_err(store_error_diag)?;
    let projection = col_ref_li(plan_ref, copy.col_li.clone())?;
    let col_cnt = projection.len().max(1);
    let mut txn = bridge.txn.lock().await;
    let pair_li = store
      .scan(&mut txn, None, None, SCAN_LIMIT, &projection)
      .await
      .map_err(store_error_diag)?;
    let row_li = pair_li
      .into_iter()
      .map(|(_, value_li)| {
        projection
          .iter()
          .map(|col| {
            value_li
              .iter()
              .find(|(id, _)| id == col)
              .map_or(OwnedDatum::Null, |(_, value)| value.clone())
          })
          .collect()
      })
      .collect();
    (row_li, col_cnt)
  } else {
    (Vec::new(), 1)
  };

  let (binary, delimiter) = parse_copy_wire_format(raw_sql);
  let col_cnt = row_li.first().map_or(fallback_col_cnt, Vec::len).max(1);
  let (col_format_li, chunk_li) = if binary {
    let mut chunk_li = Vec::with_capacity(row_li.len().max(1) + 1);
    let mut header = Some({
      let mut buf = Vec::with_capacity(19);
      buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
      buf.extend_from_slice(&0_u32.to_be_bytes());
      buf.extend_from_slice(&0_u32.to_be_bytes());
      buf
    });
    let mut field_buf = Vec::with_capacity(64);
    for (idx, row) in row_li.iter().enumerate() {
      let mut frame = Vec::with_capacity(2 + row.len() * 12);
      let ncol = i16::try_from(row.len())
        .map_err(|_| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "too many COPY columns"))?;
      frame.extend_from_slice(&ncol.to_be_bytes());
      for cell in row {
        if cell.is_null() {
          frame.extend_from_slice(&(-1_i32).to_be_bytes());
        } else {
          field_buf.clear();
          encode_datum_binary(cell.as_datum(), &mut field_buf)
            .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
          let len = i32::try_from(field_buf.len())
            .map_err(|_| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "COPY field exceeds i32"))?;
          frame.extend_from_slice(&len.to_be_bytes());
          frame.extend_from_slice(&field_buf);
        }
      }
      if idx == 0 {
        // PostgreSQL emits the stream header together with the first row.
        let mut first = header.take().unwrap_or_default();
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
    (vec![FormatCode::Binary; col_cnt], chunk_li)
  } else {
    let chunk_li = copy_to_text_row_li(&row_li, delimiter);
    (vec![FormatCode::Text; col_cnt], chunk_li)
  };
  Ok(DmlOut {
    affected_cnt: row_li.len(),
    row_li: Vec::new(),
    tag: command_tag("COPY", row_li.len()),
    auto_id_fetch_cnt: 0,
    copy_in: None,
    copy_out: Some(CopyOutPayload {
      binary,
      col_format_li,
      chunk_li,
    }),
  })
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

fn parse_copy_wire_format(raw_sql: &str) -> (bool, char) {
  let Ok(parsed) = parse(raw_sql) else {
    let upper = raw_sql.to_ascii_uppercase();
    return (
      upper.contains("FORMAT BINARY") || upper.ends_with("BINARY"),
      '\t',
    );
  };
  let mut binary = false;
  let mut delimiter = '\t';
  for stmt_id in &parsed.stmt_li {
    if let Stmt::Copy(copy) = parsed.arena.stmt(*stmt_id) {
      for opt_id in parsed.arena.list_slice(copy.option_li) {
        if let Node::CopyOption(CopyOption { name, value, .. }) = parsed.arena.node(*opt_id) {
          let key = name.as_str().to_ascii_lowercase();
          if key == "binary" {
            binary = true;
          } else if key == "format"
            && let Some(val) = value
          {
            let text = match val {
              CopyValue::Name(ident) => ident.as_str(),
              CopyValue::String(s) => s.as_str(),
              CopyValue::Bool(flag) => {
                if *flag {
                  "true"
                } else {
                  "false"
                }
              }
              _ => "",
            };
            if text.eq_ignore_ascii_case("binary") {
              binary = true;
            } else if text.eq_ignore_ascii_case("csv") {
              delimiter = ',';
            }
          } else if key == "delimiter"
            && let Some(CopyValue::String(s)) = value
            && let Some(ch) = s.as_str().chars().next()
          {
            delimiter = ch;
          }
        }
      }
    }
  }
  (binary, delimiter)
}

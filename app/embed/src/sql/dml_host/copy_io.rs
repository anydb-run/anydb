//! `COPY TO STDOUT` / `COPY FROM STDIN` framing.

use anydb_exec::{
  CopyFormat, CopyToExec, InsertCfg, InsertExec, PhysExec, ScanExec, TableScanExec, ValuesExec,
};

use super::{util_bridge::command_tag, *};
use crate::sql::copy_stream::CopyOutStream;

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
    let col_ty_li = projection
      .iter()
      .map(|col| {
        table
          .column(*col)
          .map_or(SqlType::Unknown, |column| column.pg_type)
      })
      .collect();
    return Ok(DmlOut {
      copy_in: Some(CopyInPayload {
        table_id,
        col_li: projection.clone(),
        col_ty_li,
        fence: anydb_catalog::SchemaFence::from_meta(&table),
        format,
        binary: format == CopyFormat::Binary,
        col_cnt: projection.len(),
      }),
      ..DmlOut::default()
    });
  }

  let (col_cnt, input, row_cnt) = if let Some(query) = copy.query {
    let row_li = execute_query_plan(bridge, plan, param_li.to_vec(), Some(query), None).await?;
    let col_cnt = row_li
      .first()
      .map_or_else(|| plan.output_li().len(), Vec::len)
      .max(1);
    let row_cnt = row_li.len();
    let input: Box<PhysExec> = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Unknown; col_cnt],
      row_li,
    )));
    (col_cnt, input, row_cnt)
  } else if let Some(table_id) = copy.table_id {
    let table = bridge.table_meta(table_id)?;
    let projection = col_ref_li(plan_ref, copy.col_li.clone())?;
    let col_cnt = projection.len().max(1);
    let row_cnt = count_table_rows(bridge, &table).await?;
    (
      col_cnt,
      Box::new(table_scan_exec(bridge, &table, &projection)?),
      row_cnt,
    )
  } else {
    (
      1,
      Box::new(PhysExec::Values(ValuesExec::new(Vec::new(), Vec::new()))),
      0,
    )
  };
  // The scan streams one chunk per pull; only the wire header is built here.
  let exec: PhysExec = if format == CopyFormat::Binary {
    *input
  } else {
    PhysExec::CopyTo(Box::new(
      CopyToExec::new(input, format).with_delimiter(delimiter),
    ))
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
    copy_out: Some(CopyOutPlan {
      payload: CopyOutPayload {
        binary: format == CopyFormat::Binary,
        col_format_li,
      },
      stream: CopyOutStream::new(exec, format, !bridge.explicit_txn),
    }),
  })
}

/// Counts the rows of one relation without materializing them.
///
/// The tag of a `COPY TO` stream carries the row count, and the wire protocol
/// sends it before the first chunk. The bounded page scan keeps that contract
/// without retaining a single formatted byte.
async fn count_table_rows(bridge: &BridgeCtx<'_>, table: &TableMeta) -> PgResult<usize> {
  const PAGE: u32 = 1024;
  let handle = handle_col(table);
  let store_li = super::partition::collect_target_store_li(bridge, table, handle)?;
  let mut txn = bridge.txn.lock().await;
  let mut total = 0_usize;
  for (_, _, store) in store_li {
    let mut start: Option<Vec<u8>> = None;
    loop {
      let page = store
        .scan(&mut txn, start.as_deref(), None, PAGE, &[])
        .await
        .map_err(store_error_diag)?;
      let page_len = page.len();
      total = total.saturating_add(page_len);
      if page_len < PAGE as usize {
        break;
      }
      start = page
        .last()
        .and_then(|(raw_key, _)| super::scan::next_handle_start(&store, raw_key));
      if start.is_none() {
        break;
      }
    }
  }
  Ok(total)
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

/// Splits one `COPY TO` payload into one frame per record.
///
/// Text records escape embedded newlines, so every newline terminates one
/// record. CSV fields may contain quoted newlines, so only unquoted newlines
/// terminate a record.
pub(crate) fn split_record_li(payload: &[u8], format: CopyFormat) -> Vec<Vec<u8>> {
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

/// Inserts every decoded `COPY FROM STDIN` row through the shared insert
/// operator.
///
/// One `InsertExec` consumes the whole payload, so statement-level
/// `BEFORE`/`AFTER INSERT` triggers fire once regardless of the row count.
/// Partition routing, defaults, generated columns, constraints, identity
/// allocation and the GIN/HNSW hooks stay on their normal path.
pub(crate) async fn run_copy_from(
  bridge: &BridgeCtx<'_>,
  payload: &CopyInPayload,
  source_row_li: Vec<DataRow>,
) -> PgResult<u64> {
  if source_row_li.is_empty() {
    return Ok(0);
  }
  let table = bridge.table_meta(payload.table_id)?;
  // A concurrent descriptor change between the COPY statement and its data
  // stream must reject the commit instead of writing under a stale schema.
  bridge.txn.lock().await.set_schema_fence(payload.fence);
  let target_col_li = payload.col_li.clone();
  super::default::reject_generated_insert(&table, &target_col_li)?;
  let handle = handle_col(&table);
  let store = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  let full = store.full_projection();
  let mut cfg_col_li = target_col_li.clone();
  let mut default_col_li = Vec::new();
  for col in &full {
    if target_col_li.contains(col) || Some(*col) == table.identity_col {
      continue;
    }
    let Some(column) = table.column(*col) else {
      continue;
    };
    if column.attgenerated != GeneratedKind::None {
      continue;
    }
    if let Some(OwnedDatum::Text(expr)) = &column.default_val
      && !super::run::is_nextval_expr(expr.as_str())
    {
      cfg_col_li.push(*col);
      default_col_li.push((*col, expr.to_string()));
    }
  }
  let pk_col_li = pk_col_li(&table).map_or_else(Vec::new, <[ColId]>::to_vec);
  let row_id_li = if pk_col_li.is_empty() {
    reserve_row_id_li(bridge, &table, source_row_li.len()).await?
  } else {
    Vec::new()
  };
  let mut host = super::host::EmbedDmlHost::new(
    bridge,
    super::host::HostCfg {
      table: table.clone(),
      store,
      kind: super::host::HostKind::Insert,
      target_col_li: target_col_li.clone(),
      conflict_update_col_li: Vec::new(),
      row_id_li,
      defer_autoid: false,
    },
  );
  host.fire_before_stmt(DmlEvent::Insert).await?;
  let mut default_host = if default_col_li.is_empty() {
    None
  } else {
    bridge.routine_host()
  };
  let mut input_row_li = Vec::with_capacity(source_row_li.len());
  for source_row in source_row_li {
    let mut supplied = Vec::with_capacity(target_col_li.len());
    for (&col, value) in target_col_li.iter().zip(source_row) {
      let value = match table.column(col) {
        Some(column) => coerce_for_column(column, value)?,
        None => value,
      };
      supplied.push((col, value));
    }
    let mut row = Vec::with_capacity(cfg_col_li.len());
    for col in &cfg_col_li {
      if let Some((_, value)) = supplied.iter().rev().find(|(id, _)| id == col) {
        row.push(value.clone());
        continue;
      }
      let Some((_, expr)) = default_col_li.iter().find(|(id, _)| id == col) else {
        row.push(OwnedDatum::Null);
        continue;
      };
      let value = match default_host.as_mut() {
        Some(default_host) => {
          prefetch_default_nextval_li(bridge, expr).await?;
          let raw = default_host
            .eval_row_expr(&table, expr.as_str(), None, None)
            .map_err(pl_diag_err)?;
          coerce_for_column(
            table
              .column(*col)
              .ok_or_else(|| internal("default column is missing"))?,
            raw,
          )?
        }
        None => OwnedDatum::Null,
      };
      row.push(value);
    }
    input_row_li.push(row);
  }
  let input = values_exec(input_type_li(&table, &cfg_col_li), input_row_li);
  let cfg = InsertCfg {
    col_li: cfg_col_li,
    table_col_li: full.clone(),
    pk_col_li,
    out_ty: Vec::new(),
    where_pred: None,
  };
  let mut exec = InsertExec::new(
    TableStore::new(table.clone(), handle).map_err(store_error_diag)?,
    Rc::clone(&bridge.txn),
    input,
    cfg,
  )
  .map_err(exec_diag)?;
  if let Some(auto_id) = super::run::deferred_identity(bridge, &table, &full, false)? {
    exec = exec.with_auto_id(auto_id);
  }
  let mut exec_ctx = exec_context(bridge, None);
  Box::pin(pull_exec(&mut exec, &mut host, &mut exec_ctx)).await?;
  Ok(exec.inserted_cnt().max(host.affected_cnt()) as u64)
}

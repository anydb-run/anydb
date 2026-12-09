//! Column default evaluation and distributed sequence prefetching.

use super::*;

/// Rejects explicit `INSERT` target lists naming `GENERATED ALWAYS` columns.
pub(super) fn reject_generated_insert(table: &TableMeta, target_col_li: &[ColId]) -> PgResult<()> {
  for col_id in target_col_li {
    if let Some(col) = table.column(*col_id)
      && col.attgenerated != GeneratedKind::None
    {
      return Err(pg_error(
        "428C9",
        format!(
          "cannot insert a non-DEFAULT value into column \"{}\"",
          col.name.as_str()
        ),
      ));
    }
  }
  Ok(())
}

/// Rejects explicit updates to a `GENERATED ALWAYS` column.
pub(super) fn reject_generated_update_col(table: &TableMeta, col_id: ColId) -> PgResult<()> {
  if let Some(col) = table.column(col_id)
    && col.attgenerated != GeneratedKind::None
  {
    return Err(pg_error(
      "428C9",
      format!(
        "column \"{}\" can only be updated to DEFAULT",
        col.name.as_str()
      ),
    ));
  }
  Ok(())
}

/// Recomputes `GENERATED ALWAYS` columns on `row` and refreshes `img_out` when needed.
pub(super) fn recompute_generated_row_li(
  table: &TableMeta,
  row: &mut [(ColId, OwnedDatum)],
  img_out: &mut Option<RowImage>,
  keep_img: bool,
  host: &mut EmbedRoutineHost,
) -> PgResult<()> {
  let mut img = to_row_image(table, row);
  recompute_generated_with_host(table, &mut img, host)
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  from_row_image(table, &img, row);
  if keep_img {
    *img_out = Some(img);
  }
  Ok(())
}

/// Evaluates every omitted column default for one insert row.
///
/// `full_row` fills omitted columns with the stored expression text so catalog
/// introspection sees the source. Before triggers, constraints or storage run,
/// replace those placeholders with the value PostgreSQL would compute, which
/// keeps volatile defaults such as `now()` per row.
pub(super) async fn apply_default_li(
  bridge: &BridgeCtx<'_>,
  table: &TableMeta,
  supplied: &[(ColId, OwnedDatum)],
  row: &mut [(ColId, OwnedDatum)],
  host: &mut EmbedRoutineHost,
) -> PgResult<()> {
  for (col_id, value) in row.iter_mut() {
    if supplied.iter().any(|(id, _)| id == col_id) {
      continue;
    }
    let Some(meta) = table.column(*col_id) else {
      continue;
    };
    if meta.attgenerated != GeneratedKind::None {
      continue;
    }
    let Some(OwnedDatum::Text(expr)) = &meta.default_val else {
      continue;
    };
    // The PL/pgSQL host evaluates defaults synchronously, so reserve every
    // `nextval` value the expression mentions before entering it.
    prefetch_default_nextval_li(bridge, expr.as_str()).await?;
    let raw = host
      .eval_row_expr(table, expr.as_str(), None, None)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    *value = coerce_for_column(meta, raw)?;
  }
  Ok(())
}

/// Reserves one value for every `nextval('...')` call in a default expression.
async fn prefetch_default_nextval_li(bridge: &BridgeCtx<'_>, expr: &str) -> PgResult<()> {
  let engine = bridge.engine;
  let auth = bridge.auth;
  for name in nextval_name_li(expr) {
    let resolved = {
      let dir = engine.dir.borrow();
      let qualified = name
        .rsplit_once('.')
        .map(|(schema, seq)| (schema.trim(), seq.trim()));
      match qualified {
        Some((schema_name, seq_name)) => dir
          .schema(auth.tenant_id, auth.db_id, schema_name)
          .and_then(|schema| {
            dir
              .sequence_in(auth.tenant_id, auth.db_id, schema.schema_id, seq_name)
              .map(|entry| (schema.schema_id, entry.meta.name.to_string()))
          }),
        None => dir
          .sequence_in(auth.tenant_id, auth.db_id, DEFAULT_SCHEMA_ID, &name)
          .or_else(|| {
            dir
              .sequence_li(auth.tenant_id, auth.db_id)
              .find(|entry| entry.meta.name.as_str().eq_ignore_ascii_case(&name))
          })
          .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string())),
      }
    };
    let Some((schema_id, seq_name)) = resolved else {
      continue;
    };
    let value = engine
      .alloc_sequence_nextval_for(
        &bridge.sequence,
        (auth.tenant_id, auth.db_id, schema_id, &seq_name),
        bridge.budget,
      )
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    bridge.sequence.borrow_mut().push_allocated(
      auth.tenant_id,
      auth.db_id,
      schema_id,
      &seq_name,
      value,
    );
  }
  Ok(())
}

/// Extracts the sequence names of literal `nextval('...')` calls.
fn nextval_name_li(expr: &str) -> Vec<String> {
  let lower = expr.to_ascii_lowercase();
  let mut out = Vec::new();
  let mut from = 0;
  while let Some(offset) = lower[from..].find("nextval") {
    let mut cursor = from + offset + "nextval".len();
    from = cursor;
    let rest = &expr[cursor..];
    let rest_trim = rest.trim_start();
    cursor += rest.len() - rest_trim.len();
    if !expr[cursor..].starts_with('(') {
      continue;
    }
    cursor += 1;
    let rest = expr[cursor..].trim_start();
    let Some(raw) = rest.strip_prefix('\'') else {
      continue;
    };
    let Some(end) = raw.find('\'') else {
      continue;
    };
    let name = raw[..end].trim();
    if !name.is_empty() {
      out.push(name.to_owned());
    }
  }
  out
}

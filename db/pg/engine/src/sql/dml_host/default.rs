//! Column default evaluation and distributed sequence prefetching.

use anydb_kv::KvClient;

use super::*;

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
/// Reserves one value for every `nextval('...')` call in a default expression.
pub(crate) async fn prefetch_default_nextval_li<B: KvClient>(
  bridge: &BridgeCtx<'_, B>,
  expr: &str,
) -> PgResult<()> {
  let engine = bridge.engine;
  let auth = bridge.auth;
  for name in nextval_name_li(expr) {
    let resolved =
      {
        let dir = engine.catalog.dir.borrow();
        let qualified = name
          .rsplit_once('.')
          .map(|(schema, seq)| (schema.trim(), seq.trim()));
        match qualified {
          Some((schema_name, seq_name)) => dir
            .schema(auth.org_id, auth.db_id, schema_name)
            .and_then(|schema| {
              dir
                .sequence_in(auth.org_id, auth.db_id, schema.schema_id, seq_name)
                .map(|entry| (schema.schema_id, entry.meta.name.to_string()))
            }),
          None => dir
            .sequence_in(auth.org_id, auth.db_id, DEFAULT_SCHEMA_ID, &name)
            .or_else(|| {
              dir
                .sequence_li(auth.org_id, auth.db_id)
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
        (auth.org_id, auth.db_id, schema_id, &seq_name),
        bridge.budget,
      )
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    bridge.sequence.borrow_mut().push_allocated(
      auth.org_id,
      auth.db_id,
      schema_id,
      &seq_name,
      value,
    );
  }
  Ok(())
}

/// Extracts the sequence names of literal `nextval('...')` calls.
pub(crate) fn nextval_name_li(expr: &str) -> Vec<String> {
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

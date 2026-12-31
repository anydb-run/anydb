// Row decode and residual filtering helpers shared by table and point scans.

/// Shared decode and residual filter configuration for locked point/table scans.
pub(crate) struct LockedDecodeSpec<'a> {
  pub(crate) store: &'a TableStore,
  pub(crate) projection: &'a [ColId],
  pub(crate) sys_col_li: &'a [SystemColumn],
  pub(crate) residual: Option<&'a Predicate>,
}

/// Effective projection of one partition child, memoized per logical table.
pub(crate) fn effective_projection<D: SqlDialect>(
  projection: &[ColId],
  parent_meta: Option<&TableMeta>,
  store: &TableStore,
  cache: &mut HashMap<TableId, Rc<[ColId]>>,
) -> Result<Rc<[ColId]>> {
  let table_id = store.meta().table_id;
  if let Some(cached) = cache.get(&table_id) {
    return Ok(Rc::clone(cached));
  }
  let same_schema = parent_meta.is_none_or(|parent| parent.table_id == table_id);
  let proj: Vec<ColId> = if same_schema {
    projection.to_vec()
  } else {
    let parent = parent_meta.ok_or(Error::Invalid("missing parent metadata for partition"))?;
    projection
      .iter()
      .map(|pid| {
        parent
          .column(*pid)
          .and_then(|pcol| {
            store
              .meta()
              .column_li
              .iter()
              .find(|ccol| {
                !ccol.dropped
                  && if D::COLUMN_CASE_SENSITIVE {
                    ccol.name.as_str() == pcol.name.as_str()
                  } else {
                    ccol.name.as_str().eq_ignore_ascii_case(pcol.name.as_str())
                  }
              })
              .map(|ccol| ccol.col_id)
          })
          .unwrap_or(*pid)
      })
      .collect()
  };
  let proj: Rc<[ColId]> = proj.into();
  cache.insert(table_id, Rc::clone(&proj));
  Ok(proj)
}

/// Decodes one serialized row, appends requested system columns, and checks filters.
pub(crate) fn decode_and_filter_row<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  spec: &LockedDecodeSpec<'_>,
  raw_val: &[u8],
  aad: anydb_tuple::RowKeyAad<'_>,
  row_no: u64,
  runtime_filter_li: &[ProbeFilterPred],
  ctx: &ExecContext<D, P, B>,
) -> Result<Option<DataRow>> {
  let (mut row, xmin) = spec
    .store
    .decode_projected_with_xmin(raw_val, spec.projection, aad)
    .map_err(Error::from)?;
  if !spec.sys_col_li.is_empty() {
    append_sys_col(
      &mut row,
      spec.sys_col_li,
      spec.store.meta().pg_oid,
      row_no,
      xmin,
    );
  }
  if let Some(residual) = spec.residual
    && !residual.matches_in(&row, ctx)?
  {
    return Ok(None);
  }
  if !runtime_filter_li.is_empty() && !probe_filter_matches_row(runtime_filter_li, &row) {
    return Ok(None);
  }
  Ok(Some(row))
}

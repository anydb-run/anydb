//! Index key extraction and GIN/HNSW registration helpers.

use super::{
  parse_util::{node_list_name, node_name},
  prelude::*,
};

/// Reorders a child row's values into the parent column order.
pub(super) fn ordered_parent_val_li(
  table_meta: &TableMeta,
  target_meta: &TableMeta,
  val_li: &[(ColId, OwnedDatum)],
) -> Vec<OwnedDatum> {
  table_meta
    .column_li
    .iter()
    .map(|pcol| {
      let child_cid = if target_meta.table_id == table_meta.table_id {
        Some(pcol.col_id)
      } else {
        target_meta
          .column_li
          .iter()
          .find(|ccol| !ccol.dropped && ccol.name.as_str().eq_ignore_ascii_case(pcol.name.as_str()))
          .map(|ccol| ccol.col_id)
      };
      child_cid
        .and_then(|cid| val_li.iter().find(|(c, _)| *c == cid))
        .map_or(OwnedDatum::Null, |(_, v)| v.clone())
    })
    .collect()
}

/// Registers a named GIN text-search index definition in `Tier2State`.
pub(super) fn register_gin_index(
  engine: &EngineCtx,
  table_meta: &TableMeta,
  new_index: &IndexMeta,
  index_name: &str,
  tokenizer: TsConfig,
  expression: bool,
) -> PgResult<()> {
  let Some(&col_id) = new_index.key_col_li.first() else {
    return Err(pg_error(
      SQLSTATE_INVALID_OBJECT_DEFINITION,
      "GIN index requires at least one key column",
    ));
  };
  engine
    .tier2
    .register_gin_named(GinSpec {
      table_id: table_meta.table_id.get(),
      index_id: new_index.index_id.get(),
      phys_table_id: table_meta.phys_table_id,
      col_id,
      tokenizer,
      expression,
      index_name: index_name.to_owned(),
    })
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))
}

/// Builds the post-`CREATE INDEX` GIN snapshot of one table.
pub(super) fn gin_snapshot_with_new(
  engine: &EngineCtx,
  table_meta: &TableMeta,
  new_index: &IndexMeta,
  index_name: &str,
  tokenizer: TsConfig,
) -> Vec<GinEntrySnapshot> {
  let mut snapshot_li = engine
    .tier2
    .gin_snapshot_li_for_table(table_meta.table_id.get());
  if let Some(&col_id) = new_index.key_col_li.first()
    && !snapshot_li
      .iter()
      .any(|item| item.index_id == new_index.index_id.get())
  {
    snapshot_li.push(GinEntrySnapshot {
      table_id: table_meta.table_id.get(),
      index_id: new_index.index_id.get(),
      phys_table_id: table_meta.phys_table_id,
      col_id,
      tokenizer,
      index_name: index_name.to_owned(),
    });
  }
  snapshot_li
}

/// Builds the post-`CREATE INDEX` HNSW snapshot of one table.
pub(super) fn hnsw_snapshot_with_new(
  engine: &EngineCtx,
  table_meta: &TableMeta,
  new_index: &IndexMeta,
  index_name: &str,
  metric: VectorMetric,
) -> Vec<HnswEntrySnapshot> {
  let mut snapshot_li = engine
    .tier2
    .hnsw_snapshot_li_for_table(table_meta.table_id.get());
  if let Some(&col_id) = new_index.key_col_li.first()
    && !snapshot_li
      .iter()
      .any(|item| item.index_id == new_index.index_id.get())
  {
    snapshot_li.push(HnswEntrySnapshot {
      table_id: table_meta.table_id.get(),
      index_id: new_index.index_id.get(),
      phys_table_id: table_meta.phys_table_id,
      scope_id: table_meta.scope_id,
      col_id,
      metric,
      index_name: index_name.to_owned(),
    });
  }
  snapshot_li
}

/// Whether a column type can feed the text-search GIN runtime.
pub(super) const fn gin_text_col(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::TsVector
  )
}

pub(super) fn index_row_from_val_li(val_li: &[(ColId, OwnedDatum)]) -> IndexRow {
  let mut idx_row = IndexRow::new();
  for (cid, val) in val_li {
    idx_row = idx_row.with_field(*cid, val.clone());
  }
  idx_row
}

pub(super) fn backfill_one_index_entry(
  txn: &mut SqlTxn,
  spec: &IndexSpec,
  h: &Handle,
  val_li: &[(ColId, OwnedDatum)],
) -> PgResult<()> {
  let idx_row = index_row_from_val_li(val_li);
  if let Ok(Some(entry)) = spec.entry(&idx_row, h) {
    txn.put(&entry.key, &entry.value).map_err(store_diag)?;
  }
  Ok(())
}

pub(super) type IndexColCfg = (String, Option<TsConfig>);

/// Extracts the base column name and optional `TsConfig` from an index key expression.
pub(super) fn extract_index_col_name(
  arena: &AstArena<'_>,
  expr_id: ExprAstId,
  is_gin: bool,
) -> PgResult<Option<IndexColCfg>> {
  let mut cur = expr_id;
  loop {
    match arena.expr(cur) {
      Expr::ColumnRef { field_li, .. } => {
        let Some(cname) = arena
          .list_slice(*field_li)
          .iter()
          .filter_map(|id| node_name(arena, *id))
          .next_back()
        else {
          return Ok(None);
        };
        return Ok(Some((cname, None)));
      }
      Expr::Collate { expr, .. } => cur = *expr,
      Expr::Func { name, arg_li, .. } if is_gin => {
        let Ok(fname) = node_list_name(arena, *name) else {
          return Ok(None);
        };
        let arg_slice = arena.list_slice(*arg_li);
        if fname.eq_ignore_ascii_case("to_tsvector")
          && let Some(&last_id) = arg_slice.last()
          && let Node::Expr(Expr::ColumnRef { field_li, .. }) = arena.node(last_id)
        {
          let cfg_opt = match arg_slice {
            [_doc] => Some(TsConfig::Auto),
            [cfg_node, _doc] => {
              let mut cfg_id = *cfg_node;
              while let Node::Expr(Expr::Cast { expr, .. }) = arena.node(cfg_id) {
                cfg_id = expr.node();
              }
              match arena.node(cfg_id) {
                Node::Expr(Expr::Literal {
                  lit: Literal::String { value, .. },
                  ..
                }) => {
                  let cfg =
                    TsConfig::from_name(pg_config_name(value.as_str())).ok_or_else(|| {
                      PgDiag::new(
                        SQLSTATE_UNDEFINED_OBJECT,
                        format!("text search configuration \"{value}\" does not exist"),
                      )
                    })?;
                  Some(cfg)
                }
                _ => None,
              }
            }
            _ => None,
          };
          let Some(cname) = arena
            .list_slice(*field_li)
            .iter()
            .filter_map(|id| node_name(arena, *id))
            .next_back()
          else {
            return Ok(None);
          };
          return Ok(Some((cname, cfg_opt)));
        }
        return Ok(None);
      }
      _ => return Ok(None),
    }
  }
}

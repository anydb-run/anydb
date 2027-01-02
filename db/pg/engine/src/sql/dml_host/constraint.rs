//! Row constraint validation: enums, NOT NULL, CHECK and foreign keys.

use core::cmp::Ordering;

use anydb_base::{DatabaseId, LockStrength, LockWait, SQLSTATE_FOREIGN_KEY_VIOLATION};
use anydb_catalog::{FkAction, FkMatch};
use anydb_exec::cmp_datum;
use anydb_index::{Handle, IndexEntry, Row};
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_tuple::RowKeyAad;
use ihash::{HashMap, HashSet};
use ordkey::prefix_end;

use super::{
  fk_cache::{FkCacheKey, encode_fk_cache_val},
  partition::TargetStoreSpec,
  *,
};
use crate::{
  engine::{IncomingFk, OrgId},
  pl_host::EmbedRoutineHost,
  sql::ddl::compile_index_spec,
};

mod fk_probe;

pub(crate) use fk_probe::validate_fast_update_row;
use fk_probe::{EncodedFkCand, batch_probe_fk_leaves};
pub(super) use fk_probe::{
  FkBatchPrefetchReq, fk_index_of, fk_index_probe_key, prefetch_fk_batch, ref_match,
  validate_fk_li, validate_incoming_fk_li,
};

/// Rejects a value outside one user-defined enum type (`GV8_08`).
pub(in crate::sql) fn check_enum_label(item: &EnumTypeMeta, value: &OwnedDatum) -> PgResult<()> {
  match value {
    OwnedDatum::Null => Ok(()),
    OwnedDatum::Text(text) => {
      if !item.has_label(text.as_str()) {
        return Err(pg_error(
          "22P02",
          format!(
            "invalid input value for enum {}: \"{}\"",
            item.name.as_str(),
            text.as_str()
          ),
        ));
      }
      Ok(())
    }
    OwnedDatum::Array(array) => {
      let raw = array.as_ref();
      for index in 0..raw.len() {
        let Some(elem) = raw.get_owned(index) else {
          return Err(pg_error(
            SQLSTATE_INTERNAL_ERROR,
            format!(
              "corrupted enum array element {index} for enum {}",
              item.name.as_str()
            ),
          ));
        };
        check_enum_label(item, &elem)?;
      }
      Ok(())
    }
    _ => Err(pg_error(
      "22P02",
      format!("invalid input datum type for enum {}", item.name.as_str()),
    )),
  }
}

/// Validates enum labels and NOT NULL columns of one parent-order row.
///
/// Every value is read by its projection slot, so a dropped column that kept
/// its descriptor slot never shifts the validation onto the wrong column.
pub(super) fn validate_enum_not_null<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  bridge: &BridgeCtx<'_, B, P>,
  table: &TableMeta,
  projection: &[ColId],
  row: &[OwnedDatum],
) -> PgResult<()> {
  let has_enum = table
    .column_li
    .iter()
    .any(|col| col.enum_type_oid.is_some());
  let dir = bridge.engine.catalog.dir.borrow();
  for (slot, col) in projection.iter().enumerate() {
    let Some(column) = table.column(*col) else {
      continue;
    };
    if column.dropped {
      continue;
    }
    let Some(value) = row.get(slot) else {
      continue;
    };
    if has_enum
      && let Some(oid) = column.enum_type_oid
      && let Some(item) = dir.enum_by_oid(
        OrgId::new(bridge.auth.tenant_id.get()),
        DatabaseId::new(bridge.auth.db_id.get()),
        oid,
      )
    {
      check_enum_label(item, value)?;
    }
    if column.not_null && value.is_null() {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_NOT_NULL_VIOLATION,
          format!(
            "null value in column \"{}\" violates not-null constraint",
            column.name.as_str()
          ),
        )
        .with_table(table.name.as_str())
        .with_column(column.name.as_str()),
      ));
    }
  }
  for constraint in &table.constraint_li {
    if constraint.kind != ConstraintKind::NotNull {
      continue;
    }
    for cid in &constraint.col_li {
      let Some(slot) = projection.iter().position(|col| col == cid) else {
        continue;
      };
      let Some(column) = table.column(*cid) else {
        continue;
      };
      if column.dropped {
        continue;
      }
      if row.get(slot).is_none_or(OwnedDatum::is_null) {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!(
              "null value in column \"{}\" violates not-null constraint",
              column.name.as_str()
            ),
          )
          .with_table(table.name.as_str())
          .with_column(column.name.as_str())
          .with_constraint(constraint.name.as_str()),
        ));
      }
    }
  }
  Ok(())
}

/// Evaluates every enforced `CHECK` constraint over one image.
pub(super) fn validate_check_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  table: &TableMeta,
  image: &RowImage,
  host: &mut EmbedRoutineHost<B, P>,
) -> PgResult<()> {
  for constraint in &table.constraint_li {
    if constraint.kind != ConstraintKind::Check || !constraint.conenforced {
      continue;
    }
    let Some(raw) = &constraint.expr_raw else {
      continue;
    };
    // A stored CHECK expression is written by this engine in UTF-8, so bytes
    // that fail to decode mean a corrupt catalog entry that must fail the
    // statement instead of silently skipping the validation.
    let expr_sql = str::from_utf8(raw).map_err(|_| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        format!(
          "check constraint \"{}\" expression is not valid UTF-8",
          constraint.name.as_str()
        ),
      )
    })?;
    let ok = host
      .eval_row_expr(table, expr_sql, None, Some(image))
      .map_err(pl_diag_err)?;
    if matches!(ok, OwnedDatum::Bool(false)) {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_CHECK_VIOLATION,
          format!(
            "new row for relation \"{}\" violates check constraint \"{}\"",
            table.name.as_str(),
            constraint.name.as_str()
          ),
        )
        .with_table(table.name.as_str())
        .with_constraint(constraint.name.as_str()),
      ));
    }
  }
  Ok(())
}

/// Pre-resolved referenced table, parent columns and leaf stores of one FK.
pub(super) struct ResolvedFk {
  pub(super) ref_meta: TableMeta,
  pub(super) ref_col_li: Vec<ColId>,
  pub(super) leaf_li: Vec<TargetStoreSpec>,
}

/// Pre-resolved parent key columns and child leaf stores of one incoming FK.
pub(super) struct ResolvedIncomingFk {
  pub(super) ref_col_li: Vec<ColId>,
  pub(super) leaf_li: Vec<TargetStoreSpec>,
}

/// An attached leaf may have different column numbers from its logical root.
pub(super) fn resolve_ref_col_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  bridge: &BridgeCtx<'_, B, P>,
  parent: &TableMeta,
  incoming: &IncomingFk,
) -> PgResult<Vec<ColId>> {
  let bound = &incoming.child.foreign_key_li[incoming.position];
  if bound.ref_table_id == parent.table_id {
    return Ok(bound.ref_col_li.clone());
  }
  let dir = bridge.engine.catalog.dir.borrow();
  let root = dir
    .table_by_id(parent.org_id, parent.db_id, bound.ref_table_id)
    .ok_or_else(|| internal("foreign key partition root missing from directory"))?;
  Ok(image::child_projection(
    &root.meta,
    parent,
    &bound.ref_col_li,
  ))
}

/// Resolve the parent by its database-local identity, independent of the current search path.
pub(in crate::sql) fn resolve_fk_target<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  child: &TableMeta,
  fk: &ForeignKey,
) -> PgResult<(TableMeta, Vec<ColId>)> {
  let dir = engine.catalog.dir.borrow();
  let org_id = child.org_id;
  let db_id = child.db_id;
  let bound = child
    .foreign_key_li
    .iter()
    .find(|item| item.name == fk.name)
    .ok_or_else(|| internal("foreign key missing bound parent"))?;
  let target = dir
    .table_by_id(org_id, db_id, bound.ref_table_id)
    .ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!(
          r#"referenced relation of foreign key "{}" does not exist"#,
          fk.name
        ),
      )
    })?;
  Ok((target.meta.clone(), bound.ref_col_li.clone()))
}

/// Builds a `23503` foreign-key violation diagnostic for child writes.
fn fk_violation_diag(table: &TableMeta, fk: &ForeignKey, detail: Option<&str>) -> Box<PgDiag> {
  let diag = PgDiag::new(
    SQLSTATE_FOREIGN_KEY_VIOLATION,
    format!(
      "insert or update on table \"{}\" violates foreign key constraint \"{}\"",
      table.name.as_str(),
      fk.name.as_str()
    ),
  )
  .with_table(table.name.as_str())
  .with_constraint(fk.name.as_str());
  match detail {
    Some(msg) => Box::new(diag.with_detail(msg)),
    None => Box::new(diag),
  }
}

/// Target leaf and key values of one foreign-key existence probe.
pub(super) struct RefMatchReq<'a> {
  pub(super) ref_meta: &'a TableMeta,
  pub(super) child_meta: &'a TableMeta,
  pub(super) store: &'a TableStore,
  pub(super) ref_col_li: &'a [ColId],
  pub(super) fk_val_li: &'a [OwnedDatum],
  pub(super) exclude_handle: Option<&'a Handle>,
}

/// Parent row images of one incoming foreign-key check.
pub(super) struct IncomingFkCheck<'a> {
  pub(super) parent: &'a TableMeta,
  pub(super) store_meta: &'a TableMeta,
  pub(super) old_row: &'a [(ColId, OwnedDatum)],
  pub(super) new_row: Option<&'a [(ColId, OwnedDatum)]>,
  pub(super) self_handle: Option<&'a Handle>,
}

/// One foreign key checked against an unchanged set of parent leaves.
/// Only the current page and a bounded set of locked parent keys survive
/// between probes, even when the child spans several partitions.
pub(in crate::sql) struct FkHistory<'a> {
  ref_meta: &'a TableMeta,
  ref_col_li: &'a [ColId],
  leaf_li: Vec<TargetStoreSpec>,
  seen: HashSet<Vec<u8>>,
  seen_byte: usize,
}

impl<'a> FkHistory<'a> {
  pub(in crate::sql) fn new<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
    engine: &EngineCtx<B, P>,
    auth: &SessionIdentity,
    ref_meta: &'a TableMeta,
    ref_col_li: &'a [ColId],
  ) -> PgResult<Self> {
    Ok(Self {
      ref_meta,
      ref_col_li,
      leaf_li: super::partition::collect_leaf_store_li(
        engine,
        auth,
        ref_meta,
        handle_col(ref_meta),
      )?,
      seen: HashSet::default(),
      seen_byte: 0,
    })
  }

  pub(in crate::sql) async fn validate_page<B: KvStore + Clone + 'static>(
    &mut self,
    txn: &mut SqlTxn<B>,
    child: &TableMeta,
    fk: &ForeignKey,
    rows: impl IntoIterator<Item = impl AsRef<[OwnedDatum]>>,
  ) -> PgResult<()> {
    let mut cand_li: Vec<EncodedFkCand> = Vec::new();
    for values in rows {
      let values = values.as_ref();
      let has_null = values.iter().any(OwnedDatum::is_null);
      match fk.match_type {
        FkMatch::Simple if has_null => continue,
        FkMatch::Full if has_null => {
          if values.iter().all(OwnedDatum::is_null) {
            continue;
          }
          return Err(fk_violation_diag(
            child,
            fk,
            Some("MATCH FULL does not allow mixing of null and nonnull key values."),
          ));
        }
        FkMatch::Partial => {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "MATCH PARTIAL not yet implemented",
          ));
        }
        _ => {}
      }
      if let Some(encoded) = encode_fk_cache_val(self.ref_meta, self.ref_col_li, values) {
        if !self.seen.contains(&encoded) {
          self.seen_byte += encoded.len();
          self.seen.insert(encoded.clone());
          cand_li.push((encoded, values.to_vec()));
        }
      } else if !self.matches(txn, values, &self.leaf_li).await? {
        return Err(fk_violation_diag(child, fk, None));
      }
    }
    if cand_li.is_empty() {
      return Ok(());
    }
    let outcome =
      batch_probe_fk_leaves(self.ref_meta, self.ref_col_li, &self.leaf_li, &cand_li, txn).await?;
    for (encoded, values) in &cand_li {
      if !outcome.hit_phys_map.contains_key(encoded)
        && !self
          .matches(
            txn,
            values,
            outcome
              .unindexed_leaf_idx_li
              .iter()
              .map(|&i| &self.leaf_li[i]),
          )
          .await?
      {
        return Err(fk_violation_diag(child, fk, None));
      }
    }
    // Rotate only after checking the page, so duplicates within a page
    // always share one probe even at the cache boundary.
    if self.seen.len() > super::scan::SCAN_PAGE as usize
      || self.seen_byte > super::scan::SCAN_PAGE_BYTE
    {
      self.seen.clear();
      self.seen_byte = 0;
    }
    Ok(())
  }

  async fn matches<'b, B: KvStore + Clone + 'static>(
    &self,
    txn: &mut SqlTxn<B>,
    values: &[OwnedDatum],
    leaves: impl IntoIterator<Item = &'b TargetStoreSpec>,
  ) -> PgResult<bool> {
    for (_, child_meta, store) in leaves {
      if ref_match(
        txn,
        RefMatchReq {
          ref_meta: self.ref_meta,
          child_meta,
          store,
          ref_col_li: self.ref_col_li,
          fk_val_li: values,
          exclude_handle: None,
        },
      )
      .await?
      .is_some()
      {
        return Ok(true);
      }
    }
    Ok(false)
  }
}

/// Ensures `cache[idx]` has resolved metadata and leaf stores for `fk`.
fn ensure_resolved_fk<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  bridge: &BridgeCtx<'_, B, P>,
  table: &TableMeta,
  fk: &ForeignKey,
  slot: &'a mut Option<ResolvedFk>,
) -> PgResult<&'a ResolvedFk> {
  if slot.is_none() {
    let (ref_meta, ref_col_li) = resolve_fk_target(bridge.engine, table, fk)?;
    let leaf_li =
      super::partition::collect_target_store_li(bridge, &ref_meta, handle_col(&ref_meta))?;
    *slot = Some(ResolvedFk {
      ref_meta,
      ref_col_li,
      leaf_li,
    });
  }
  slot.as_ref().ok_or_else(|| {
    pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "foreign key cache slot missing after resolution",
    )
  })
}

enum LeafProbeMode {
  Done,
  Pk(Handle),
  Index {
    spec: Box<IndexSpec>,
    cursor: Vec<u8>,
    stop: Vec<u8>,
    seen: HashSet<Vec<u8>>,
  },
  Table {
    col_slot_li: Vec<usize>,
    cursor: super::scan::TablePageCursor,
  },
}

/// Streams matching child rows of one leaf in bounded `SCAN_PAGE` / `SCAN_PAGE_BYTE` pages.
pub(super) struct LeafCascadeCursor<'a> {
  leaf_meta: &'a TableMeta,
  leaf_store: &'a TableStore,
  leaf_full: Vec<ColId>,
  old_val_li: &'a [OwnedDatum],
  mode: LeafProbeMode,
}

type LeafHandleRow = (Handle, Vec<(ColId, OwnedDatum)>);

impl<'a> LeafCascadeCursor<'a> {
  pub(super) fn new(
    child_parent_meta: &TableMeta,
    leaf_meta: &'a TableMeta,
    leaf_store: &'a TableStore,
    child_parent_col_li: &[ColId],
    old_val_li: &'a [OwnedDatum],
  ) -> PgResult<Self> {
    let leaf_full = leaf_store.full_projection();
    let child_col_li = image::child_projection(child_parent_meta, leaf_meta, child_parent_col_li);
    let mut cursor = Self {
      leaf_meta,
      leaf_store,
      leaf_full,
      old_val_li,
      mode: LeafProbeMode::Done,
    };
    if child_col_li.len() != old_val_li.len() {
      return Ok(cursor);
    }
    let paired: Vec<_> = child_col_li
      .iter()
      .copied()
      .zip(old_val_li.iter().cloned())
      .collect();
    if target_pk_col_li(leaf_meta)?.is_some_and(|pk| same_col_set(&child_col_li, pk))
      && let Some(handle) = encode_pk_handle(leaf_meta, &paired)
    {
      cursor.mode = LeafProbeMode::Pk(handle);
    } else if let Some(index) = fk_index_of(leaf_meta, &child_col_li) {
      let spec = compile_index_spec(leaf_meta, index)?;
      if let Some(start) = fk_index_probe_key(leaf_meta, &spec, &child_col_li, old_val_li)?
        && let Some(stop) = prefix_end(&start)
      {
        cursor.mode = LeafProbeMode::Index {
          spec: Box::new(spec),
          cursor: start,
          stop,
          seen: HashSet::default(),
        };
      }
    } else {
      let col_slot_li: Vec<_> = child_col_li
        .iter()
        .filter_map(|cid| cursor.leaf_full.iter().position(|col| col == cid))
        .collect();
      if col_slot_li.len() == child_col_li.len() {
        cursor.mode = LeafProbeMode::Table {
          col_slot_li,
          cursor: super::scan::TablePageCursor::new(),
        };
      }
    }
    Ok(cursor)
  }

  pub(super) async fn next_page<B: KvStore + Clone + 'static>(
    &mut self,
    txn: &mut SqlTxn<B>,
  ) -> PgResult<Option<Vec<LeafHandleRow>>> {
    let txn = &mut *txn.meter_reads();
    match &mut self.mode {
      LeafProbeMode::Done => Ok(None),
      LeafProbeMode::Pk(handle) => {
        let handle = handle.clone();
        self.mode = LeafProbeMode::Done;
        let key = self.leaf_store.row_key(&handle);
        let raw_opt = if txn.can_pipeline() {
          txn.get(&key).await.map_err(store_error_diag)?
        } else {
          txn
            .get_for_update_row(&key, LockStrength::Update, LockWait::Block)
            .await
            .map_err(store_error_diag)?
        };
        let Some(raw) = raw_opt else {
          return Ok(None);
        };
        let val_li = self
          .leaf_store
          .decode(
            &raw,
            &self.leaf_full,
            RowKeyAad::new(txn.keyspace_id(), &key),
          )
          .map_err(store_error_diag)?;
        Ok(Some(vec![(handle, val_li)]))
      }
      LeafProbeMode::Index {
        spec,
        cursor,
        stop,
        seen,
      } => {
        let (done, out) = loop {
          let page = txn
            .scan_scoped(
              self.leaf_meta.phys_table_id,
              (cursor.as_slice(), stop.as_slice()),
              super::scan::SCAN_PAGE,
              false,
            )
            .await
            .map_err(store_error_diag)?;
          let short = page.len() < super::scan::SCAN_PAGE as usize;
          let next_cursor = page.last().map(|(k, _)| [k.as_slice(), &[0]].concat());
          let mut handle_li = Vec::with_capacity(page.len());
          for (key, value) in page {
            let decoded = spec
              .decode(&IndexEntry { key, value })
              .map_err(error_diag)?;
            if seen.insert(decoded.handle.encode_handle()) {
              handle_li.push(decoded.handle);
            }
          }
          let out = if handle_li.is_empty() {
            Vec::new()
          } else {
            let fetched = self
              .leaf_store
              .batch_get(txn, &handle_li, &self.leaf_full)
              .await
              .map_err(store_error_diag)?;
            handle_li
              .into_iter()
              .zip(fetched)
              .filter_map(|(h, r)| r.map(|v| (h, v)))
              .collect()
          };
          let exhausted =
            match next_cursor.filter(|next| !short && (stop.is_empty() || *next < *stop)) {
              Some(next) => {
                *cursor = next;
                false
              }
              None => true,
            };
          if !out.is_empty() || exhausted {
            break (exhausted, out);
          }
        };
        if done {
          self.mode = LeafProbeMode::Done;
        }
        Ok((!out.is_empty()).then_some(out))
      }
      LeafProbeMode::Table {
        col_slot_li,
        cursor,
      } => {
        while let Some(page) = cursor
          .next_page(txn, self.leaf_store, &self.leaf_full)
          .await?
        {
          let out: Vec<_> = page
            .into_iter()
            .filter(|(_, val_li)| {
              col_slot_li.iter().zip(self.old_val_li).all(|(&slot, exp)| {
                val_li
                  .get(slot)
                  .is_some_and(|act| cmp_datum(act, exp) == Ordering::Equal)
              })
            })
            .map(|(h, val_li)| (h, self.leaf_full.iter().copied().zip(val_li).collect()))
            .collect();
          if !out.is_empty() {
            return Ok(Some(out));
          }
        }
        self.mode = LeafProbeMode::Done;
        Ok(None)
      }
    }
  }
}

pub(super) fn incoming_violation(parent: &TableMeta, incoming: &IncomingFk) -> Box<PgDiag> {
  Box::new(
    PgDiag::new(
      SQLSTATE_FOREIGN_KEY_VIOLATION,
      format!(
        "update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
        parent.name.as_str(),
        incoming.fk.name.as_str(),
        incoming.child.name.as_str()
      ),
    )
    .with_table(parent.name.as_str())
    .with_constraint(incoming.fk.name.as_str()),
  )
}

/// Coerces FK columns of one prefetch row, returning `None` when a column is
/// `NULL` or fails coercion so per-row checks surface errors in row order.
pub(super) fn coerce_prefetch_fk_row(
  store_meta: &TableMeta,
  slot_li: &[(ColId, usize)],
  row: &[OwnedDatum],
) -> Option<Vec<OwnedDatum>> {
  let mut fk_val_li = Vec::with_capacity(slot_li.len());
  for (cid, pos) in slot_li {
    let raw = row.get(*pos).cloned().unwrap_or(OwnedDatum::Null);
    let coerced = match store_meta.column(*cid) {
      Some(col) => coerce_for_lookup(col, raw).ok()?,
      None => raw,
    };
    if coerced.is_null() {
      return None;
    }
    fk_val_li.push(coerced);
  }
  Some(fk_val_li)
}

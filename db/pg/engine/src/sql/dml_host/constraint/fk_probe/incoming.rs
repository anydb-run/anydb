//! Incoming RESTRICT foreign-key validation on parent mutations.

use super::*;

/// Invalidates cached parent keys on parent `DELETE`/`UPDATE` and rejects
/// immediate `RESTRICT` violations before mutating storage.
///
/// `CASCADE`, `SET NULL`, `SET DEFAULT`, and `NO ACTION` run after the parent
/// row mutation via [`super::super::super::cascade::apply_incoming_fk_li`].
pub(in super::super::super) async fn validate_incoming_fk_li<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  bridge: &BridgeCtx<'_, B, P>,
  incoming_li: &[IncomingFk],
  cache: &mut [Option<ResolvedIncomingFk>],
  check: IncomingFkCheck<'_>,
  txn: &mut SqlTxn<B>,
) -> PgResult<()> {
  let IncomingFkCheck {
    parent,
    store_meta,
    old_row,
    new_row,
    self_handle,
  } = check;
  bridge
    .fk_ref_cache
    .borrow_mut()
    .invalidate_parent_row(parent, store_meta, old_row, new_row);
  let is_delete = new_row.is_none();
  for (idx, incoming) in incoming_li.iter().enumerate() {
    if incoming.fk.match_type == FkMatch::Partial {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "MATCH PARTIAL not yet implemented",
      ));
    }
    let action = if is_delete {
      incoming.fk.on_delete
    } else {
      incoming.fk.on_update
    };
    if action != FkAction::Restrict {
      continue;
    }
    let slot = &mut cache[idx];
    if slot.is_none() {
      let ref_col_li = resolve_ref_col_li(bridge, parent, incoming)?;
      let leaf_li = super::super::super::partition::collect_target_store_li(
        bridge,
        &incoming.child,
        handle_col(&incoming.child),
      )?;
      *slot = Some(ResolvedIncomingFk {
        ref_col_li,
        leaf_li,
      });
    }
    let resolved = slot.as_ref().ok_or_else(|| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "incoming foreign key cache slot missing after resolution",
      )
    })?;
    let old_val_li: Vec<OwnedDatum> = resolved
      .ref_col_li
      .iter()
      .map(|col_id| col_value(old_row, *col_id))
      .collect();
    if old_val_li.iter().any(OwnedDatum::is_null) {
      continue;
    }
    if let Some(new_row) = new_row {
      let key_unchanged = resolved
        .ref_col_li
        .iter()
        .zip(&old_val_li)
        .all(|(col_id, old)| cmp_datum(&col_value(new_row, *col_id), old) == Ordering::Equal);
      if key_unchanged {
        continue;
      }
    }
    // RESTRICT runs before the mutation. For a self-reference, evaluate
    // the replacement row directly and skip only its old physical image.
    let is_self = incoming.child.table_id == parent.table_id;
    if is_self
      && let Some(row) = new_row
      && incoming
        .fk
        .col_li
        .iter()
        .zip(&old_val_li)
        .all(|(cid, expected)| cmp_datum(&col_value(row, *cid), expected) == Ordering::Equal)
    {
      return Err(incoming_violation(parent, incoming));
    }
    let exclude = self_handle.filter(|_| is_self);
    for (_, leaf_meta, store) in &resolved.leaf_li {
      // Probe the child table using `incoming.fk.col_li` (child column ids),
      // remapping onto partition leaves via `incoming.child`.
      if ref_match(
        txn,
        RefMatchReq {
          ref_meta: &incoming.child,
          child_meta: leaf_meta,
          store,
          ref_col_li: &incoming.fk.col_li,
          fk_val_li: &old_val_li,
          exclude_handle: exclude.filter(|_| leaf_meta.phys_table_id == store_meta.phys_table_id),
        },
      )
      .await?
      .is_some()
      {
        return Err(incoming_violation(parent, incoming));
      }
    }
  }
  Ok(())
}

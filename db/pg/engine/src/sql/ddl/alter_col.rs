//! Column rewrite validation, descriptor CAS helpers, and online `ADD COLUMN`.

use core::mem::replace;

use anydb_base::{DatabaseId, RawUsageDelta, tso_to_hlc_u64};
use anydb_pg_err::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_NOT_NULL_VIOLATION};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_store::{PreparedRow, encode_table_row_xmin_with_cap, fixed_col_width};
use anydb_tuple::{RowKeyAad, RowV2};

use super::{alter_table::column_has_dependents, prelude::*};
use crate::{engine::OrgId, sql::exec_bridge::kv_diag as engine_kv_diag};

mod add;
mod constraints;
mod depend;
mod type_check;
pub(super) mod using;
mod volatility;

pub(super) use add::{
  AddColCtx, AddColEnv, PreparedAddCol, ddl_err_diag, ensure_no_active_add_column_job,
  exec_add_column_online, prepare_add_column, stage_and_apply_add_column,
};
use depend::{dependent_view_message, dependent_view_name};
pub(super) use type_check::sync_missing_val_for_type;
use type_check::{
  StringRewrite, coerce_column_value, encoding_or_narrowing_rewrite, handle_layout_rewrite,
  normalize_text_payload, string_value_changes, strips_bpchar_blanks, validate_typmod_narrowing,
  varchar_narrowing,
};
use using::UsingExpr;

/// Rows fetched per page while validating a column rewrite.
const VALIDATE_SCAN_PAGE: u32 = 1_024;

/// Builds the canonical `23502` diagnostic for a column not-null violation.
fn not_null_diag(table_name: &str, col_name: &str) -> Box<PgDiag> {
  Box::new(
    PgDiag::new(
      SQLSTATE_NOT_NULL_VIOLATION,
      format!("column \"{col_name}\" of relation \"{table_name}\" contains null values"),
    )
    .with_table(table_name)
    .with_column(col_name),
  )
}

/// Persists `embed.meta` plus its dialect extensions through `DdlExecutor` CAS.
pub(super) async fn flush_alter_table_ext<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  embed: &mut EmbedTable,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let tid = embed.meta.table_id.get();
  let part_entry = engine.tier2.part_snapshot_for_table(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    tid,
  );
  let ext_li = catalog_store::encode_table_ext(
    embed.identity_col,
    &embed.fk_li,
    embed.temp_owner,
    &embed.fk_conindid_li,
    part_entry.as_ref(),
  )
  .map_err(store_diag)?;
  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let outcome = executor
    .alter_table_with_ext(&embed.meta, &ext_li, budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  embed.meta.table_version = outcome.table_version;
  engine.catalog.kv.cache().remove(TableKey::new(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    embed.meta.schema_id,
    embed.meta.table_id,
  ));
  engine
    .catalog
    .table_store
    .borrow_mut()
    .remove(&embed.meta.table_id);
  Ok(())
}

/// Inputs of one pre-rewrite column validation.
pub(super) struct ColumnRewriteReq<
  'a,
  'b,
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
> {
  pub(super) engine: &'a EngineCtx<B, P>,
  pub(super) bridge: Option<&'a BridgeCtx<'b, B, P>>,
  /// Table descriptor as it existed before the `ALTER COLUMN` mutated it.
  pub(super) scan_meta: &'a TableMeta,
  /// Position in the original descriptor, including dropped columns.
  pub(super) col_idx: usize,
  /// Column descriptor after the change.
  pub(super) target: &'a ColumnMeta,
  pub(super) check_not_null: bool,
  /// Whether the type or type modifier changed and needs stored-row checks.
  pub(super) check_type: bool,
  pub(super) using: Option<Box<UsingExpr>>,
  pub(super) budget: TimeoutBudget,
}

/// Inputs of one stored-row validation scan.
struct RewriteCheck<'a> {
  old_col: &'a ColumnMeta,
  target: &'a ColumnMeta,
  table_name: &'a str,
  check_not_null: bool,
  check_type: bool,
  requires_empty_table: bool,
}

/// How one stored value is validated and rewritten during `ALTER COLUMN TYPE`.
enum RewriteMode {
  FixedWidth,
  String(StringRewrite),
  Using(Box<UsingExpr>),
}

impl RewriteMode {
  /// Diagnostic for a payload rewrite that dependent objects cannot observe.
  fn dependent_diag(&self) -> &'static str {
    if let Self::String(spec) = self {
      if spec.pad_char {
        return "resizing char values requires rebuilding dependent objects";
      }
      if spec.strip_blanks {
        return "stripping stored char padding requires rebuilding dependent objects";
      }
    }
    "trimming stored varchar values requires rebuilding dependent objects"
  }
}

/// The projection and row buffers are shared by every row in a rewrite.
struct RewriteTarget<'a> {
  store: TableStore,
  target_col: &'a ColumnMeta,
  target_slot: usize,
  sorted: Vec<(ColId, usize)>,
  row: Vec<OwnedDatum>,
  value_li: Vec<(ColId, OwnedDatum)>,
  mode: RewriteMode,
}

/// Decode through the old schema and preserve the original xmin on write.
fn rewrite_stored_row<B: KvStore>(
  txn: &mut SqlTxn<B>,
  old_store: &TableStore,
  target: &mut RewriteTarget<'_>,
  prepared: &PreparedRow<'_>,
  key: &[u8],
  old_len: usize,
) -> PgResult<()> {
  prepared
    .decode_sorted(&target.sorted, &mut target.row)
    .map_err(store_diag)?;
  let value = match &mut target.mode {
    RewriteMode::Using(expr) => expr.eval(&target.row)?,
    RewriteMode::String(spec) if spec.strip_blanks => {
      let value = replace(&mut target.row[target.target_slot], OwnedDatum::Null);
      normalize_text_payload(target.target_col, value)?
    }
    _ => replace(&mut target.row[target.target_slot], OwnedDatum::Null),
  };
  let value = coerce_column_value(target.target_col, value)?;
  if target.target_col.not_null && value.is_null() {
    return Err(not_null_diag(
      old_store.meta().name.as_str(),
      target.target_col.name.as_str(),
    ));
  }
  target.row[target.target_slot] = value;
  target.value_li.clear();
  target.value_li.extend(
    target
      .sorted
      .iter()
      .map(|&(id, slot)| (id, replace(&mut target.row[slot], OwnedDatum::Null))),
  );
  let aad = RowKeyAad::new(txn.keyspace_id(), key);
  let new_raw = encode_table_row_xmin_with_cap(
    target.store.row_schema(),
    &target.value_li,
    prepared.xmin(),
    aad,
    old_len.saturating_add(16),
  )
  .map_err(store_diag)?;
  txn.note_table_write(old_store.meta().phys_table_id, key);
  txn.put(key, &new_raw).map_err(store_diag)?;
  let before_byte = u64::try_from(key.len().saturating_add(old_len)).unwrap_or(u64::MAX);
  let after_byte = u64::try_from(key.len().saturating_add(new_raw.len())).unwrap_or(u64::MAX);
  let delta = i64::try_from(after_byte)
    .unwrap_or(i64::MAX)
    .saturating_sub(i64::try_from(before_byte).unwrap_or(i64::MAX));
  txn.record_usage(RawUsageDelta {
    storage_byte_delta: delta,
    write_row_cnt: 1,
    write_byte: after_byte,
    ..RawUsageDelta::default()
  });
  Ok(())
}

/// Validate and rewrite in a single scan of the original relation.
async fn validate_rewrite_rows<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  store: &TableStore,
  check: &RewriteCheck<'_>,
  mut rewrite_target: Option<&mut RewriteTarget<'_>>,
) -> PgResult<()> {
  let col_id = check.target.col_id;
  let row_prefix = store.row_prefix();
  let mut cursor: Option<Vec<u8>> = None;
  let keyspace_id = txn.keyspace_id();
  let mut checked_dependents = false;
  // Even a NULL fixed slot contributes to every subsequent dense offset.
  // An unsupported layout change needs only a single visible row to reject it.
  let limit = if check.requires_empty_table {
    1
  } else {
    VALIDATE_SCAN_PAGE
  };
  loop {
    let page = store
      .scan_raw_dir(txn, (cursor.as_deref(), None), limit, false)
      .await
      .map_err(store_diag)?;
    if check.requires_empty_table && !page.is_empty() {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!(
          "cannot change type of column \"{}\" of relation \"{}\": changing storage encoding requires a table rewrite",
          check.old_col.name.as_str(),
          check.table_name
        ),
      ));
    }
    let short = page.len() < limit as usize;
    let last_key = page.last().map(|(key, _)| key.clone());
    for (key, raw) in &page {
      let prepared = store
        .prepare_row(raw, RowKeyAad::new(keyspace_id, key))
        .map_err(store_diag)?;
      if let Some(target) = rewrite_target.as_deref_mut()
        && matches!(target.mode, RewriteMode::Using(_))
      {
        rewrite_stored_row(txn, store, target, &prepared, key, raw.len())?;
        continue;
      }
      let value = prepared.decode_col(col_id).map_err(store_diag)?;
      if value.is_null() {
        if check.check_not_null {
          return Err(not_null_diag(check.table_name, check.target.name.as_str()));
        }
      } else if check.check_type {
        validate_typmod_narrowing(check.old_col, check.target, &value)?;
      }
      let Some(target) = rewrite_target.as_deref_mut() else {
        continue;
      };
      let rewrite = match &target.mode {
        RewriteMode::FixedWidth => {
          RowV2::is_dense_frame(raw)
            || (check.old_col.pg_type == SqlType::Float4 && !value.is_null())
        }
        RewriteMode::String(spec) => string_value_changes(check.target, spec, &value)?,
        RewriteMode::Using(_) => false,
      };
      if !rewrite || !prepared.has_col(col_id).map_err(store_diag)? {
        continue;
      }
      if matches!(target.mode, RewriteMode::String(_)) && !checked_dependents {
        if column_has_dependents(store.meta(), check.target)? {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            target.mode.dependent_diag(),
          ));
        }
        checked_dependents = true;
      }
      rewrite_stored_row(txn, store, target, &prepared, key, raw.len())?;
    }
    if short {
      break;
    }
    let Some(last) = last_key else {
      break;
    };
    let Some(handle) = last.strip_prefix(row_prefix.as_slice()) else {
      break;
    };
    let mut next = handle.to_vec();
    next.push(0);
    cursor = Some(next);
  }
  Ok(())
}

/// A table lock does not make an earlier snapshot include rows that committed
/// before the lock was granted. Compare the two committed images without the
/// caller's own overlay. A mismatch requires a fresh transaction.
async fn check_rewrite_snapshot<B: KvStore>(
  backend: &B,
  txn: &SqlTxn<B>,
  store: &TableStore,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if txn.isolation().is_read_committed() && !txn.has_stmt_snapshot() {
    return Ok(());
  }
  let ts = tso_to_hlc_u64(txn.stmt_read_ts());
  let (start, end) = store.row_range().to_kv_bounds();
  let mut range = KeyRange::forward(start, end, VALIDATE_SCAN_PAGE as usize);
  loop {
    let deadline = budget
      .effective_deadline_checked()
      .map_err(|err| Box::new(err.to_diag()))?;
    let prior = backend
      .scan(&range, Some(ts), deadline)
      .await
      .map_err(engine_kv_diag)?;
    let latest = backend
      .scan(&range, None, deadline)
      .await
      .map_err(engine_kv_diag)?;
    if prior != latest {
      return Err(pg_error(
        "40001",
        "table changed since the column rewrite snapshot",
      ));
    }
    let Some(last) = prior.into_iter().next_back() else {
      return Ok(());
    };
    range.start = last.key;
    range.start.push(0);
  }
}

/// Validates every stored row before a `SET NOT NULL` or type rewrite.
///
/// Rows decode through the pre-`ALTER` descriptor, so each value keeps the type
/// it was written under. A null value rejects `SET NOT NULL` with `23502`, and
/// a bound USING expression materializes every tuple; widening a dense fixed
/// column (`int4 -> int8`, `float4 -> float8`) rewrites dense slots and floats.
pub(super) async fn exec_validate_column_rewrite<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  req: ColumnRewriteReq<'_, '_, B, P>,
) -> PgResult<()> {
  let ColumnRewriteReq {
    engine,
    bridge,
    scan_meta,
    col_idx,
    target,
    check_not_null,
    check_type,
    using,
    budget,
  } = req;
  // `UsingExpr::bind` already rejected dependent views when a USING expression
  // is present, so only the plain type change needs the check here.
  if check_type
    && using.is_none()
    && let Some(view_name) = dependent_view_name(engine, bridge, scan_meta, target)
  {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      dependent_view_message(target, &view_name),
    ));
  }
  let old_col = &scan_meta.column_li[col_idx];
  let store = TableStore::new(scan_meta.clone(), handle_col(scan_meta)).map_err(store_diag)?;
  let requires_empty_table = using.is_none()
    && check_type
    && (encoding_or_narrowing_rewrite(old_col, target)
      || handle_layout_rewrite(scan_meta, old_col, target)?);
  let pad_char = matches!(target.pg_type, SqlType::Bpchar | SqlType::BpcharArray)
    || target.elem_type == Some(SqlType::Bpchar);
  let spec = StringRewrite {
    width: varchar_narrowing(old_col, target),
    pad_char,
    strip_blanks: strips_bpchar_blanks(old_col, target),
  };
  let mode = if let Some(expr) = using {
    Some(RewriteMode::Using(expr))
  } else if !check_type || requires_empty_table {
    None
  } else if fixed_col_width(old_col.pg_type) != fixed_col_width(target.pg_type) {
    Some(RewriteMode::FixedWidth)
  } else if pad_char || spec.strip_blanks || spec.width.is_some() {
    Some(RewriteMode::String(spec))
  } else {
    None
  };
  let mut rewrite_target = if let Some(mode) = mode {
    let mut next_meta = scan_meta.clone();
    next_meta.column_li[col_idx] = target.clone();
    let next_store = TableStore::new(next_meta, handle_col(scan_meta)).map_err(store_diag)?;
    let mut sorted: Vec<_> = next_store.full_projection().into_iter().zip(0..).collect();
    let target_slot = scan_meta.column_li[..col_idx]
      .iter()
      .filter(|col| !col.dropped)
      .count();
    sorted.sort_unstable_by_key(|(id, _)| id.get());
    Some(RewriteTarget {
      store: next_store,
      target_col: target,
      target_slot,
      row: vec![OwnedDatum::Null; sorted.len()],
      value_li: Vec::with_capacity(sorted.len()),
      sorted,
      mode,
    })
  } else {
    None
  };
  let check = RewriteCheck {
    old_col,
    target,
    table_name: scan_meta.name.as_str(),
    check_not_null,
    check_type,
    requires_empty_table,
  };
  if let Some(bridge) = bridge {
    let mut txn = bridge.txn.lease().map_err(store_diag)?;
    check_rewrite_snapshot(&engine.kv_backend(), &txn, &store, budget).await?;
    validate_rewrite_rows(&mut txn, &store, &check, rewrite_target.as_mut()).await?;
  } else {
    let mut txn = engine.begin_aux_txn(budget).await.map_err(engine_diag)?;
    // Only standalone SET NOT NULL validation can run without a DDL overlay.
    let result = validate_rewrite_rows(&mut txn, &store, &check, None).await;
    let _ = txn.rollback().await;
    result?;
  }
  Ok(())
}

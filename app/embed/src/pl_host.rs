//! Transactional synchronous PL/pgSQL SQL host (`PlSessionHost`).
//!
//! Preloads active table snapshots from the caller's session/transaction,
//! evaluates embedded SQL statements synchronously through `anydb_plan` and
//! `anydb_exec`, maintains an undo log for `EXCEPTION` savepoint rollback, and
//! flushes surviving mutations back cleanly when the routine finishes.

use core::{cmp::Ordering, mem::take};
use std::collections::BTreeSet;

use anydb_base::{ColId, DatabaseId, OwnedDatum, RoleId, RoleScope, SqlType, TableId, TenantId};
use anydb_catalog::{ConstraintKind, TableMeta};
use anydb_exec::{DataRow, SlotValue, cmp_datum, eval_expr, predicate_holds};
use anydb_expr::ExprId;
use anydb_pg_binder::bind_sql;
use anydb_plan::{
  AggFunc, BindContext, CatalogView, ConflictAction, PlanId, PlanIr, PlanNode, PlanRef,
  RoleContext, StmtKind, TableSnapshot,
};
use anydb_plpgsql::{
  ColumnDesc, Error as PlError, Notice, NoticeLevel, PlSqlHost, Result as PlResult, SqlOutcome,
};
use anydb_sql_ir::SortDir;
use anydb_trigger::RowImage;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::engine::{DEFAULT_SCHEMA_ID, EmbedCatalog};

/// In-memory transactional working copy of one table during PL/pgSQL or trigger execution.
#[derive(Debug, Clone)]
pub(crate) struct PlMemTable {
  /// Catalog descriptor.
  pub meta: TableMeta,
  /// Live row list in table-column ordinal layout (`meta.column_li`).
  pub row_li: Vec<DataRow>,
}

/// Undo record enabling exact KV rollback to an `EXCEPTION` savepoint.
#[derive(Debug, Clone)]
enum PlUndo {
  Insert {
    table: String,
    index: usize,
  },
  Update {
    table: String,
    index: usize,
    old_row: DataRow,
  },
  Delete {
    table: String,
    index: usize,
    old_row: DataRow,
  },
}

/// Synchronous PL/pgSQL & trigger SQL host backed by an undo-capable table snapshot.
pub(crate) struct PlSessionHost {
  catalog: EmbedCatalog,
  bind_ctx: BindContext,
  role_ctx: RoleContext,
  table_map: HashMap<String, PlMemTable>,
  dirty_set: BTreeSet<String>,
  undo_li: Vec<PlUndo>,
  savepoint_li: Vec<usize>,
  plan_li: Vec<PlanIr>,
  plan_cache: HashMap<String, u32>,
  pub notice_li: Vec<(NoticeLevel, String)>,
  pub txn_commit: bool,
  pub txn_rollback: bool,
}

impl Default for PlSessionHost {
  fn default() -> Self {
    Self::empty()
  }
}

impl PlSessionHost {
  /// Empty standalone host for `DO` blocks or functions without table state.
  pub fn empty() -> Self {
    let role_id = RoleId::new(1);
    let tenant_id = TenantId::new(1);
    let db_id = DatabaseId::new(1);
    let mut catalog = EmbedCatalog::default();
    catalog.schema_li.push(anydb_plan::SchemaMeta {
      schema_id: DEFAULT_SCHEMA_ID,
      db_id,
      name: LocalHipStr::from("public"),
      owner_role_id: role_id,
    });
    Self {
      catalog,
      bind_ctx: BindContext::new(tenant_id, db_id, "anydb", "anydb"),
      role_ctx: RoleContext {
        role_id,
        is_superuser: true,
        bypass_rls: true,
        scope: RoleScope::ClusterSuperuser,
      },
      table_map: HashMap::new(),
      dirty_set: BTreeSet::new(),
      undo_li: Vec::new(),
      savepoint_li: Vec::new(),
      plan_li: Vec::new(),
      plan_cache: HashMap::new(),
      notice_li: Vec::new(),
      txn_commit: false,
      txn_rollback: false,
    }
  }

  /// Session-bound host backed by `catalog` and preloaded mutable tables.
  pub fn new(
    catalog: EmbedCatalog,
    bind_ctx: BindContext,
    role_ctx: RoleContext,
    table_map: HashMap<String, PlMemTable>,
  ) -> Self {
    Self {
      catalog,
      bind_ctx,
      role_ctx,
      table_map,
      dirty_set: BTreeSet::new(),
      undo_li: Vec::new(),
      savepoint_li: Vec::new(),
      plan_li: Vec::new(),
      plan_cache: HashMap::new(),
      notice_li: Vec::new(),
      txn_commit: false,
      txn_rollback: false,
    }
  }

  /// Returns modified table names alongside their surviving rows.
  pub fn take_dirty(&mut self) -> Vec<PlMemTable> {
    let mut out = Vec::with_capacity(self.dirty_set.len());
    for name in take(&mut self.dirty_set) {
      if let Some(table) = self.table_map.get(&name) {
        out.push(table.clone());
      }
    }
    out
  }

  /// Mounts an ephemeral read-only transition table under `alias` (`OLD TABLE`/`NEW TABLE`).
  pub fn mount_transition_table(
    &mut self,
    alias: &str,
    base_meta: &TableMeta,
    row_li: Vec<DataRow>,
  ) {
    let lower = alias.to_ascii_lowercase();
    let mut meta = base_meta.clone();
    meta.name = LocalHipStr::from(lower.as_str());
    meta.table_id = TableId::new(u64::MAX - self.catalog.table_li.len() as u64);
    meta.rls = false;
    meta.force_rls = false;
    self
      .catalog
      .table_li
      .retain(|snap| !snap.meta.name.as_str().eq_ignore_ascii_case(&lower));
    self.catalog.table_li.push(TableSnapshot {
      rls: false,
      meta: meta.clone(),
      policy_li: Vec::new(),
      fk_li: Vec::new(),
      auto_id_col_li: Vec::new(),
    });
    self.table_map.insert(lower, PlMemTable { meta, row_li });
    self.plan_cache.clear();
  }

  /// Removes a previously mounted transition table alias.
  pub fn unmount_transition_table(&mut self, alias: &str) {
    let lower = alias.to_ascii_lowercase();
    self
      .catalog
      .table_li
      .retain(|snap| !snap.meta.name.as_str().eq_ignore_ascii_case(&lower));
    self.table_map.remove(&lower);
    self.dirty_set.remove(&lower);
    self.plan_cache.clear();
  }

  /// Evaluates a trigger `WHEN (...)` expression against optional `OLD`/`NEW` row images.
  pub fn eval_row_expr(
    &mut self,
    meta: &TableMeta,
    expr_sql: &str,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> PlResult<OwnedDatum> {
    let mut cte_li = Vec::new();
    let mut from_li = Vec::new();
    if let Some(img) = new {
      cte_li.push(format!("new AS ({})", select_row_sql(meta, img)));
      from_li.push("new");
    }
    if let Some(img) = old {
      cte_li.push(format!("old AS ({})", select_row_sql(meta, img)));
      from_li.push("old");
    }
    let query = if cte_li.is_empty() {
      format!("SELECT ({expr_sql})")
    } else {
      format!(
        "WITH {} SELECT ({expr_sql}) FROM {}",
        cte_li.join(", "),
        from_li.join(" CROSS JOIN ")
      )
    };
    let outcome = self.execute_sql(&query, &[])?;
    Ok(
      outcome
        .row_li
        .first()
        .and_then(|row| row.first())
        .cloned()
        .unwrap_or(OwnedDatum::Null),
    )
  }

  fn table_name_for(&self, table_id: TableId) -> PlResult<String> {
    self
      .catalog
      .table_by_id(table_id)
      .map(|snap| snap.meta.name.as_str().to_ascii_lowercase())
      .ok_or_else(|| PlError::raise("42P01", "relation does not exist in PL/pgSQL host"))
  }

  fn eval_node(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
    slot: &SlotValue,
  ) -> PlResult<(String, Vec<DataRow>)> {
    let Some(node) = plan.node(id) else {
      return Err(PlError::raise("XX000", "missing plan node"));
    };
    match node {
      PlanNode::SingleRow => Ok((String::from("SELECT 1"), vec![Vec::new()])),
      PlanNode::Values(values) => {
        let start = values.item_li.start as usize;
        let end = values.item_li.end as usize;
        let expr_li = plan
          .expr_ref_li
          .get(start..end)
          .ok_or_else(|| PlError::raise("XX000", "VALUES range invalid"))?;
        let width = values.col_len.max(1) as usize;
        let mut out = Vec::new();
        for chunk in expr_li.chunks(width) {
          let mut row = Vec::with_capacity(chunk.len());
          for &expr_id in chunk {
            row.push(
              eval_expr(plan, expr_id, &[], slot)
                .map_err(|err| PlError::raise("22000", err.to_string()))?,
            );
          }
          out.push(row);
        }
        Ok((format!("SELECT {}", out.len()), out))
      }
      PlanNode::Scan(scan) => {
        let name = self.table_name_for(scan.table_id)?;
        let Some(table) = self.table_map.get(&name) else {
          return Ok((String::from("SELECT 0"), Vec::new()));
        };
        let col_ref_slice = plan
          .col_ref_li
          .get(scan.col_li.start as usize..scan.col_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "scan column range invalid"))?;
        let mut col_idx_li = Vec::with_capacity(col_ref_slice.len());
        for &col_id in col_ref_slice {
          let idx = table
            .meta
            .column_li
            .iter()
            .position(|c| !c.dropped && c.col_id == col_id)
            .unwrap_or(usize::MAX);
          col_idx_li.push(idx);
        }
        let mut out = Vec::new();
        for raw in &table.row_li {
          let mut projected = Vec::with_capacity(col_idx_li.len());
          for &idx in &col_idx_li {
            projected.push(raw.get(idx).cloned().unwrap_or(OwnedDatum::Null));
          }
          if let Some(pred) = scan.filter
            && !predicate_holds(plan, pred, &projected, slot)
              .map_err(|err| PlError::raise("22000", err.to_string()))?
          {
            continue;
          }
          out.push(projected);
        }
        Ok((format!("SELECT {}", out.len()), out))
      }
      PlanNode::Filter { input, pred } => {
        let (_, row_li) = self.eval_node(plan, *input, slot)?;
        let mut out = Vec::with_capacity(row_li.len());
        for row in row_li {
          if predicate_holds(plan, *pred, &row, slot)
            .map_err(|err| PlError::raise("22000", err.to_string()))?
          {
            out.push(row);
          }
        }
        Ok((format!("SELECT {}", out.len()), out))
      }
      PlanNode::Project { input, item_li } => {
        let (_, row_li) = self.eval_node(plan, *input, slot)?;
        let agg_lane = match plan.node(*input) {
          Some(PlanNode::Aggregate(agg)) => Some(
            plan
              .agg_ref_li
              .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
              .map(<[_]>::to_vec)
              .unwrap_or_default(),
          ),
          _ => None,
        };
        let slice = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "projection range invalid"))?;
        let mut out = Vec::with_capacity(row_li.len());
        for row in row_li {
          let row_slot_opt = agg_lane.as_ref().map(|ref_li| {
            let agg_base = row.len().saturating_sub(ref_li.len());
            slot_with_agg(slot, agg_base, ref_li, &row)
          });
          let eval_slot = row_slot_opt.as_ref().unwrap_or(slot);
          let mut projected = Vec::with_capacity(slice.len());
          for item in slice {
            projected.push(
              eval_expr(plan, item.expr, &row, eval_slot)
                .map_err(|err| PlError::raise("22000", err.to_string()))?,
            );
          }
          out.push(projected);
        }
        Ok((format!("SELECT {}", out.len()), out))
      }
      PlanNode::Sort { input, key_li } => {
        let (_, mut row_li) = self.eval_node(plan, *input, slot)?;
        let slice = plan
          .sort_key_li
          .get(key_li.start as usize..key_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "sort key range invalid"))?;
        row_li.sort_by(|left, right| {
          for spec in slice {
            let lv = eval_expr(plan, spec.expr, left, slot).unwrap_or(OwnedDatum::Null);
            let rv = eval_expr(plan, spec.expr, right, slot).unwrap_or(OwnedDatum::Null);
            let ord = cmp_datum(&lv, &rv);
            if ord != Ordering::Equal {
              return if spec.dir == SortDir::Desc {
                ord.reverse()
              } else {
                ord
              };
            }
          }
          Ordering::Equal
        });
        Ok((format!("SELECT {}", row_li.len()), row_li))
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
      } => {
        let (_, row_li) = self.eval_node(plan, *input, slot)?;
        let off = offset
          .and_then(|e| eval_expr(plan, e, &[], slot).ok())
          .and_then(|d| match d {
            OwnedDatum::Int4(v) => Some(v.max(0) as usize),
            OwnedDatum::Int8(v) => Some(v.max(0) as usize),
            _ => None,
          })
          .unwrap_or(0);
        let lim = limit
          .and_then(|e| eval_expr(plan, e, &[], slot).ok())
          .and_then(|d| match d {
            OwnedDatum::Int4(v) => Some(v.max(0) as usize),
            OwnedDatum::Int8(v) => Some(v.max(0) as usize),
            _ => None,
          })
          .unwrap_or(usize::MAX);
        let out: Vec<DataRow> = row_li.into_iter().skip(off).take(lim).collect();
        Ok((format!("SELECT {}", out.len()), out))
      }
      PlanNode::Aggregate(agg) => {
        let (_, row_li) = self.eval_node(plan, agg.input, slot)?;
        let group_expr_li = plan
          .expr_ref_li
          .get(agg.group_li.start as usize..agg.group_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "group range invalid"))?;
        let ref_slice = plan
          .agg_ref_li
          .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "aggregate range invalid"))?;
        let mut out_row_li = Vec::new();
        if group_expr_li.is_empty() {
          let out_row = eval_agg_item_li(plan, ref_slice, &row_li, slot)?;
          if agg_having_holds(plan, agg.having, ref_slice, 0, &out_row, slot)? {
            out_row_li.push(out_row);
          }
        } else {
          struct AggBucket {
            key_li: DataRow,
            row_li: Vec<DataRow>,
          }
          let mut bucket_li: Vec<AggBucket> = Vec::new();
          for row in row_li {
            let mut key_li = Vec::with_capacity(group_expr_li.len());
            for &gexpr in group_expr_li {
              key_li.push(
                eval_expr(plan, gexpr, &row, slot)
                  .map_err(|err| PlError::raise("22000", err.to_string()))?,
              );
            }
            if let Some(bucket) = bucket_li
              .iter_mut()
              .find(|b| group_key_eq(&b.key_li, &key_li))
            {
              bucket.row_li.push(row);
            } else {
              bucket_li.push(AggBucket {
                key_li,
                row_li: vec![row],
              });
            }
          }
          for bucket in bucket_li {
            let agg_val_li = eval_agg_item_li(plan, ref_slice, &bucket.row_li, slot)?;
            let mut out_row = bucket.key_li;
            let agg_base = out_row.len();
            out_row.extend(agg_val_li);
            if agg_having_holds(plan, agg.having, ref_slice, agg_base, &out_row, slot)? {
              out_row_li.push(out_row);
            }
          }
        }
        Ok((format!("SELECT {}", out_row_li.len()), out_row_li))
      }
      PlanNode::Insert(insert) => {
        let src_li = if let Some(src_plan) = insert.source_plan {
          self.eval_node(plan, src_plan, slot)?.1
        } else {
          let expr_slice = plan
            .expr_ref_li
            .get(insert.source_li.start as usize..insert.source_li.end as usize)
            .ok_or_else(|| PlError::raise("XX000", "INSERT VALUES range invalid"))?;
          let width = insert.row_len.max(1) as usize;
          let mut row_li = Vec::new();
          for chunk in expr_slice.chunks(width) {
            let mut row = Vec::with_capacity(chunk.len());
            for &expr_id in chunk {
              row.push(
                eval_expr(plan, expr_id, &[], slot)
                  .map_err(|err| PlError::raise("22000", err.to_string()))?,
              );
            }
            row_li.push(row);
          }
          row_li
        };
        let name = self.table_name_for(insert.table_id)?;
        let target_col_li: Vec<ColId> = plan
          .col_ref_li
          .get(insert.col_li.start as usize..insert.col_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "INSERT target column range invalid"))?
          .to_vec();
        let ret_li = plan
          .expr_ref_li
          .get(insert.returning_li.start as usize..insert.returning_li.end as usize)
          .map(<[_]>::to_vec)
          .unwrap_or_default();
        let on_conflict_do_nothing = insert
          .on_conflict
          .as_ref()
          .is_some_and(|oc| matches!(oc.action, ConflictAction::Nothing));
        let mut inserted = 0_usize;
        let mut out_row_li = Vec::new();
        for src in src_li {
          let Some(table) = self.table_map.get(&name) else {
            return Err(PlError::raise("42P01", format!("table \"{name}\" missing")));
          };
          let mut full_row: Vec<OwnedDatum> = table
            .meta
            .column_li
            .iter()
            .map(|col| {
              if col.dropped {
                OwnedDatum::Null
              } else {
                col.default_val.clone().unwrap_or(OwnedDatum::Null)
              }
            })
            .collect();
          for (pos, cid) in target_col_li.iter().enumerate() {
            if let Some(col_idx) = table
              .meta
              .column_li
              .iter()
              .position(|c| !c.dropped && c.col_id == *cid)
            {
              full_row[col_idx] = src.get(pos).cloned().unwrap_or(OwnedDatum::Null);
            }
          }
          for (idx, col) in table.meta.column_li.iter().enumerate() {
            if col.not_null && !col.dropped && full_row[idx].is_null() {
              if on_conflict_do_nothing {
                break;
              }
              return Err(PlError::raise(
                "23502",
                format!(
                  "null value in column \"{}\" violates not-null constraint",
                  col.name
                ),
              ));
            }
          }
          if has_unique_conflict(&table.meta, &table.row_li, &full_row) {
            if on_conflict_do_nothing {
              continue;
            }
            return Err(PlError::raise(
              "23505",
              format!("duplicate key value violates unique constraint on \"{name}\""),
            ));
          }
          if !ret_li.is_empty() {
            let mut row = Vec::with_capacity(ret_li.len());
            for &expr_id in &ret_li {
              row.push(
                eval_expr(plan, expr_id, &full_row, slot)
                  .map_err(|err| PlError::raise("22000", err.to_string()))?,
              );
            }
            out_row_li.push(row);
          }
          let idx = {
            let table_mut = self
              .table_map
              .get_mut(&name)
              .ok_or_else(|| PlError::raise("42P01", "table missing"))?;
            let idx = table_mut.row_li.len();
            table_mut.row_li.push(full_row);
            idx
          };
          self.undo_li.push(PlUndo::Insert {
            table: name.clone(),
            index: idx,
          });
          self.dirty_set.insert(name.clone());
          inserted = inserted.saturating_add(1);
        }
        Ok((format!("INSERT 0 {inserted}"), out_row_li))
      }
      PlanNode::Update(update) => {
        let name = self.table_name_for(update.table_id)?;
        let assign_li = plan
          .assignment_li
          .get(update.assignment_li.start as usize..update.assignment_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "assignment range invalid"))?
          .to_vec();
        let ret_li = plan
          .expr_ref_li
          .get(update.returning_li.start as usize..update.returning_li.end as usize)
          .map(<[_]>::to_vec)
          .unwrap_or_default();
        let match_li = if !update.from_plan_li.is_empty() {
          let first_from = plan
            .plan_ref_li
            .get(update.from_plan_li.start as usize)
            .copied();
          match first_from {
            Some(from_id) => self.eval_node(plan, from_id, slot)?.1,
            None => Vec::new(),
          }
        } else {
          Vec::new()
        };
        let has_from = !update.from_plan_li.is_empty();
        let row_cnt = self.table_map.get(&name).map_or(0, |t| t.row_li.len());
        let mut updated = 0_usize;
        let mut out_row_li = Vec::new();
        for idx in 0..row_cnt {
          let (old_row, col_ord_li) = {
            let Some(t) = self.table_map.get(&name) else {
              break;
            };
            let ord_li: Vec<(ColId, usize)> = t
              .meta
              .column_li
              .iter()
              .enumerate()
              .filter(|(_, c)| !c.dropped)
              .map(|(i, c)| (c.col_id, i))
              .collect();
            (t.row_li[idx].clone(), ord_li)
          };
          let should_update = if let Some(filter_id) = update.filter {
            predicate_holds(plan, filter_id, &old_row, slot)
              .map_err(|err| PlError::raise("22000", err.to_string()))?
          } else if has_from {
            match_li.iter().any(|r| r.first() == old_row.first())
          } else {
            true
          };
          if !should_update {
            continue;
          }
          let mut next_row = old_row.clone();
          for assign in &assign_li {
            let val = eval_expr(plan, assign.value, &old_row, slot)
              .map_err(|err| PlError::raise("22000", err.to_string()))?;
            if let Some((_, ord)) = col_ord_li.iter().find(|(cid, _)| *cid == assign.col_id) {
              next_row[*ord] = val;
            }
          }
          if !ret_li.is_empty() {
            let mut row = Vec::with_capacity(ret_li.len());
            for &expr_id in &ret_li {
              row.push(
                eval_expr(plan, expr_id, &next_row, slot)
                  .map_err(|err| PlError::raise("22000", err.to_string()))?,
              );
            }
            out_row_li.push(row);
          }
          if let Some(t) = self.table_map.get_mut(&name) {
            t.row_li[idx] = next_row;
          }
          self.undo_li.push(PlUndo::Update {
            table: name.clone(),
            index: idx,
            old_row,
          });
          self.dirty_set.insert(name.clone());
          updated = updated.saturating_add(1);
        }
        Ok((format!("UPDATE {updated}"), out_row_li))
      }
      PlanNode::Delete(delete) => {
        let name = self.table_name_for(delete.table_id)?;
        let ret_li = plan
          .expr_ref_li
          .get(delete.returning_li.start as usize..delete.returning_li.end as usize)
          .map(<[_]>::to_vec)
          .unwrap_or_default();
        let row_cnt = self.table_map.get(&name).map_or(0, |t| t.row_li.len());
        let mut delete_idx_li = Vec::new();
        for idx in 0..row_cnt {
          let Some(row) = self.table_map.get(&name).and_then(|t| t.row_li.get(idx)) else {
            continue;
          };
          let keep = if let Some(filter_id) = delete.filter {
            predicate_holds(plan, filter_id, row, slot)
              .map_err(|err| PlError::raise("22000", err.to_string()))?
          } else {
            true
          };
          if keep {
            delete_idx_li.push(idx);
          }
        }
        let mut out_row_li = Vec::new();
        let mut deleted = 0_usize;
        for idx in delete_idx_li.into_iter().rev() {
          let Some(table) = self.table_map.get_mut(&name) else {
            break;
          };
          let old_row = table.row_li.remove(idx);
          if !ret_li.is_empty() {
            let mut row = Vec::with_capacity(ret_li.len());
            for &expr_id in &ret_li {
              row.push(
                eval_expr(plan, expr_id, &old_row, slot)
                  .map_err(|err| PlError::raise("22000", err.to_string()))?,
              );
            }
            out_row_li.push(row);
          }
          self.undo_li.push(PlUndo::Delete {
            table: name.clone(),
            index: idx,
            old_row,
          });
          self.dirty_set.insert(name.clone());
          deleted = deleted.saturating_add(1);
        }
        out_row_li.reverse();
        Ok((format!("DELETE {deleted}"), out_row_li))
      }
      _ => Err(PlError::raise(
        "0A000",
        "unsupported plan operator in synchronous PL/pgSQL host",
      )),
    }
  }
}

impl PlSqlHost for PlSessionHost {
  type Plan = u32;

  fn prepare(&mut self, sql: &str) -> PlResult<Self::Plan> {
    if let Some(&id) = self.plan_cache.get(sql) {
      return Ok(id);
    }
    let plan = bind_sql(&self.catalog, self.bind_ctx.clone(), self.role_ctx, sql)
      .map_err(|err| PlError::raise(err.sqlstate(), err.to_string()))?;
    let id = u32::try_from(self.plan_li.len()).unwrap_or(u32::MAX);
    self.plan_li.push(plan);
    self.plan_cache.insert(sql.to_owned(), id);
    Ok(id)
  }

  fn execute(&mut self, plan_id: Self::Plan, param_li: &[OwnedDatum]) -> PlResult<SqlOutcome> {
    let Some(plan) = self.plan_li.get(plan_id as usize).cloned() else {
      return Err(PlError::raise("XX000", "unknown PL/pgSQL prepared plan"));
    };
    let plan_ref = PlanIr::as_ref(&plan);
    let slot = SlotValue {
      param_li: param_li.to_vec(),
      ..SlotValue::default()
    };
    let col_li: Vec<ColumnDesc> = plan
      .output_li()
      .iter()
      .map(|out| ColumnDesc {
        name: plan
          .name_li()
          .get(out.name_id as usize)
          .map_or_else(String::new, |n| n.as_str().to_owned()),
        type_oid: out.sql_type.oid().get(),
      })
      .collect();
    let (tag, row_li) = self.eval_node(&plan_ref, plan.root(), &slot)?;
    if plan.stmt_kind() == StmtKind::Select && !col_li.is_empty() {
      Ok(SqlOutcome::result(col_li, row_li))
    } else if !row_li.is_empty() && !col_li.is_empty() {
      Ok(SqlOutcome {
        tag,
        column_li: col_li,
        row_li,
      })
    } else {
      Ok(SqlOutcome::tagged(tag))
    }
  }

  fn eval_expr(&mut self, sql: &str, param_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
    let wrapped = format!("SELECT ({sql})");
    let outcome = self.execute_sql(&wrapped, param_li)?;
    Ok(
      outcome
        .row_li
        .first()
        .and_then(|row| row.first())
        .cloned()
        .unwrap_or(OwnedDatum::Null),
    )
  }

  fn push_savepoint(&mut self) -> PlResult<()> {
    self.savepoint_li.push(self.undo_li.len());
    Ok(())
  }

  fn release_savepoint(&mut self) -> PlResult<()> {
    let _ = self.savepoint_li.pop();
    Ok(())
  }

  fn rollback_savepoint(&mut self) -> PlResult<()> {
    let target_len = self.savepoint_li.pop().unwrap_or(0);
    while self.undo_li.len() > target_len {
      let Some(op) = self.undo_li.pop() else {
        break;
      };
      match op {
        PlUndo::Insert { table, index } => {
          if let Some(tbl) = self.table_map.get_mut(&table)
            && index < tbl.row_li.len()
          {
            tbl.row_li.remove(index);
          }
        }
        PlUndo::Update {
          table,
          index,
          old_row,
        } => {
          if let Some(tbl) = self.table_map.get_mut(&table)
            && index < tbl.row_li.len()
          {
            tbl.row_li[index] = old_row;
          }
        }
        PlUndo::Delete {
          table,
          index,
          old_row,
        } => {
          if let Some(tbl) = self.table_map.get_mut(&table) {
            let pos = index.min(tbl.row_li.len());
            tbl.row_li.insert(pos, old_row);
          }
        }
      }
    }
    Ok(())
  }

  fn savepoint_depth(&self) -> u32 {
    u32::try_from(self.savepoint_li.len()).unwrap_or(u32::MAX)
  }

  fn commit(&mut self) -> PlResult<()> {
    self.txn_commit = true;
    self.txn_rollback = false;
    self.savepoint_li.clear();
    self.undo_li.clear();
    Ok(())
  }

  fn rollback_txn(&mut self) -> PlResult<()> {
    self.txn_rollback = true;
    self.txn_commit = false;
    while !self.savepoint_li.is_empty() {
      self.rollback_savepoint()?;
    }
    self.savepoint_li.push(0);
    self.rollback_savepoint()?;
    Ok(())
  }

  fn notice(&mut self, notice: &Notice<'_>) {
    self
      .notice_li
      .push((notice.level, notice.message.to_owned()));
  }
}

/// Checks whether `candidate` violates an active PK/unique constraint or plain unique index.
fn has_unique_conflict(meta: &TableMeta, row_li: &[DataRow], candidate: &[OwnedDatum]) -> bool {
  for constraint in &meta.constraint_li {
    if !constraint.conenforced
      || !matches!(
        constraint.kind,
        ConstraintKind::PrimaryKey | ConstraintKind::Unique
      )
    {
      continue;
    }
    if let Some(idx_li) = resolve_col_idx_li(meta, &constraint.col_li)
      && tuple_conflicts(&idx_li, false, row_li, candidate)
    {
      return true;
    }
  }
  for index in &meta.index_li {
    if !index.unique
      || !index.state.is_public()
      || index.key_col_li.is_empty()
      || index.expr_raw.is_some()
      || index.pred_raw.is_some()
    {
      continue;
    }
    if let Some(idx_li) = resolve_col_idx_li(meta, &index.key_col_li)
      && tuple_conflicts(&idx_li, index.nulls_not_distinct, row_li, candidate)
    {
      return true;
    }
  }
  false
}

fn resolve_col_idx_li(meta: &TableMeta, col_li: &[ColId]) -> Option<Vec<usize>> {
  let mut idx_li = Vec::with_capacity(col_li.len());
  for cid in col_li {
    let idx = meta
      .column_li
      .iter()
      .position(|c| !c.dropped && c.col_id == *cid)?;
    idx_li.push(idx);
  }
  (!idx_li.is_empty()).then_some(idx_li)
}

fn tuple_conflicts(
  idx_li: &[usize],
  nulls_not_distinct: bool,
  row_li: &[DataRow],
  candidate: &[OwnedDatum],
) -> bool {
  if !nulls_not_distinct
    && idx_li
      .iter()
      .any(|&idx| candidate.get(idx).is_none_or(OwnedDatum::is_null))
  {
    return false;
  }
  row_li.iter().any(|existing| {
    idx_li.iter().all(|&idx| {
      existing.get(idx) == candidate.get(idx)
        && (nulls_not_distinct || candidate.get(idx).is_some_and(|d| !d.is_null()))
    })
  })
}

fn slot_with_agg(
  slot: &SlotValue,
  group_cnt: usize,
  ref_li: &[u32],
  row: &[OwnedDatum],
) -> SlotValue {
  let mut row_slot = slot.clone();
  for (offset, &agg_idx) in ref_li.iter().enumerate() {
    let idx = agg_idx as usize;
    if row_slot.agg_li.len() <= idx {
      row_slot.agg_li.resize(idx + 1, OwnedDatum::Null);
    }
    row_slot.agg_li[idx] = row
      .get(group_cnt.saturating_add(offset))
      .cloned()
      .unwrap_or(OwnedDatum::Null);
  }
  row_slot
}

fn agg_having_holds(
  plan: &PlanRef<'_>,
  having: Option<ExprId>,
  ref_li: &[u32],
  group_cnt: usize,
  row: &[OwnedDatum],
  slot: &SlotValue,
) -> PlResult<bool> {
  let Some(pred) = having else {
    return Ok(true);
  };
  let row_slot = slot_with_agg(slot, group_cnt, ref_li, row);
  predicate_holds(plan, pred, row, &row_slot)
    .map_err(|err| PlError::raise("22000", err.to_string()))
}

fn group_key_eq(left: &[OwnedDatum], right: &[OwnedDatum]) -> bool {
  left.len() == right.len()
    && left
      .iter()
      .zip(right)
      .all(|(l, r)| cmp_datum(l, r) == Ordering::Equal)
}

fn eval_agg_item_li(
  plan: &PlanRef<'_>,
  ref_slice: &[u32],
  row_li: &[DataRow],
  slot: &SlotValue,
) -> PlResult<Vec<OwnedDatum>> {
  let mut out_row = Vec::with_capacity(ref_slice.len());
  for &agg_idx in ref_slice {
    let item = plan
      .agg_item_li
      .get(agg_idx as usize)
      .ok_or_else(|| PlError::raise("XX000", "aggregate item invalid"))?;
    let val = match item.func {
      AggFunc::Count => {
        let cnt = match item.arg {
          None => row_li.len() as i64,
          Some(expr) => row_li
            .iter()
            .filter(|r| {
              eval_expr(plan, expr, r, slot)
                .ok()
                .is_some_and(|d| !d.is_null())
            })
            .count() as i64,
        };
        OwnedDatum::Int8(cnt)
      }
      AggFunc::Sum => {
        let mut sum = 0_i64;
        let mut any = false;
        if let Some(expr) = item.arg {
          for r in row_li {
            if let Ok(d) = eval_expr(plan, expr, r, slot)
              && let Some(n) = datum_to_i64(&d)
            {
              sum = sum.saturating_add(n);
              any = true;
            }
          }
        }
        if any {
          OwnedDatum::Int8(sum)
        } else {
          OwnedDatum::Null
        }
      }
      AggFunc::Min | AggFunc::Max => {
        let mut best: Option<OwnedDatum> = None;
        if let Some(expr) = item.arg {
          for r in row_li {
            if let Ok(d) = eval_expr(plan, expr, r, slot)
              && !d.is_null()
            {
              best = match best {
                None => Some(d),
                Some(cur) => {
                  let ord = cmp_datum(&d, &cur);
                  let better = if item.func == AggFunc::Min {
                    ord == Ordering::Less
                  } else {
                    ord == Ordering::Greater
                  };
                  Some(if better { d } else { cur })
                }
              };
            }
          }
        }
        best.unwrap_or(OwnedDatum::Null)
      }
      _ => OwnedDatum::Null,
    };
    out_row.push(val);
  }
  Ok(out_row)
}

fn datum_to_i64(datum: &OwnedDatum) -> Option<i64> {
  match datum {
    OwnedDatum::Int2(v) => Some(i64::from(*v)),
    OwnedDatum::Int4(v) => Some(i64::from(*v)),
    OwnedDatum::Int8(v) => Some(*v),
    _ => None,
  }
}

/// Renders a row image as a single typed `SELECT ...` projection (`WITH new AS (...)`).
fn select_row_sql(meta: &TableMeta, img: &RowImage) -> String {
  let mut part_li = Vec::new();
  for (idx, col) in meta.column_li.iter().enumerate() {
    if col.dropped {
      continue;
    }
    let val = img.val_li.get(idx).unwrap_or(&OwnedDatum::Null);
    let lit = datum_sql_literal(val, col.pg_type);
    part_li.push(format!("{lit} AS \"{}\"", col.name.replace('"', "\"\"")));
  }
  if part_li.is_empty() {
    String::from("SELECT 1")
  } else {
    format!("SELECT {}", part_li.join(", "))
  }
}

/// Formats an [`OwnedDatum`] into a SQL literal with an explicit type annotation.
fn datum_sql_literal(datum: &OwnedDatum, ty: SqlType) -> String {
  let ty_name = sql_type_keyword(ty);
  match datum {
    OwnedDatum::Null => format!("NULL::{ty_name}"),
    OwnedDatum::Bool(true) => String::from("TRUE"),
    OwnedDatum::Bool(false) => String::from("FALSE"),
    OwnedDatum::Int2(v) => v.to_string(),
    OwnedDatum::Int4(v) => v.to_string(),
    OwnedDatum::Int8(v) => v.to_string(),
    OwnedDatum::Float4(v) => format!("{v}::float4"),
    OwnedDatum::Float8(v) => format!("{v}::float8"),
    OwnedDatum::Text(v) => format!("'{}'", v.replace('\'', "''")),
    OwnedDatum::Numeric(n) => n.to_string(),
    other => format!("'{}'::{ty_name}", format!("{other:?}").replace('\'', "''")),
  }
}

const fn sql_type_keyword(ty: SqlType) -> &'static str {
  match ty {
    SqlType::Bool => "bool",
    SqlType::Int2 => "int2",
    SqlType::Int4 => "int4",
    SqlType::Int8 => "int8",
    SqlType::Float4 => "float4",
    SqlType::Float8 => "float8",
    SqlType::Numeric => "numeric",
    _ => "text",
  }
}

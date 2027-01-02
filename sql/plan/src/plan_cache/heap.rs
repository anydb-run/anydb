//! Heap-byte accounting for plan cache keys and compiled plans.

use core::mem::size_of;

use anydb_base::TableId;
use anydb_spi_type::SqlType;

use super::{PlanKey, SchemaPath};
use crate::ir::{Name, PlanIr, PlanNode, Slot};

/// Approximate heap and inline bytes of one cache key, excluding the value.
pub(super) fn plan_key_bytes(key: &PlanKey) -> usize {
  let schema_path_bytes = match &key.schema_path {
    SchemaPath::Parts(part_li) => part_li.iter().map(|s| s.capacity()).sum::<usize>(),
    SchemaPath::Raw(raw) => raw.len(),
  };
  size_of::<PlanKey>()
    .saturating_add(schema_path_bytes)
    .saturating_add(key.time_zone.len())
    .saturating_add(key.normalized_sql.len())
    .saturating_add(key.param_type_li.len() * size_of::<SqlType>())
    .saturating_add(key.table_ver_li.len() * size_of::<(TableId, u64)>())
}

/// Reports no heap behind a value; the measurer of an entry-count cache.
pub(super) fn no_heap<V>(_value: &V) -> usize {
  0
}

/// Approximate heap bytes allocated behind one compiled plan.
///
/// The measurer sums the buffer capacity of every [`PlanIr`] vector, the body
/// of every slot literal, the boxed payload of every node together with the
/// vectors and owned text that payload holds, the nested carriers of its
/// hierarchy and sequence side tables and the heap payload behind every owned
/// name, so a byte-bound cache charges the bulk a plan actually occupies
/// instead of only its inline slot. An owned name charges its backend
/// capacity, which bills the inline buffer of a short name too; every such
/// bound errs high on purpose so a byte quota can never be bypassed.
#[must_use]
pub fn plan_ir_heap_bytes(plan: &PlanIr) -> usize {
  vec_heap_bytes(&plan.node_li)
    .saturating_add(vec_heap_bytes(&plan.expr_node_li))
    .saturating_add(vec_heap_bytes(&plan.expr_arg_li))
    .saturating_add(vec_heap_bytes(&plan.expr_ty_li))
    .saturating_add(vec_heap_bytes(&plan.expr_ref_li))
    .saturating_add(vec_heap_bytes(&plan.plan_ref_li))
    .saturating_add(vec_heap_bytes(&plan.project_item_li))
    .saturating_add(vec_heap_bytes(&plan.sort_key_li))
    .saturating_add(vec_heap_bytes(&plan.agg_item_li))
    .saturating_add(vec_heap_bytes(&plan.agg_ref_li))
    .saturating_add(vec_heap_bytes(&plan.window_item_li))
    .saturating_add(vec_heap_bytes(&plan.window_ref_li))
    .saturating_add(vec_heap_bytes(&plan.assignment_li))
    .saturating_add(vec_heap_bytes(&plan.col_ref_li))
    .saturating_add(vec_heap_bytes(&plan.merge_when_li))
    .saturating_add(vec_heap_bytes(&plan.slot_li))
    .saturating_add(vec_heap_bytes(&plan.param_li))
    .saturating_add(vec_heap_bytes(&plan.output_li))
    .saturating_add(vec_heap_bytes(&plan.source_li))
    .saturating_add(vec_heap_bytes(&plan.rls_scan_li))
    .saturating_add(vec_heap_bytes(&plan.lock_li))
    .saturating_add(vec_heap_bytes(&plan.recursive_cte_li))
    .saturating_add(vec_heap_bytes(&plan.dml_cte_li))
    .saturating_add(vec_heap_bytes(&plan.cte_li))
    .saturating_add(vec_heap_bytes(&plan.hierarchy_li))
    .saturating_add(vec_heap_bytes(&plan.hnsw_li))
    .saturating_add(vec_heap_bytes(&plan.sequence_li))
    .saturating_add(vec_heap_bytes(&plan.dml_sequence_li))
    .saturating_add(vec_heap_bytes(&plan.merge_delete_where_li))
    .saturating_add(vec_heap_bytes(&plan.dml_rownum_limit_li))
    .saturating_add(vec_heap_bytes(&plan.hnsw_index))
    .saturating_add(vec_heap_bytes(&plan.sequence_index))
    .saturating_add(vec_heap_bytes(&plan.dml_sequence_index))
    .saturating_add(vec_heap_bytes(&plan.dml_rownum_limit_index))
    .saturating_add(vec_heap_bytes(&plan.merge_delete_where_index))
    .saturating_add(vec_heap_bytes(&plan.merge_delete_where_chain_li))
    .saturating_add(vec_heap_bytes(&plan.recursive_cte_index))
    .saturating_add(vec_heap_bytes(&plan.rls_scan_flag))
    .saturating_add(vec_heap_bytes(&plan.name_li))
    .saturating_add(vec_heap_bytes(&plan.func_name_li))
    .saturating_add(vec_heap_bytes(&plan.func_name_index))
    .saturating_add(
      plan
        .dml_cte_li
        .iter()
        .map(|(_, type_li)| vec_heap_bytes(type_li))
        .sum::<usize>(),
    )
    .saturating_add(
      plan
        .cte_li
        .iter()
        .map(|cte| vec_heap_bytes(&cte.out_ty))
        .sum::<usize>(),
    )
    .saturating_add(
      plan
        .hierarchy_li
        .iter()
        .map(|(_, hierarchy)| hierarchy.heap_bytes())
        .sum::<usize>(),
    )
    .saturating_add(
      plan
        .sequence_li
        .iter()
        .map(|(_, sequence)| sequence.heap_bytes())
        .sum::<usize>(),
    )
    .saturating_add(
      plan
        .dml_sequence_li
        .iter()
        .map(|(_, sequence)| sequence.heap_bytes())
        .sum::<usize>(),
    )
    // A boxed node payload lives in its own allocation beside the node
    // table, and a literal body lives beside the slot table.
    .saturating_add(plan.node_li.iter().map(PlanNode::heap_bytes).sum::<usize>())
    .saturating_add(
      plan
        .slot_li
        .iter()
        .map(slot_literal_heap_bytes)
        .sum::<usize>(),
    )
    .saturating_add(plan.name_li.iter().map(name_heap_bytes).sum::<usize>())
    .saturating_add(plan.func_name_li.iter().map(name_heap_bytes).sum::<usize>())
}

/// Heap bytes behind the body of one slot literal.
fn slot_literal_heap_bytes(slot: &Slot) -> usize {
  match slot {
    Slot::Literal(value) => value.heap_bytes(),
    _ => 0,
  }
}

/// Heap bytes behind one owned plan name.
///
/// The backend capacity charges the inline buffer of a short name too, so a
/// heap-resident payload is never missed.
fn name_heap_bytes(name: &Name) -> usize {
  name.capacity()
}

/// Heap bytes of one vector buffer.
fn vec_heap_bytes<T>(vec: &Vec<T>) -> usize {
  vec.capacity() * size_of::<T>()
}

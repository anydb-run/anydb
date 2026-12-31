//! Heap-byte accounting completeness and repeated-insert byte deduction.

use core::{mem::size_of, num::NonZeroU32};
use std::rc::Rc;

use anydb_base::SchemaId;
use anydb_expr::ExprId;
use anydb_plan::{
  AggregateNode, BoundValue, DdlKind, DdlNode, DmlSequencePlan, ExplainNode, HierarchyPath,
  HierarchyPlan, Name, PlanCache, PlanId, PlanIr, PlanNode, SequenceCall, SequenceCallKind,
  SequencePlan, Slot, SortKey, plan_cache::plan_ir_heap_bytes,
};
use anydb_sql_ir::{NullOrder, SortDir};

use crate::support::cache_key as key;

const AGG_NODE_BYTES: usize = size_of::<AggregateNode>();
const U32_BYTES: usize = size_of::<u32>();
const SORT_KEY_BYTES: usize = size_of::<SortKey>();
const _: () = assert!(AGG_NODE_BYTES > 0 && U32_BYTES == 4 && SORT_KEY_BYTES > 0);

/// A plan holding one `len`-byte literal body.
fn literal_plan(len: usize) -> Rc<PlanIr> {
  let mut plan = PlanIr::new();
  plan.slot_li = vec![Slot::Literal(BoundValue::Text("x".repeat(len)))];
  Rc::new(plan)
}

#[test]
fn slot_literal_body_charges_heap_bytes() {
  let plain = PlanIr::new();
  let mut loaded = PlanIr::new();
  let text_len = 4096;
  let bytea_len = 2048;
  loaded.slot_li = vec![
    Slot::Literal(BoundValue::Text("x".repeat(text_len))),
    Slot::Literal(BoundValue::Bytea(vec![7_u8; bytea_len])),
  ];
  let grown = plan_ir_heap_bytes(&loaded) - plan_ir_heap_bytes(&plain);
  assert!(
    grown >= text_len + bytea_len,
    "literal bodies must be charged: {grown}"
  );
}

#[test]
fn boxed_node_payload_charges_heap_bytes() {
  let plain = PlanIr::new();
  let mut empty_agg = PlanIr::new();
  empty_agg.node_li = vec![PlanNode::Aggregate(Box::new(AggregateNode {
    input: PlanId(0),
    group_li: 0..0,
    agg_li: 0..0,
    having: None,
    grouping_set_li: Vec::new(),
  }))];
  let mut grouped = PlanIr::new();
  grouped.node_li = vec![PlanNode::Aggregate(Box::new(AggregateNode {
    input: PlanId(0),
    group_li: 0..0,
    agg_li: 0..0,
    having: None,
    grouping_set_li: vec![vec![1_u32, 2, 3], vec![4_u32, 5, 6]],
  }))];
  let base_grown = plan_ir_heap_bytes(&empty_agg) - plan_ir_heap_bytes(&plain);
  let groups_grown = plan_ir_heap_bytes(&grouped) - plan_ir_heap_bytes(&empty_agg);
  let grown = plan_ir_heap_bytes(&grouped) - plan_ir_heap_bytes(&plain);
  assert!(
    base_grown >= AGG_NODE_BYTES,
    "boxed payload must be charged: {base_grown}"
  );
  assert!(
    groups_grown >= 6 * U32_BYTES,
    "group sets must be charged: {groups_grown}"
  );
  assert!(
    grown >= AGG_NODE_BYTES + 6 * U32_BYTES,
    "boxed payload and its group sets must be charged: {grown}"
  );
}

#[test]
fn ddl_and_explain_names_charge_heap_bytes() {
  let plain = PlanIr::new();
  let relation = "r".repeat(512);
  let mut ddl = PlanIr::new();
  ddl.node_li = vec![PlanNode::Ddl(Box::new(DdlNode {
    kind: DdlKind::CreatePublication,
    name: Box::from(relation.as_str()),
    relation_name_li: vec![Box::from(relation.as_str())],
  }))];
  let value = "v".repeat(256);
  let mut explain = PlanIr::new();
  explain.node_li = vec![PlanNode::Explain(Box::new(ExplainNode {
    input: PlanId(0),
    option_li: vec![(Box::from("format"), Box::from(value.as_str()))],
  }))];
  assert!(
    plan_ir_heap_bytes(&ddl) - plan_ir_heap_bytes(&plain) >= relation.len() * 2,
    "owned DDL names must be charged"
  );
  assert!(
    plan_ir_heap_bytes(&explain) - plan_ir_heap_bytes(&plain) >= value.len(),
    "explain option text must be charged"
  );
}

#[test]
fn owned_names_charge_heap_payload() {
  let plain = PlanIr::new();
  let long = "n".repeat(600);
  let mut named = PlanIr::new();
  named.name_li = vec![Name::from(long.as_str())];
  named.func_name_li = vec![Name::from(long.as_str())];
  let grown = plan_ir_heap_bytes(&named) - plan_ir_heap_bytes(&plain);
  assert!(
    grown >= long.len() * 2,
    "name table payloads must be charged: {grown}"
  );
}

#[test]
fn hierarchy_carrier_charges_sibling_keys_and_separators() {
  let plain = PlanIr::new();
  let mut hierarchy = PlanIr::new();
  hierarchy.hierarchy_li = vec![(
    PlanId(0),
    HierarchyPlan {
      input: PlanId(0),
      base_width: 1,
      start_with: None,
      connect_by: ExprId(0),
      nocycle: false,
      path_li: vec![HierarchyPath {
        col_slot: 1,
        sep: "/".to_owned(),
      }],
      sibling_key_li: vec![
        SortKey {
          expr: ExprId(0),
          dir: SortDir::Asc,
          null_order: NullOrder::Default,
        },
        SortKey {
          expr: ExprId(1),
          dir: SortDir::Desc,
          null_order: NullOrder::First,
        },
      ],
      max_depth: 8,
      uses_prior: true,
    },
  )];
  let mut empty_hierarchy = PlanIr::new();
  empty_hierarchy.hierarchy_li = vec![(
    PlanId(0),
    HierarchyPlan {
      input: PlanId(0),
      base_width: 1,
      start_with: None,
      connect_by: ExprId(0),
      nocycle: false,
      path_li: Vec::new(),
      sibling_key_li: Vec::new(),
      max_depth: 8,
      uses_prior: true,
    },
  )];
  let extra = plan_ir_heap_bytes(&hierarchy) - plan_ir_heap_bytes(&empty_hierarchy);
  let grown = plan_ir_heap_bytes(&hierarchy) - plan_ir_heap_bytes(&plain);
  assert!(
    extra > SORT_KEY_BYTES * 2 && grown >= SORT_KEY_BYTES * 2,
    "sibling keys and separators must be charged: extra={extra}, grown={grown}"
  );
}

#[test]
fn sequence_carriers_charge_call_and_meta_names() {
  let plain = PlanIr::new();
  let name = "s".repeat(300);
  let mut sequence = PlanIr::new();
  sequence.sequence_li = vec![(
    PlanId(0),
    SequencePlan {
      input: PlanId(0),
      call_li: vec![SequenceCall {
        kind: SequenceCallKind::NextVal,
        name: name.clone(),
      }],
      meta_li: vec![Some(anydb_plan::SequenceMeta {
        pg_oid: NonZeroU32::MIN,
        schema_id: SchemaId::new(1),
        name: Name::from(name.as_str()),
        start: 1,
        increment: 1,
        min_value: 1,
        max_value: 10,
        cycle: false,
      })],
    },
  )];
  sequence.dml_sequence_li = vec![(
    PlanId(0),
    DmlSequencePlan {
      base: 1,
      call_li: vec![SequenceCall {
        kind: SequenceCallKind::CurrVal,
        name: name.clone(),
      }],
    },
  )];
  let grown = plan_ir_heap_bytes(&sequence) - plan_ir_heap_bytes(&plain);
  assert!(
    grown >= name.len() * 3,
    "call and meta names must be charged: {grown}"
  );
}

#[test]
fn repeated_insert_of_same_key_retires_old_bytes() {
  let mut cache =
    PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes).expect("new_bytes");
  cache.insert(key("p"), literal_plan(512));
  cache.insert(key("p"), literal_plan(2048));
  assert_eq!(cache.len(), 1);

  // The byte count must match a cache that only ever held the newest plan.
  let mut single =
    PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes).expect("new_bytes");
  single.insert(key("p"), literal_plan(2048));
  assert_eq!(cache.size_bytes(), single.size_bytes());

  // Repeating the same insert never accumulates stale charges.
  let mut last_small = literal_plan(128);
  for _ in 0..8 {
    last_small = literal_plan(128);
    cache.insert(key("p"), Rc::clone(&last_small));
  }
  let mut smallest =
    PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes).expect("new_bytes");
  smallest.insert(key("p"), literal_plan(128));
  assert_eq!(cache.size_bytes(), smallest.size_bytes());
  assert!(Rc::ptr_eq(
    &cache.get(&key("p")).expect("p hit"),
    &last_small
  ));
}

#[test]
fn oversized_literal_plan_respects_byte_budget() {
  let mut probe =
    PlanCache::<PlanIr>::new_bytes(usize::MAX, plan_ir_heap_bytes).expect("new_bytes");
  probe.insert(key("b"), literal_plan(4096));
  let entry_bytes = probe.size_bytes();

  // A budget of exactly one entry keeps the literal plan resident and trims
  // back to one entry when a second one arrives.
  let mut cache =
    PlanCache::<PlanIr>::new_bytes(entry_bytes, plan_ir_heap_bytes).expect("new_bytes");
  cache.insert(key("b"), literal_plan(4096));
  assert_eq!(cache.len(), 1);
  let c_plan = literal_plan(4096);
  cache.insert(key("c"), Rc::clone(&c_plan));
  assert_eq!(cache.len(), 1);
  assert!(Rc::ptr_eq(
    &cache.get(&key("c")).expect("the newest plan survives"),
    &c_plan
  ));
  assert!(cache.get(&key("b")).is_none(), "the budget trims the tail");
}

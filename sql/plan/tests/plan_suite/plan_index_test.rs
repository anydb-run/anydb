//! O(1) side-table lookups on `PlanIr` and its borrowed view.

use anydb_expr::ExprId;
use anydb_plan::{
  DmlSequencePlan, HierarchyPlan, PlanId, PlanIr, PlanNode, SequenceCall, SequenceCallKind,
  SequencePlan,
};

fn lateral(plan: &mut PlanIr, input: PlanId) -> PlanId {
  plan
    .push_node(PlanNode::Lateral { input, depth: 0 })
    .expect("carrier node")
}

#[test]
fn side_table_lookup_is_keyed_by_node() {
  let mut plan = PlanIr::new();
  let leaf = plan.push_node(PlanNode::SingleRow).expect("leaf");
  let hier_carrier = lateral(&mut plan, leaf);
  let seq_carrier = lateral(&mut plan, leaf);
  let dml = lateral(&mut plan, leaf);
  let setop = plan.push_node(PlanNode::SingleRow).expect("setop");
  plan.mark_rls_scan(leaf);

  plan.push_hierarchy(
    hier_carrier,
    HierarchyPlan {
      input: leaf,
      base_width: 0,
      start_with: None,
      connect_by: ExprId(0),
      nocycle: true,
      path_li: Vec::new(),
      sibling_key_li: Vec::new(),
      max_depth: 10,
      uses_prior: false,
    },
  );
  let call = SequenceCall {
    kind: SequenceCallKind::NextVal,
    name: "order_seq".to_owned(),
  };
  plan.push_sequence(
    seq_carrier,
    SequencePlan {
      input: leaf,
      call_li: vec![call.clone()],
      meta_li: Vec::new(),
    },
  );
  plan.push_dml_sequence(
    dml,
    DmlSequencePlan {
      base: 1,
      call_li: vec![call],
    },
  );
  plan.push_dml_rownum_limit(dml, 7);
  plan.push_merge_delete_where(dml, 2, ExprId(3));
  plan.push_merge_delete_where(dml, 0, ExprId(9));
  plan.mark_recursive_cte(setop, leaf);

  assert!(plan.hierarchy_of(hier_carrier).expect("hierarchy").nocycle);
  assert_eq!(plan.sequence_of(seq_carrier).expect("sequence").width(), 1);
  assert_eq!(plan.dml_sequence_of(dml).expect("dml sequence").base, 1);
  assert_eq!(plan.dml_rownum_limit_of(dml), Some(7));
  // Both `WHEN` arms of the same DML node resolve through the chain.
  assert_eq!(plan.merge_delete_where_of(dml, 0), Some(ExprId(9)));
  assert_eq!(plan.merge_delete_where_of(dml, 2), Some(ExprId(3)));
  assert_eq!(plan.merge_delete_where_of(dml, 1), None);
  assert_eq!(plan.recursive_cte_ref(setop), Some(leaf));
  assert!(plan.is_rls_scan(leaf));
  assert!(!plan.is_rls_scan(hier_carrier));

  // A node without an entry, and a node id beyond the table, both miss.
  assert!(plan.hierarchy_of(seq_carrier).is_none());
  assert!(plan.hierarchy_of(PlanId(99)).is_none());
  assert!(plan.merge_delete_where_of(PlanId(99), 0).is_none());
}

#[test]
fn borrowed_view_uses_the_same_indexes() {
  let mut plan = PlanIr::new();
  let leaf = plan.push_node(PlanNode::SingleRow).expect("leaf");
  let carrier = lateral(&mut plan, leaf);
  plan.push_hierarchy(
    carrier,
    HierarchyPlan {
      input: leaf,
      base_width: 1,
      start_with: None,
      connect_by: ExprId(0),
      nocycle: false,
      path_li: Vec::new(),
      sibling_key_li: Vec::new(),
      max_depth: 4,
      uses_prior: false,
    },
  );
  plan.push_dml_rownum_limit(carrier, 2);
  plan.mark_rls_scan(leaf);

  let view = plan.as_ref();
  assert_eq!(view.hierarchy_of(carrier).expect("hierarchy").max_depth, 4);
  assert_eq!(view.dml_rownum_limit_of(carrier), Some(2));
  assert!(view.is_rls_scan(leaf));
  assert!(view.hierarchy_of(leaf).is_none());
}

//! `EXPLAIN` text/JSON schema tests, including pgAdmin 4 compatibility.

#[path = "explain/part_a.rs"]
mod part_a;
#[path = "explain/part_b.rs"]
mod part_b;

use anydb_base::{TableId, TierPolicy};
use anydb_expr::ExprId;
use anydb_gen::ExplainOption;
use anydb_plan::{PlanIr, PlanNode, ScanNode};

fn explain_option(pair_li: &[(&str, &str)]) -> ExplainOption {
  let owned_li: Vec<(String, String)> = pair_li
    .iter()
    .map(|(name, value)| (String::from(*name), String::from(*value)))
    .collect();
  ExplainOption::from_option_li(owned_li).expect("valid explain option list")
}

fn sample_plan() -> PlanIr {
  let mut plan = PlanIr::new();
  let scan = plan
    .push_node(PlanNode::Scan(Box::new(ScanNode {
      table_id: TableId::new(1),
      schema_sig: 1,
      col_li: 0..0,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    })))
    .expect("scan node");
  let filter = plan
    .push_node(PlanNode::Filter {
      input: scan,
      pred: ExprId(0),
    })
    .expect("filter node");
  let sort = plan
    .push_node(PlanNode::Sort {
      input: filter,
      key_li: 0..0,
    })
    .expect("sort node");
  let root = plan
    .push_node(PlanNode::Limit {
      input: sort,
      limit: None,
      offset: None,
      ties: None,
    })
    .expect("limit node");
  plan.with_root(root)
}

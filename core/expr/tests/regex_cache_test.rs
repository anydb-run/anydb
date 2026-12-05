//! Compiled regular expression cache slot accounting.

use core::cell::RefCell;

use anydb_base::Datum;
use anydb_expr::{EvalCtx, ExprId, ExprIr, ExprNode, FuncId, RegexStore, Result, eval_row};

/// Flag set covering every bit tracked by the cache mask.
const FLAG_LI: [&str; 4] = ["i", "m", "s", "x"];
/// Small capacity so one pattern can exceed it through flag variants alone.
const CACHE_CAP: usize = 3;

#[test]
fn regex_flag_mask_stays_within_cache_cap() -> Result<()> {
  let cache = RefCell::new(RegexStore::with_capacity(CACHE_CAP));
  for flag in FLAG_LI {
    let node_li = [
      ExprNode::Text("abc"),
      ExprNode::Text("a"),
      ExprNode::Text(flag),
      ExprNode::FuncCall {
        id: FuncId::RegexpLike,
        arg_li: 0..3,
      },
    ];
    let arg_li = [ExprId(0), ExprId(1), ExprId(2)];
    let ir = ExprIr::new(&node_li, &arg_li);
    let ctx = EvalCtx::with_regex(&[], &[], &cache);
    assert_eq!(eval_row(&ir, ExprId(3), &ctx)?, Datum::Bool(true));
  }
  assert!(cache.borrow().slot_cnt() <= CACHE_CAP);
  Ok(())
}

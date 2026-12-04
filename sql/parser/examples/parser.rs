//! Parse a query and a data-modification statement, then inspect the arena.

use anydb_parser::{Node, SetExpr, Stmt, parse};

fn main() -> anydb_parser::Result<()> {
  let sql = "WITH RECURSIVE t(n) AS \
             (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 5) \
             SELECT * FROM t";
  let parsed = parse(sql)?;

  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let with = stmt.with.as_ref().unwrap();
  assert!(with.recursive);
  let Node::Cte(cte) = parsed.arena.node(parsed.arena.list_slice(with.cte_li)[0]) else {
    unreachable!();
  };
  assert_eq!(cte.name.as_str(), "t");

  let inner = parsed.arena.stmt(cte.query).as_select().unwrap();
  let Node::SetExpr(SetExpr::SetOp { all, .. }) = parsed.arena.node(inner.body) else {
    unreachable!();
  };
  assert!(all);

  let parsed = parse(
    "INSERT INTO t (a, b) VALUES (1, 2), (3, 4) \
     ON CONFLICT (a) DO UPDATE SET b = excluded.b RETURNING *",
  )?;
  let Stmt::Insert(insert) = parsed.stmt(parsed.stmt_li[0]) else {
    unreachable!();
  };
  assert!(insert.on_conflict.is_some());
  assert!(!parsed.arena.list_slice(insert.returning_li).is_empty());

  Ok(())
}

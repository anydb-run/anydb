//! Regression tests for COMMENT ON structure, CALL named arguments, and DECLARE query restriction.

use anydb_pg_parser::{AstArena, ErrorKind, Expr, Node, NodeId, NodeList, Stmt, parse};

mod common;

fn ident_list(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  arena
    .list_slice(list)
    .iter()
    .map(|&id| match arena.node(id) {
      Node::Ident(ident) => ident.as_str().to_owned(),
      other => panic!("expected Ident, got {other:?}"),
    })
    .collect()
}

fn type_names(arena: &AstArena<'_>, id: NodeId) -> Vec<String> {
  match arena.node(id) {
    Node::Type(ty) => ident_list(arena, ty.name),
    other => panic!("expected Type, got {other:?}"),
  }
}

#[test]
fn comment_on_preserves_dots_multiword_kinds_and_parens() {
  let table_parsed = parse("COMMENT ON TABLE public.t IS 'orders'").expect("comment on table");
  let Stmt::Comment(comment) = table_parsed.stmt(table_parsed.stmt_li[0]) else {
    panic!("expected Stmt::Comment");
  };
  assert_eq!(ident_list(&table_parsed.arena, comment.kind), ["table"]);
  assert_eq!(
    ident_list(&table_parsed.arena, comment.object),
    ["public", "t"]
  );
  assert!(comment.comment.is_some());

  let col_parsed = parse("COMMENT ON COLUMN s.t.c IS NULL").expect("comment on column");
  let Stmt::Comment(col) = col_parsed.stmt(col_parsed.stmt_li[0]) else {
    panic!("expected Stmt::Comment");
  };
  assert_eq!(ident_list(&col_parsed.arena, col.kind), ["column"]);
  assert_eq!(ident_list(&col_parsed.arena, col.object), ["s", "t", "c"]);
  assert!(col.comment.is_none());

  let mv_parsed =
    parse("COMMENT ON MATERIALIZED VIEW analytics.mv IS 'mat'").expect("comment on mat view");
  let Stmt::Comment(mv) = mv_parsed.stmt(mv_parsed.stmt_li[0]) else {
    panic!("expected Stmt::Comment");
  };
  assert_eq!(
    ident_list(&mv_parsed.arena, mv.kind),
    ["materialized", "view"]
  );
  assert_eq!(ident_list(&mv_parsed.arena, mv.object), ["analytics", "mv"]);

  let ts_parsed = parse("COMMENT ON TEXT SEARCH CONFIGURATION pg_catalog.english IS 'ts'")
    .expect("comment on ts config");
  let Stmt::Comment(ts) = ts_parsed.stmt(ts_parsed.stmt_li[0]) else {
    panic!("expected Stmt::Comment");
  };
  assert_eq!(
    ident_list(&ts_parsed.arena, ts.kind),
    ["text", "search", "configuration"]
  );
  assert_eq!(
    ident_list(&ts_parsed.arena, ts.object),
    ["pg_catalog", "english"]
  );
}

#[test]
fn comment_on_preserves_routine_aggregate_cast_and_operator_signatures() {
  let fn_parsed =
    parse("COMMENT ON FUNCTION app.calc(IN a int4, b text) IS 'fn'").expect("comment on function");
  let Stmt::Comment(fn_stmt) = fn_parsed.stmt(fn_parsed.stmt_li[0]) else {
    panic!("expected Stmt::Comment");
  };
  assert_eq!(ident_list(&fn_parsed.arena, fn_stmt.kind), ["function"]);
  let fn_nodes = fn_parsed.arena.list_slice(fn_stmt.object);
  assert_eq!(fn_nodes.len(), 1);
  let Node::RoutineName {
    part_li, arg_li, ..
  } = fn_parsed.arena.node(fn_nodes[0])
  else {
    panic!("expected Node::RoutineName");
  };
  assert_eq!(ident_list(&fn_parsed.arena, *part_li), ["app", "calc"]);
  let args = fn_parsed.arena.list_slice(arg_li.expect("arg list"));
  assert_eq!(args.len(), 2);
  let Node::FuncArg(arg0) = fn_parsed.arena.node(args[0]) else {
    panic!("expected FuncArg");
  };
  assert_eq!(arg0.mode.as_ref().map(|m| m.as_str()), Some("in"));
  assert_eq!(arg0.name.as_ref().map(|n| n.as_str()), Some("a"));
  assert_eq!(type_names(&fn_parsed.arena, arg0.type_name), ["int4"]);
  let Node::FuncArg(arg1) = fn_parsed.arena.node(args[1]) else {
    panic!("expected FuncArg");
  };
  assert!(arg1.mode.is_none());
  assert_eq!(arg1.name.as_ref().map(|n| n.as_str()), Some("b"));
  assert_eq!(type_names(&fn_parsed.arena, arg1.type_name), ["text"]);

  let empty_fn = parse("COMMENT ON FUNCTION app.zero() IS 'zero'").expect("empty paren fn");
  let bare_fn = parse("COMMENT ON FUNCTION app.unique_fn IS 'bare'").expect("bare fn");
  let (Stmt::Comment(empty_c), Stmt::Comment(bare_c)) = (
    empty_fn.stmt(empty_fn.stmt_li[0]),
    bare_fn.stmt(bare_fn.stmt_li[0]),
  ) else {
    panic!("expected Stmt::Comment");
  };
  let Node::RoutineName {
    arg_li: empty_args, ..
  } = empty_fn
    .arena
    .node(empty_fn.arena.list_slice(empty_c.object)[0])
  else {
    panic!("expected RoutineName");
  };
  let Node::RoutineName {
    arg_li: bare_args, ..
  } = bare_fn
    .arena
    .node(bare_fn.arena.list_slice(bare_c.object)[0])
  else {
    panic!("expected RoutineName");
  };
  assert_eq!(empty_args.expect("Some([])").len(), 0);
  assert!(bare_args.is_none());

  let star_agg = parse("COMMENT ON AGGREGATE app.cnt(*) IS 'star'").expect("star agg");
  let Stmt::Comment(star_c) = star_agg.stmt(star_agg.stmt_li[0]) else {
    panic!("expected Stmt::Comment");
  };
  let Node::RoutineName {
    arg_li: star_args, ..
  } = star_agg
    .arena
    .node(star_agg.arena.list_slice(star_c.object)[0])
  else {
    panic!("expected RoutineName");
  };
  let star_slice = star_agg.arena.list_slice(star_args.expect("star arg"));
  assert!(matches!(star_agg.arena.node(star_slice[0]), Node::Star(_)));

  let cast_parsed = parse("COMMENT ON CAST (text AS int4) IS 'cast'").expect("comment on cast");
  let Stmt::Comment(cast_c) = cast_parsed.stmt(cast_parsed.stmt_li[0]) else {
    panic!("expected Stmt::Comment");
  };
  let cast_nodes = cast_parsed.arena.list_slice(cast_c.object);
  assert_eq!(cast_nodes.len(), 2);
  assert_eq!(type_names(&cast_parsed.arena, cast_nodes[0]), ["text"]);
  assert_eq!(type_names(&cast_parsed.arena, cast_nodes[1]), ["int4"]);

  let op_parsed =
    parse("COMMENT ON OPERATOR pg_catalog.+(NONE, int4) IS 'unary'").expect("comment on operator");
  let Stmt::Comment(op_c) = op_parsed.stmt(op_parsed.stmt_li[0]) else {
    panic!("expected Stmt::Comment");
  };
  let Node::RoutineName {
    part_li: op_parts,
    arg_li: op_args,
    ..
  } = op_parsed
    .arena
    .node(op_parsed.arena.list_slice(op_c.object)[0])
  else {
    panic!("expected RoutineName for operator");
  };
  assert_eq!(ident_list(&op_parsed.arena, *op_parts), ["pg_catalog", "+"]);
  let op_arg_slice = op_parsed.arena.list_slice(op_args.expect("op args"));
  assert_eq!(op_arg_slice.len(), 2);
  assert!(
    matches!(op_parsed.arena.node(op_arg_slice[0]), Node::Ident(id) if id.as_str() == "none")
  );
  assert_eq!(type_names(&op_parsed.arena, op_arg_slice[1]), ["int4"]);

  let chk_parsed = parse("COMMENT ON CONSTRAINT chk ON public.t IS 'c'").expect("constraint");
  let Stmt::Comment(chk_c) = chk_parsed.stmt(chk_parsed.stmt_li[0]) else {
    panic!("expected Stmt::Comment");
  };
  let chk_nodes = chk_parsed.arena.list_slice(chk_c.object);
  assert_eq!(chk_nodes.len(), 2);
  assert!(matches!(chk_parsed.arena.node(chk_nodes[0]), Node::Ident(id) if id.as_str() == "chk"));
  let Node::Name {
    part_li: rel_parts, ..
  } = chk_parsed.arena.node(chk_nodes[1])
  else {
    panic!("expected Node::Name");
  };
  assert_eq!(ident_list(&chk_parsed.arena, *rel_parts), ["public", "t"]);
}

#[test]
fn comment_on_rejects_malformed_dots_and_parens() {
  for bad in [
    "COMMENT ON TABLE public..t IS 'x'",
    "COMMENT ON TABLE public t IS 'x'",
    "COMMENT ON TABLE (public.t) IS 'x'",
    "COMMENT ON FUNCTION app.f(int4 IS 'x'",
    "COMMENT ON FUNCTION app.f(int4, ) IS 'x'",
    "COMMENT ON CAST text AS int4 IS 'x'",
    "COMMENT ON BOGUS foo IS 'x'",
  ] {
    let err = parse(bad).expect_err(bad);
    assert_eq!(
      err.kind,
      ErrorKind::Syntax,
      "expected syntax error for: {bad}"
    );
  }
}

#[test]
fn call_preserves_named_arguments() {
  let parsed = parse("CALL app.refresh(1, a => 'x', b := DEFAULT)").expect("call parsed");
  let Stmt::Call(call) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected Stmt::Call");
  };
  assert_eq!(ident_list(&parsed.arena, call.function), ["app", "refresh"]);
  let args = parsed.arena.list_slice(call.arg_li);
  assert_eq!(args.len(), 3);
  assert!(matches!(parsed.arena.node(args[0]), Node::Expr(_)));
  let Node::NamedArg(arg1) = parsed.arena.node(args[1]) else {
    panic!("expected Node::NamedArg for `a => 'x'`");
  };
  assert_eq!(arg1.name.as_str(), "a");
  assert!(matches!(
    parsed.arena.expr(arg1.value),
    Expr::Literal { .. }
  ));
  let Node::NamedArg(arg2) = parsed.arena.node(args[2]) else {
    panic!("expected Node::NamedArg for `b := DEFAULT`");
  };
  assert_eq!(arg2.name.as_str(), "b");
  assert!(matches!(
    parsed.arena.expr(arg2.value),
    Expr::Default { .. }
  ));
}

#[test]
fn declare_accepts_queries_and_rejects_non_query_statements() {
  for good in [
    "DECLARE c CURSOR FOR SELECT 1",
    "DECLARE c BINARY INSENSITIVE NO SCROLL CURSOR WITH HOLD FOR WITH cte AS (SELECT 1) SELECT * FROM cte",
    "DECLARE c CURSOR FOR VALUES (1, 2)",
    "DECLARE c CURSOR FOR TABLE t",
    "DECLARE c CURSOR FOR (SELECT 1 UNION SELECT 2)",
  ] {
    let parsed = parse(good).unwrap_or_else(|err| panic!("{good}: {err}"));
    let Stmt::Declare(decl) = parsed.stmt(parsed.stmt_li[0]) else {
      panic!("expected Stmt::Declare for {good}");
    };
    assert!(matches!(parsed.stmt(decl.query), Stmt::Select(_)));
  }

  for bad in [
    "DECLARE c CURSOR FOR INSERT INTO t VALUES (1)",
    "DECLARE c CURSOR FOR UPDATE t SET a = 1",
    "DECLARE c CURSOR FOR DELETE FROM t",
    "DECLARE c CURSOR FOR CREATE TABLE x (a int4)",
    "DECLARE c CURSOR FOR DROP TABLE t",
    "DECLARE c CURSOR FOR WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x",
  ] {
    let err = parse(bad).expect_err(bad);
    assert_eq!(
      err.kind,
      ErrorKind::Syntax,
      "expected syntax error for: {bad}"
    );
  }
}

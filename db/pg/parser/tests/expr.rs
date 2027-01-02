//! Pratt precedence, operators and expression forms.

mod common;

use anydb_pg_parser::{
  AstArena, Constraint, CreateObject, Expr, ExprAstId, FrameBound, Node, NodeList, SetExpr, Stmt,
  UnaryOp, parse, parse_expression,
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::FrameUnit;

fn expr(src: &str) -> (AstArena<'_>, ExprAstId) {
  parse_expression(src).unwrap_or_else(|error| panic!("{src}: {error}"))
}

fn binary<'s>(arena: &'s AstArena<'_>, id: ExprAstId) -> (&'s str, ExprAstId, ExprAstId) {
  let Expr::Binary {
    op, left, right, ..
  } = arena.expr(id)
  else {
    panic!("expected binary expression");
  };
  (op.as_str(), *left, *right)
}

#[test]
fn multiplicative_binds_tighter_than_additive() {
  let (arena, id) = expr("1 + 2 * 3");
  let (op, _, right) = binary(&arena, id);
  assert_eq!(op, "+");
  let (op, ..) = binary(&arena, right);
  assert_eq!(op, "*");
}

#[test]
fn comparison_binds_tighter_than_and() {
  let (arena, id) = expr("a = b AND c");
  let (op, left, _) = binary(&arena, id);
  assert_eq!(op, "and");
  let (op, ..) = binary(&arena, left);
  assert_eq!(op, "=");
}

#[test]
fn not_is_prefix_between_and_and_comparison() {
  let (arena, id) = expr("NOT a = b");
  let Expr::Unary { op, expr, .. } = arena.expr(id) else {
    panic!("expected unary NOT");
  };
  assert_eq!(*op, UnaryOp::Not);
  let (inner, ..) = binary(&arena, *expr);
  assert_eq!(inner, "=");
}

#[test]
fn unary_minus_binds_tighter_than_power() {
  let (arena, id) = expr("-2 ^ 2");
  let (op, left, _) = binary(&arena, id);
  assert_eq!(op, "^");
  assert!(matches!(
    arena.expr(left),
    Expr::Unary {
      op: UnaryOp::Minus,
      ..
    }
  ));
}

#[test]
fn cast_binds_tighter_than_addition() {
  let (arena, id) = expr("a::u64 + 1");
  let (op, left, _) = binary(&arena, id);
  assert_eq!(op, "+");
  let Expr::Cast { type_name, .. } = arena.expr(left) else {
    panic!("expected cast");
  };
  let Node::Type(ty) = arena.node(*type_name) else {
    panic!("expected type node");
  };
  assert_eq!(ty.builtin, Some(SqlType::Uint8));
  assert_eq!(ty.array_dim, 0);
}

#[test]
fn predicates() {
  let (arena, id) = expr("a IS NOT NULL");
  assert!(matches!(arena.expr(id), Expr::IsNull { negated: true, .. }));

  let (arena, id) = expr("a IS NOT DISTINCT FROM b");
  assert!(matches!(
    arena.expr(id),
    Expr::IsDistinct { negated: true, .. }
  ));

  let (arena, id) = expr("a NOT IN (1, 2)");
  let Expr::InList {
    value_li, negated, ..
  } = arena.expr(id)
  else {
    panic!("expected IN list");
  };
  assert!(negated);
  assert_eq!(arena.list_slice(*value_li).len(), 2);

  let (arena, id) = expr("a NOT BETWEEN 1 AND 2");
  let Expr::Between { negated, .. } = arena.expr(id) else {
    panic!("expected BETWEEN");
  };
  assert!(negated);

  let (arena, id) = expr(r#"a LIKE 'x%' ESCAPE '\'"#);
  let Expr::Like { escape, .. } = arena.expr(id) else {
    panic!("expected LIKE");
  };
  assert!(escape.is_some());

  let (arena, id) = expr("a ILIKE 'x%'");
  assert!(matches!(
    arena.expr(id),
    Expr::Like {
      case_insensitive: true,
      ..
    }
  ));
}

#[test]
fn json_operators_are_left_associative() {
  let (arena, id) = expr("a -> 'k' ->> 'v'");
  let (op, left, _) = binary(&arena, id);
  assert_eq!(op, "->>");
  let (op, ..) = binary(&arena, left);
  assert_eq!(op, "->");
}

#[test]
fn subscripts_slices_and_fields() {
  let (arena, id) = expr("a[1:2]");
  let Expr::Subscript {
    lower,
    upper,
    is_slice,
    ..
  } = arena.expr(id)
  else {
    panic!("expected subscript");
  };
  assert!(*is_slice);
  assert!(lower.is_some() && upper.is_some());

  let (arena, id) = expr("a.b.c");
  let Expr::ColumnRef { field_li, .. } = arena.expr(id) else {
    panic!("expected column reference");
  };
  assert_eq!(arena.list_slice(*field_li).len(), 3);
}

#[test]
fn parameters_and_literals() {
  let (arena, id) = expr(":name");
  assert!(matches!(arena.expr(id), Expr::NamedParam { .. }));

  let (arena, id) = expr("$3");
  assert!(matches!(arena.expr(id), Expr::Param { id: 3, .. }));

  let (arena, id) = expr("u64 '42'");
  let Expr::Cast { type_name, .. } = arena.expr(id) else {
    panic!("expected typed literal");
  };
  let Node::Type(ty) = arena.node(*type_name) else {
    panic!("expected type");
  };
  assert_eq!(ty.builtin, Some(SqlType::Uint8));

  let (arena, id) = expr("CAST(a AS u32[])");
  let Expr::Cast { type_name, .. } = arena.expr(id) else {
    panic!("expected cast");
  };
  let Node::Type(ty) = arena.node(*type_name) else {
    panic!("expected type");
  };
  assert_eq!(ty.array_dim, 1);
  assert_eq!(ty.builtin, Some(SqlType::Uint4));
}

#[test]
fn case_array_row_and_subquery() {
  let (arena, id) = expr("CASE WHEN a THEN 1 ELSE 2 END");
  let Expr::Case {
    when_li, else_expr, ..
  } = arena.expr(id)
  else {
    panic!("expected CASE");
  };
  assert_eq!(arena.list_slice(*when_li).len(), 1);
  assert!(else_expr.is_some());

  let (arena, id) = expr("ARRAY[1, 2]");
  assert!(matches!(arena.expr(id), Expr::Array { query: None, .. }));

  let (arena, id) = expr("(1, 2)");
  assert!(matches!(arena.expr(id), Expr::Row { .. }));

  let (arena, id) = expr("EXISTS (SELECT 1)");
  assert!(matches!(arena.expr(id), Expr::Exists { .. }));
}

#[test]
fn aggregate_filter_and_window() {
  let (arena, id) = expr(
    "count(DISTINCT a) FILTER (WHERE a > 1) OVER \
     (PARTITION BY b ORDER BY c ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
  );
  let Expr::Func {
    distinct,
    filter,
    over,
    ..
  } = arena.expr(id)
  else {
    panic!("expected function call");
  };
  assert!(distinct);
  assert!(filter.is_some());
  let Node::Window(window) = arena.node(over.expect("OVER")) else {
    panic!("expected window spec");
  };
  assert_eq!(arena.list_slice(window.partition_li).len(), 1);
  assert_eq!(arena.list_slice(window.order_li).len(), 1);
  let frame = window.frame.expect("frame");
  assert_eq!(frame.unit, FrameUnit::Rows);
  assert!(matches!(frame.start, FrameBound::Preceding(Some(_))));
  assert!(matches!(frame.end, Some(FrameBound::CurrentRow)));
}

#[test]
fn between_asymmetric_and_left_associative_at_time_zone() {
  let (arena, id) = expr("a BETWEEN ASYMMETRIC 1 AND 2");
  assert!(matches!(
    arena.expr(id),
    Expr::Between {
      symmetric: false,
      ..
    }
  ));

  let (arena, id) = expr("a AT TIME ZONE b AT TIME ZONE c");
  let Expr::AtTimeZone { expr, .. } = arena.expr(id) else {
    panic!("expected AT TIME ZONE");
  };
  assert!(matches!(arena.expr(*expr), Expr::AtTimeZone { .. }));
}

#[test]
fn operator_construct_keeps_the_qualified_spelling() {
  let (arena, id) = expr("a OPERATOR(pg_catalog.~~) b");
  let (op, ..) = binary(&arena, id);
  assert_eq!(op, "~~");

  let (arena, id) = expr("a OPERATOR(pg_catalog.!~) b OR c");
  let (op, left, _) = binary(&arena, id);
  assert_eq!(op, "or");
  let (inner, ..) = binary(&arena, left);
  assert_eq!(inner, "!~");
}

#[test]
fn operator_construct_is_left_associative() {
  let (arena, id) = expr("a OPERATOR(pg_catalog.||) b OPERATOR(pg_catalog.||) c");
  let (op, left, _) = binary(&arena, id);
  assert_eq!(op, "||");
  let (inner, ..) = binary(&arena, left);
  assert_eq!(inner, "||");
}

#[test]
fn collate_and_at_time_zone() {
  let (arena, id) = expr("a COLLATE \"C\"");
  assert!(matches!(arena.expr(id), Expr::Collate { .. }));

  let (arena, id) = expr("ts AT TIME ZONE 'UTC'");
  assert!(matches!(
    arena.expr(id),
    Expr::AtTimeZone { zone: Some(_), .. }
  ));

  let (arena, id) = expr("ts AT LOCAL");
  assert!(matches!(
    arena.expr(id),
    Expr::AtTimeZone { zone: None, .. }
  ));
}

/// Identifier texts of a dotted name list.
fn name_parts(arena: &AstArena<'_>, node_li: NodeList) -> Vec<String> {
  arena
    .list_slice(node_li)
    .iter()
    .map(|&id| match arena.node(id) {
      Node::Ident(ident) => ident.as_str().to_owned(),
      _ => panic!("expected an identifier in the name"),
    })
    .collect()
}

/// Identifier texts of the collation name of a `COLLATE` expression.
fn collation_parts(arena: &AstArena<'_>, id: ExprAstId) -> Vec<String> {
  let Expr::Collate { collation, .. } = arena.expr(id) else {
    panic!("expected a COLLATE expression");
  };
  name_parts(arena, *collation)
}

#[test]
fn collate_accepts_keyword_qualified_name_segments() {
  let (arena, id) = expr("'a' COLLATE pg_catalog.default");
  assert_eq!(collation_parts(&arena, id), ["pg_catalog", "default"]);

  let parsed = parse("SELECT 'a' COLLATE pg_catalog.default").unwrap();
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(stmt.body) else {
    panic!("expected a SELECT core");
  };
  let target_li = parsed.arena.list_slice(core.target_li);
  let [target_id] = target_li else {
    panic!("one target expected");
  };
  let Node::Target(target) = parsed.arena.node(*target_id) else {
    panic!("expected a target");
  };
  assert_eq!(
    collation_parts(&parsed.arena, target.expr),
    ["pg_catalog", "default"]
  );
}

#[test]
fn order_by_collate_accepts_keyword_qualified_name_segments() {
  let sql = "SELECT c FROM t ORDER BY c COLLATE pg_catalog.default";
  let parsed = parse(sql).unwrap();
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let order_li = parsed.arena.list_slice(stmt.order_li);
  let [order_id] = order_li else {
    panic!("one ORDER BY item expected");
  };
  let Node::OrderBy(item) = parsed.arena.node(*order_id) else {
    panic!("expected an ORDER BY item");
  };
  assert_eq!(
    collation_parts(&parsed.arena, item.expr),
    ["pg_catalog", "default"]
  );
}

#[test]
fn create_table_column_collate_accepts_keyword_segments() {
  let sql = "CREATE TABLE t (c text COLLATE pg_catalog.default)";
  let parsed = parse(sql).unwrap();
  let Stmt::Create(create) = parsed.stmt(parsed.stmt_li[0]) else {
    panic!("expected CREATE");
  };
  let CreateObject::Table(table) = &create.object else {
    panic!("expected CREATE TABLE");
  };
  let element_li = parsed.arena.list_slice(table.element_li);
  let [col_id] = element_li else {
    panic!("one column expected");
  };
  let Node::Column(column) = parsed.arena.node(*col_id) else {
    panic!("expected a column definition");
  };
  let constraint_li = parsed.arena.list_slice(column.constraint_li);
  let [constraint_id] = constraint_li else {
    panic!("one column constraint expected");
  };
  let Node::Constraint {
    node: Constraint::Collate(collation),
    ..
  } = parsed.arena.node(*constraint_id)
  else {
    panic!("expected a COLLATE constraint");
  };
  assert_eq!(
    name_parts(&parsed.arena, *collation),
    ["pg_catalog", "default"]
  );
}

#[test]
fn psql_dt_query_with_system_collate_parses() {
  let sql = "SELECT n.nspname, c.relname FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relname OPERATOR(pg_catalog.~) '^(t)$' \
             COLLATE pg_catalog.default ORDER BY 2";
  let parsed = parse(sql).unwrap();
  let stmt = parsed.stmt(parsed.stmt_li[0]).as_select().unwrap();
  let order_li = parsed.arena.list_slice(stmt.order_li);
  assert_eq!(order_li.len(), 1);
}

#[test]
fn collate_rejects_reserved_keyword_first_segment() {
  assert!(parse("SELECT 'a' COLLATE default").is_err());
  assert!(parse("SELECT 'a' COLLATE default.pg_catalog").is_err());
  assert!(parse("CREATE TABLE t (c text COLLATE default.default)").is_err());
}

#[test]
fn substring_for_count_starts_at_the_first_character() {
  let (arena, id) = expr("substring('abcdef' for 3)");
  let Expr::Func { arg_li, .. } = arena.expr(id) else {
    panic!("expected a function call");
  };
  let arg_li = arena.list_slice(*arg_li);
  assert_eq!(arg_li.len(), 3, "substring needs value, start and count");
}

#[test]
fn substring_from_for_parses() {
  let (arena, id) = expr("substring('abcdef' from 2 for 3)");
  let Expr::Func { arg_li, .. } = arena.expr(id) else {
    panic!("expected a function call");
  };
  assert_eq!(arena.list_slice(*arg_li).len(), 3);
}

#[test]
fn make_interval_named_args_expand_to_seven_positions() {
  let (arena, id) = expr("make_interval(secs => 60)");
  let Expr::Func { arg_li, .. } = arena.expr(id) else {
    panic!("expected function call");
  };
  let arg_li = arena.list_slice(*arg_li);
  assert_eq!(arg_li.len(), 7);
  assert!(matches!(
    arena.node(arg_li[0]),
    Node::Expr(Expr::Literal { .. })
  ));
  assert!(matches!(
    arena.node(arg_li[6]),
    Node::Expr(Expr::Literal { .. })
  ));

  let (arena, id) = expr("make_interval()");
  let Expr::Func { arg_li, .. } = arena.expr(id) else {
    panic!("expected function call");
  };
  assert_eq!(arena.list_slice(*arg_li).len(), 7);

  // GV6_118: reject unknown/duplicate/misordered/excess arguments on built-in make_interval.
  for bad in [
    "make_interval(foo => 1)",
    "make_interval(days => 1, days => 2)",
    "make_interval(1, years => 2)",
    "make_interval(days => 1, 2)",
    "make_interval(1, 2, 3, 4, 5, 6, 7, 8)",
  ] {
    assert!(parse_expression(bad).is_err(), "expected error for `{bad}`");
  }
  // pg_catalog.make_interval expands cleanly while user_schema.make_interval preserves NamedArg.
  let (arena, pg_id) = expr("pg_catalog.make_interval(secs => 5)");
  let Expr::Func { arg_li, .. } = arena.expr(pg_id) else {
    panic!("expected pg_catalog.make_interval call");
  };
  assert_eq!(arena.list_slice(*arg_li).len(), 7);
  let (arena, user_id) = expr("user_schema.make_interval(foo => 1)");
  let Expr::Func { arg_li, .. } = arena.expr(user_id) else {
    panic!("expected user_schema.make_interval call");
  };
  let user_args = arena.list_slice(*arg_li);
  assert_eq!(user_args.len(), 1);
  assert!(matches!(arena.node(user_args[0]), Node::NamedArg(_)));
}

#[test]
fn json_constructor_options_are_structured_and_strict() {
  use anydb_pg_parser::JsonEncoding;
  for (encoding, expected) in [
    ("UTF8", JsonEncoding::Utf8),
    ("UTF16", JsonEncoding::Utf16),
    ("UTF32", JsonEncoding::Utf32),
  ] {
    let sql = format!("JSON('123'::bytea FORMAT JSON ENCODING {encoding} WITH UNIQUE KEYS)");
    let (arena, id) = expr(&sql);
    let Expr::Func {
      arg_li,
      json_parse: Some(options),
      ..
    } = arena.expr(id)
    else {
      panic!("expected options");
    };
    assert!(options.format_json);
    assert_eq!(options.encoding, Some(expected));
    assert_eq!(options.unique_keys, Some(true));
    let [arg] = arena.list_slice(*arg_li) else {
      panic!("one input expected");
    };
    assert!(matches!(arena.node(*arg), Node::Expr(Expr::Cast { .. })));
  }
  let (arena, id) = expr("JSON(coalesce(x, y) WITHOUT UNIQUE)");
  let Expr::Func {
    json_parse: Some(options),
    ..
  } = arena.expr(id)
  else {
    panic!("expected options");
  };
  assert!(!options.format_json);
  assert_eq!(options.unique_keys, Some(false));
  for sql in [
    "JSON()",
    "JSON(a,b)",
    "JSON(a FORMAT)",
    "JSON(a ENCODING UTF8)",
    "JSON(a FORMAT JSON ENCODING LATIN1)",
    "JSON(a WITH KEYS)",
    "JSON(a WITH UNIQUE WITH UNIQUE)",
    "JSON(a WITHOUT UNIQUE KEYS FORMAT JSON)",
    "ns.json(a FORMAT JSON)",
    r#""json"(a FORMAT JSON)"#,
  ] {
    assert!(parse_expression(sql).is_err(), "{sql}");
  }
}

#[test]
fn lg5_37_ident_part_iter_handles_empty_quoted_and_qualified_names() {
  // Empty node list yields no segments.
  let (arena, _) = expr("1");
  let empty: Vec<&str> = arena.ident_part_iter(NodeList::EMPTY).collect();
  assert!(empty.is_empty());

  // Non-identifier nodes in a list are skipped.
  let (arena, fn_id) = expr("f(1, 2)");
  let Expr::Func { arg_li, .. } = arena.expr(fn_id) else {
    panic!("expected function call");
  };
  let non_ident: Vec<&str> = arena.ident_part_iter(*arg_li).collect();
  assert!(non_ident.is_empty());

  // Quoted qualified column name preserves casing without quotes.
  let (arena, col_id) = expr(r#""MySchema"."MyTable"."MyCol""#);
  let Expr::ColumnRef { field_li, .. } = arena.expr(col_id) else {
    panic!("expected column reference");
  };
  let col_parts: Vec<&str> = arena.ident_part_iter(*field_li).collect();
  assert_eq!(col_parts, vec!["MySchema", "MyTable", "MyCol"]);

  // Bare, pg_catalog, public, other schema, and three-part nextval calls.
  for (sql, want) in [
    ("nextval('s')", vec!["nextval"]),
    ("pg_catalog.nextval('s')", vec!["pg_catalog", "nextval"]),
    ("public.nextval('s')", vec!["public", "nextval"]),
    ("other.nextval('s')", vec!["other", "nextval"]),
    (
      "db.pg_catalog.nextval('s')",
      vec!["db", "pg_catalog", "nextval"],
    ),
  ] {
    let (arena, id) = expr(sql);
    let Expr::Func { name, .. } = arena.expr(id) else {
      panic!("expected function call for {sql}");
    };
    let parts: Vec<&str> = arena.ident_part_iter(*name).collect();
    assert_eq!(parts, want, "{sql}");
  }
}

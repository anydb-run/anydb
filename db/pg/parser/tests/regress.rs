//! Self-contained PostgreSQL parser regression unit tests.
//!
//! Full official PostgreSQL `src/test/regress/sql` corpus parsing lives in the
//! independent `compat` repository (`compat/pg/regress`).

use anydb_pg_parser::{
  Error, ErrorKind, Expr, ExprAstId, FromKind, JsonEncoding, Literal, Node, NumKind, Parsed,
  ReindexKind, SetExpr, Stmt, parse, parse_expression,
};

/// Parses one SQL string and formats failures with the source text.
fn parse_ok(sql: &str) -> Result<Parsed<'_>, String> {
  parse(sql).map_err(|error| format!("{sql}: {error}"))
}

/// Parses one SQL string and returns the diagnostic when it is rejected.
fn parse_err(sql: &str) -> Result<Error, String> {
  match parse(sql) {
    Ok(_) => Err(format!("{sql}: expected a parse error")),
    Err(error) => Ok(error),
  }
}

/// Expression of the first output column of the single `SELECT` statement.
fn first_target_expr(parsed: &Parsed<'_>) -> Result<ExprAstId, String> {
  assert_eq!(parsed.stmt_li.len(), 1);
  let select = parsed
    .stmt(parsed.stmt_li[0])
    .as_select()
    .ok_or_else(|| String::from("expected SELECT"))?;
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    return Err(String::from("expected SELECT core"));
  };
  let target_id = parsed
    .arena
    .list_slice(core.target_li)
    .first()
    .copied()
    .ok_or_else(|| String::from("expected SELECT target"))?;
  let Node::Target(target) = parsed.arena.node(target_id) else {
    return Err(String::from("expected SELECT target"));
  };
  Ok(target.expr)
}

#[test]
fn malformed_statements_are_rejected() -> Result<(), String> {
  for sql in [
    "json_object(",
    "ANALYZE ((((",
    "WITH a AS (SELECT 1) bogus",
    "foo bar",
    "123",
    "SELEC 1",
    "CREATE FUNCTION f() RETURNS int BEGIN ATOMIC SELECT 1;",
  ] {
    let error = parse_err(sql)?;
    assert_eq!(error.kind, ErrorKind::Syntax, "{sql}: {error}");
  }
  Ok(())
}

#[test]
fn deep_nesting_hits_the_depth_limit() -> Result<(), String> {
  let explain = "EXPLAIN ".repeat(300) + "SELECT 1";
  let prepare = "PREPARE p AS ".repeat(300) + "SELECT 1";
  let with = "WITH cte AS (".repeat(300) + "SELECT 1" + &")".repeat(300);
  for sql in [explain, prepare, with] {
    let error = parse_err(&sql)?;
    assert_eq!(error.kind, ErrorKind::Limit, "{error}");
  }
  Ok(())
}

#[test]
fn extension_types_and_named_parameters_parse() -> Result<(), String> {
  let src = "SELECT i8 '1', u8 '2', u16 '3', u32 '4', u64 '5', i128 '6', u128 '7', \
             :name, $1, a::i64 + :n FROM t WHERE x = :name";
  let parsed = parse_ok(src)?;
  assert_eq!(parsed.stmt_li.len(), 1);
  Ok(())
}

#[test]
fn nested_call_depth_stops_before_the_thread_stack() -> Result<(), String> {
  // Nested function calls cost far more parser frames than the depth counter
  // assumed, so the stack budget must reject them before the 2 MiB test
  // thread overflows.
  let call_sql = format!("SELECT {}1{}", "abs(".repeat(4_000), ")".repeat(4_000));
  let subselect = format!("SELECT {}1{}", "(SELECT ".repeat(4_000), ")".repeat(4_000));
  for sql in [call_sql, subselect] {
    let error = parse_err(&sql)?;
    assert_eq!(error.kind, ErrorKind::Limit, "{error}");
    assert_eq!(error.sqlstate(), "54001");
  }
  Ok(())
}

#[test]
fn bounded_seed_token_soup_never_aborts() -> Result<(), String> {
  const TOKEN_LI: &[&str] = &[
    "SELECT", "FROM", "WHERE", "(", ")", ",", "1", "'a'", "a", "t", "+", "-", "*", "/", "=", "<",
    ">", "AND", "OR", "NOT", "NULL", "IS", "IN", "BETWEEN", "CASE", "WHEN", "THEN", "ELSE", "END",
    "CAST", "AS", "int", "text", "::", "[", "]", ".", "JOIN", "ON", "GROUP", "BY", "ORDER",
    "LIMIT", "OFFSET", "WITH", "INSERT", "INTO", "VALUES", "UPDATE", "SET", "DELETE", "CREATE",
    "TABLE", "VIEW", "INDEX", "DISTINCT", "UNION", "ALL", "EXISTS", "ARRAY", "ROW", "LATERAL",
    "$1", ":p", "/*", "*/", "--", "\n", ";", "E'\\n'", "u&'a'", "{", "}", "&", "|", "^",
  ];
  // A fixed splitmix64 stream keeps the corpus identical on every run.
  let mut state = 0x9e37_79b9_7f4a_7c15u64;
  let mut iter_cnt = 0_usize;
  let mut ok_cnt = 0_usize;
  let mut err_cnt = 0_usize;
  for _ in 0..20_000 {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    let len = (state as usize % 48) + 1;
    let mut sql = String::new();
    for _ in 0..len {
      state ^= state << 13;
      state ^= state >> 7;
      state ^= state << 17;
      sql.push_str(TOKEN_LI[state as usize % TOKEN_LI.len()]);
      sql.push(' ');
    }
    iter_cnt += 1;
    // Any structured diagnostic is acceptable; an abort is not.
    match parse(&sql) {
      Ok(_) => ok_cnt += 1,
      Err(err) => {
        err_cnt += 1;
        assert_eq!(err.sqlstate().len(), 5);
      }
    }
  }
  assert_eq!(iter_cnt, 20_000);
  assert_eq!(ok_cnt + err_cnt, 20_000);
  assert!(err_cnt > 0);
  Ok(())
}

#[test]
fn radix_literals_accept_underscore_separators() -> Result<(), String> {
  let parsed = parse_ok(
    "SELECT 0b_10_0101; \
     SELECT int2 '0b_10_0101', int4 '0b_10_0101', int8 '0b_10_0101', 0o_7_7, 0x_ff_00;",
  )?;
  assert_eq!(parsed.stmt_li.len(), 2);
  for (src, expected_text, expected_kind) in [
    ("0b_10_0101", "0b_10_0101", NumKind::Bin),
    ("0B_10_0101", "0B_10_0101", NumKind::Bin),
    ("0o_7_7", "0o_7_7", NumKind::Oct),
    ("0O_7_7", "0O_7_7", NumKind::Oct),
    ("0x_ff_00", "0x_ff_00", NumKind::Hex),
    ("0X_FF_00", "0X_FF_00", NumKind::Hex),
  ] {
    let (arena, id) = parse_expression(src).map_err(|error| format!("{src}: {error}"))?;
    match arena.expr(id) {
      Expr::Literal {
        lit: Literal::Number { text, kind },
        ..
      } => {
        assert_eq!(*text, expected_text, "{src}");
        assert_eq!(*kind, expected_kind, "{src}");
      }
      other => return Err(format!("expected number literal for {src}, got {other:?}")),
    }
  }
  for src in ["1_000_000", "1_000.000_005", "1_000.5e0_1"] {
    let (arena, id) = parse_expression(src).map_err(|error| format!("{src}: {error}"))?;
    let Expr::Literal {
      lit: Literal::Number { .. },
      ..
    } = arena.expr(id)
    else {
      return Err(format!("expected number literal for {src}"));
    };
  }
  for sql in [
    "SELECT 0b_;",
    "SELECT 0b102;",
    "SELECT 0b__10;",
    "SELECT 0b10_;",
    "SELECT 0o_;",
    "SELECT 0o8;",
    "SELECT 0x_;",
    "SELECT 0xG;",
  ] {
    let error = parse_err(sql)?;
    assert_eq!(error.kind, ErrorKind::BadNumber, "{sql}: {error}");
  }
  Ok(())
}

#[test]
fn is_json_predicate_forms_and_invalid_tails() -> Result<(), String> {
  for sql in [
    "SELECT doc IS JSON;",
    "SELECT doc IS NOT JSON;",
    "SELECT doc IS JSON VALUE;",
    "SELECT doc IS JSON ARRAY;",
    "SELECT doc IS JSON OBJECT;",
    "SELECT doc IS JSON SCALAR;",
    "SELECT doc IS JSON WITH UNIQUE;",
    "SELECT doc IS JSON WITHOUT UNIQUE KEYS;",
    "SELECT doc IS JSON ARRAY WITH UNIQUE KEYS;",
    "CREATE VIEW v AS SELECT doc IS JSON WITH CHECK OPTION;",
  ] {
    parse_ok(sql)?;
  }
  for sql in [
    "SELECT (doc IS JSON VALUE OBJECT);",
    "SELECT doc IS JSON WITH KEYS;",
    "SELECT doc IS JSON WITH UNIQUE WITH UNIQUE;",
  ] {
    let error = parse_err(sql)?;
    assert_eq!(error.kind, ErrorKind::Syntax, "{sql}: {error}");
  }
  Ok(())
}

#[test]
fn psql_client_metacommands_and_variables_are_distinguished_from_server_sql() -> Result<(), String>
{
  for sql in ["\\set foo bar", "\\g", "\\dt", "\\c mydb", "\\p", "\\r"] {
    let error = parse_err(sql)?;
    assert_eq!(error.kind, ErrorKind::Syntax, "{sql}: {error}");
    assert_eq!(error.sqlstate(), "42601", "{sql}: {error}");
  }
  for sql in [
    "REINDEX SCHEMA CONCURRENTLY :temp_schema_name;",
    "REINDEX SCHEMA CONCURRENTLY;",
    "REINDEX TABLE;",
    "EXPLAIN :query_var;",
    ":temp_schema_name;",
  ] {
    let error = parse_err(sql)?;
    assert_eq!(error.kind, ErrorKind::Syntax, "{sql}: {error}");
    assert_eq!(error.sqlstate(), "42601", "{sql}: {error}");
  }
  for sql in ["REINDEX DATABASE;", "REINDEX SYSTEM;"] {
    parse_ok(sql)?;
  }
  parse_ok("REINDEX SCHEMA CONCURRENTLY psql_var_temp_schema_name;")?;
  let sql = "SELECT :name FROM t WHERE id = :id;";
  let parsed = parse_ok(sql)?;
  let target = first_target_expr(&parsed)?;
  let Expr::NamedParam { name, .. } = parsed.arena.expr(target) else {
    return Err(format!("expected named parameter target for {sql}"));
  };
  assert_eq!(name.as_str(), "name", "{sql}");
  let select = parsed
    .stmt(parsed.stmt_li[0])
    .as_select()
    .ok_or_else(|| format!("expected SELECT for {sql}"))?;
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    return Err(format!("expected SELECT core for {sql}"));
  };
  let Some(where_expr) = core.where_clause else {
    return Err(format!("expected WHERE clause for {sql}"));
  };
  let Expr::Binary { right, .. } = parsed.arena.expr(where_expr) else {
    return Err(format!("expected binary predicate for {sql}"));
  };
  let Expr::NamedParam { name, .. } = parsed.arena.expr(*right) else {
    return Err(format!("expected named parameter in WHERE for {sql}"));
  };
  assert_eq!(name.as_str(), "id", "{sql}");
  Ok(())
}

#[test]
fn sql_json_constructors_and_query_functions() -> Result<(), String> {
  for (sql, expected_name) in [
    ("SELECT json_object('a': 1, 'b': 2);", "json_object"),
    ("SELECT json_array(1, 2, 3);", "json_array"),
    ("SELECT json_value(doc, '$.a');", "json_value"),
    ("SELECT json_query(doc, '$.a');", "json_query"),
    ("SELECT json_exists(doc, '$.a');", "json_exists"),
    ("SELECT json_scalar(1);", "json_scalar"),
    ("SELECT json_serialize(doc);", "json_serialize"),
  ] {
    let parsed = parse_ok(sql)?;
    let expr = first_target_expr(&parsed)?;
    let Expr::Func { name, .. } = parsed.arena.expr(expr) else {
      return Err(format!("expected function call: {sql}"));
    };
    let Some(last) =
      parsed
        .arena
        .list_slice(*name)
        .last()
        .and_then(|&id| match parsed.arena.node(id) {
          Node::Ident(ident) => Some(ident.as_str()),
          _ => None,
        })
    else {
      return Err(format!("expected function name: {sql}"));
    };
    assert_eq!(last, expected_name, "{sql}");
  }

  let sql = "SELECT json('{\"a\": 1}' FORMAT JSON ENCODING UTF8 WITH UNIQUE KEYS);";
  let parsed = parse_ok(sql)?;
  let expr = first_target_expr(&parsed)?;
  let Expr::Func {
    json_parse: Some(options),
    ..
  } = parsed.arena.expr(expr)
  else {
    return Err(format!("expected JSON options: {sql}"));
  };
  assert!(options.format_json, "{sql}");
  assert_eq!(options.encoding, Some(JsonEncoding::Utf8), "{sql}");
  assert_eq!(options.unique_keys, Some(true), "{sql}");

  let sql = "SELECT * FROM json_table('{}', '$[*]' COLUMNS (a int PATH '$.a')) AS jt;";
  let parsed = parse_ok(sql)?;
  assert_eq!(parsed.stmt_li.len(), 1, "{sql}");
  let select = parsed
    .stmt(parsed.stmt_li[0])
    .as_select()
    .ok_or_else(|| format!("expected SELECT: {sql}"))?;
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    return Err(format!("expected SELECT core: {sql}"));
  };
  let from_id = parsed
    .arena
    .list_slice(core.from_li)
    .first()
    .copied()
    .ok_or_else(|| format!("expected FROM item: {sql}"))?;
  let Node::From(item) = parsed.arena.node(from_id) else {
    return Err(format!("expected FROM item: {sql}"));
  };
  assert!(matches!(&item.kind, FromKind::Function(_)), "{sql}");
  let Some(alias) = item.alias.as_ref() else {
    return Err(format!("expected jt alias: {sql}"));
  };
  assert_eq!(alias.name.as_str(), "jt", "{sql}");
  Ok(())
}

#[test]
fn reindex_schema_and_table_concurrently() -> Result<(), String> {
  for (sql, expected_kind) in [
    (
      "REINDEX SCHEMA CONCURRENTLY psql_var_temp_schema_name;",
      ReindexKind::Schema,
    ),
    (
      "REINDEX (VERBOSE) TABLE CONCURRENTLY t;",
      ReindexKind::Table,
    ),
  ] {
    let parsed = parse_ok(sql)?;
    assert_eq!(parsed.stmt_li.len(), 1, "{sql}");
    let Stmt::Reindex(reindex) = parsed.stmt(parsed.stmt_li[0]) else {
      return Err(format!("expected REINDEX: {sql}"));
    };
    assert_eq!(reindex.kind, expected_kind, "{sql}");
    assert!(reindex.concurrently, "{sql}");
    assert!(!reindex.target.is_empty(), "{sql}");
  }
  Ok(())
}

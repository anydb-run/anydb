//! `OPERATOR(schema.op)` and polymorphic array element binding.

use anydb_base::RoleId;
use anydb_expr::{BinaryOp, ExprNode};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{Error, PlanIr, RoleContext, SchemaSnapshot};
use anydb_spi_type::SqlType;

use crate::support::ctx;

fn bind(sql: &str) -> Result<PlanIr, Error> {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE public.t (id int8, note text);")?;
  bind_sql(&schema, ctx(), RoleContext::role(RoleId::new(1)), sql)
}

fn has_binary(plan: &PlanIr, want: BinaryOp) -> bool {
  plan
    .expr_node_li
    .iter()
    .any(|node| matches!(node, ExprNode::Binary { op, .. } if *op == want))
}

fn has_not(plan: &PlanIr) -> bool {
  plan
    .expr_node_li
    .iter()
    .any(|node| matches!(node, ExprNode::Not(_)))
}

#[test]
fn operator_construct_binds_pg_catalog_spellings() -> Result<(), Error> {
  for sql in [
    "SELECT id FROM t WHERE note OPERATOR(pg_catalog.~~) 'a%'",
    "SELECT id FROM t WHERE note OPERATOR(pg_catalog.~~*) 'a%'",
    "SELECT id FROM t WHERE note OPERATOR(pg_catalog.~) '^a'",
    "SELECT id FROM t WHERE note OPERATOR(pg_catalog.~*) '^a'",
    "SELECT note OPERATOR(pg_catalog.||) note FROM t",
    "SELECT id FROM t WHERE id OPERATOR(pg_catalog.=) 1",
  ] {
    bind(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
  }
  Ok(())
}

#[test]
fn negated_operator_construct_adds_not() -> Result<(), Error> {
  let like = bind("SELECT id FROM t WHERE note OPERATOR(pg_catalog.~~) 'a%'")?;
  assert!(has_binary(&like, BinaryOp::Like));
  assert!(!has_not(&like));

  let not_like = bind("SELECT id FROM t WHERE note OPERATOR(pg_catalog.!~~) 'a%'")?;
  assert!(has_binary(&not_like, BinaryOp::Like));
  assert!(has_not(&not_like));

  let regex = bind("SELECT id FROM t WHERE note OPERATOR(pg_catalog.!~) '^a'")?;
  assert!(has_binary(&regex, BinaryOp::RegexMatch));
  assert!(has_not(&regex));
  Ok(())
}

#[test]
fn array_constructor_reports_concrete_element_type() -> Result<(), Error> {
  for (sql, want) in [
    ("SELECT ARRAY[1, 2, 3]", SqlType::Int4Array),
    ("SELECT ARRAY[1::int8, 2::int8]", SqlType::Int8Array),
    ("SELECT ARRAY['a', 'b']", SqlType::TextArray),
    ("SELECT ARRAY[true, false]", SqlType::BoolArray),
    ("SELECT ARRAY[1.5, 2.5]", SqlType::NumericArray),
  ] {
    let plan = bind(sql)?;
    let out = plan.output_li().first().expect("one output column");
    assert_eq!(out.sql_type, want, "{sql}");
  }
  Ok(())
}

#[test]
fn current_schemas_subscript_is_usable_as_text() -> Result<(), Error> {
  let replaced = bind("SELECT replace((current_schemas(true))[1], 'pg_temp_', 'x')")?;
  assert_eq!(replaced.output_li().len(), 1);
  assert_eq!(replaced.output_li()[0].sql_type, SqlType::Text);

  let compared = bind("SELECT (current_schemas(true))[1] = 'public'")?;
  assert_eq!(compared.output_li().len(), 1);
  assert_eq!(compared.output_li()[0].sql_type, SqlType::Bool);
  assert!(has_binary(&compared, BinaryOp::Eq));
  Ok(())
}

#[test]
fn gv6_121_sys_func_arity_and_named_args_enforced() -> Result<(), Error> {
  for bad_sql in [
    "SELECT pg_is_other_temp_schema()",
    "SELECT pg_is_other_temp_schema(1, 2)",
    "SELECT pg_get_expr('x')",
  ] {
    assert!(
      matches!(bind(bad_sql), Err(Error::UndefinedFunction { .. })),
      "expected UndefinedFunction for `{bad_sql}`"
    );
  }
  let valid_temp = bind("SELECT pg_is_other_temp_schema(16384::oid)")?;
  assert_eq!(valid_temp.output_li()[0].sql_type, SqlType::Bool);
  let priv_named = bind("SELECT has_any_column_privilege(table => 't', privilege => 'SELECT')")?;
  assert_eq!(priv_named.output_li()[0].sql_type, SqlType::Bool);
  let schemas = bind("SELECT current_schemas(true)")?;
  assert_eq!(schemas.output_li()[0].sql_type, SqlType::NameArray);
  Ok(())
}

#[test]
fn gv6_119_cte_search_and_cycle_return_unsupported() {
  for sql in [
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 2) SEARCH DEPTH FIRST BY n SET ord SELECT * FROM r",
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 2) CYCLE n SET is_cyc TO '1' DEFAULT '0' USING path SELECT * FROM r",
  ] {
    assert!(
      matches!(bind(sql), Err(Error::Unsupported(_))),
      "expected 0A000 Unsupported for `{sql}`"
    );
  }
}

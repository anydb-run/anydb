//! Regression tests for homogeneous pure-constant `IN (...)` plan-cache folding.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, RoleId, parse_array_text};
use anydb_plan::{PlanCache, PlanId, PlanIr, PlanKey, PlanScope, normalize_sql, normalize_sql_key};
use anydb_spi_type::{EngineId, SqlType};

fn test_scope() -> PlanScope {
  PlanScope::new(
    EngineId::PG,
    1,
    OrgId::new(1),
    DatabaseId::new(2),
    RoleId::new(3),
    false,
  )
  .with_path("public")
  .with_time_zone("UTC")
}

#[test]
fn in_list_different_lengths_merge_to_single_plan_cache_key() {
  let q1 = normalize_sql_key("SELECT id FROM t WHERE id IN (1)");
  let q2 = normalize_sql_key("SELECT id FROM t WHERE id IN (1, 2)");
  let q4 = normalize_sql_key("SELECT id FROM t WHERE id IN (1, 2, 3, 4)");

  assert_eq!(q1.text, "SELECT id FROM t WHERE id = ANY($1)");
  assert_eq!(q2.text, q1.text);
  assert_eq!(q4.text, q1.text);
  assert_eq!(q1.param_type_li, vec![SqlType::Int8Array]);
  assert_eq!(q2.param_type_li, q1.param_type_li);
  assert_eq!(q4.param_type_li, q1.param_type_li);
  assert_eq!(q1.param_text_li, vec!["{1}"]);
  assert_eq!(q2.param_text_li, vec!["{1,2}"]);
  assert_eq!(q4.param_text_li, vec!["{1,2,3,4}"]);

  let mut cache = PlanCache::new(8).expect("PlanCache::new");
  let plan = Rc::new(PlanIr::new().with_root(PlanId(1)));
  let key1 = PlanKey::new(test_scope(), q1.param_type_li.clone(), &q1.text);
  let key2 = PlanKey::new(test_scope(), q2.param_type_li.clone(), &q2.text);
  let key4 = PlanKey::new(test_scope(), q4.param_type_li.clone(), &q4.text);

  cache.insert(key1, Rc::clone(&plan));
  assert!(Rc::ptr_eq(&cache.get(&key2).expect("len-2 hit"), &plan));
  assert!(Rc::ptr_eq(&cache.get(&key4).expect("len-4 hit"), &plan));
  assert_eq!(cache.len(), 1);

  let n1 = normalize_sql_key("SELECT id FROM t WHERE id NOT IN (1)");
  let n3 = normalize_sql_key("SELECT id FROM t WHERE id NOT IN (10, 20, 30)");
  assert_eq!(n1.text, "SELECT id FROM t WHERE id <> ALL($1)");
  assert_eq!(n3.text, n1.text);
  assert_eq!(n1.param_type_li, vec![SqlType::Int8Array]);
  assert_eq!(n3.param_type_li, vec![SqlType::Int8Array]);
  assert_eq!(n1.param_text_li, vec!["{1}"]);
  assert_eq!(n3.param_text_li, vec!["{10,20,30}"]);
}

#[test]
fn in_list_preserves_parameter_order_and_clause_protections() {
  let a = normalize_sql_key(
    "SELECT id FROM t WHERE tenant = 'acme' AND id IN (10, -20, +30) AND score > 5 AND code IN ('x', 'y') AND active = true ORDER BY 1 LIMIT 5",
  );
  let b = normalize_sql_key(
    "SELECT id FROM t WHERE tenant = 'beta' AND id IN (1) AND score > 99 AND code IN ('p', 'q', 'r', 's') AND active = true ORDER BY 1 LIMIT 5",
  );

  assert_eq!(
    a.text,
    "SELECT id FROM t WHERE tenant = $1 AND id = ANY($2) AND score > $3 AND code = ANY($4) AND active = true ORDER BY 1 LIMIT 5"
  );
  assert_eq!(b.text, a.text);
  assert_eq!(
    a.param_type_li,
    vec![
      SqlType::Text,
      SqlType::Int8Array,
      SqlType::Int8,
      SqlType::TextArray,
    ]
  );
  assert_eq!(b.param_type_li, a.param_type_li);
  assert_eq!(a.param_text_li, vec!["acme", "{10,-20,30}", "5", "{x,y}"]);
  assert_eq!(b.param_text_li, vec!["beta", "{1}", "99", "{p,q,r,s}"]);
}

#[test]
fn in_list_string_quoting_and_float_lists_round_trip() {
  let str_sql = normalize_sql_key(
    r#"SELECT * FROM t WHERE s IN ('', 'NULL', 'null', 'a,b', 'c"d', 'e\f', '{x}', ' lead ', E'a\nb')"#,
  );
  assert_eq!(str_sql.text, "SELECT * FROM t WHERE s = ANY($1)");
  assert_eq!(str_sql.param_type_li, vec![SqlType::TextArray]);
  let parsed = parse_array_text(&str_sql.param_text_li[0]).expect("valid array text");
  assert_eq!(
    parsed
      .item_li
      .iter()
      .map(|item| item.as_ref().map(|s| s.as_str()))
      .collect::<Vec<_>>(),
    vec![
      Some(""),
      Some("NULL"),
      Some("null"),
      Some("a,b"),
      Some("c\"d"),
      Some("e\\f"),
      Some("{x}"),
      Some(" lead "),
      Some("a\nb"),
    ]
  );

  let flt = normalize_sql_key("SELECT * FROM t WHERE p IN (1.5, -2.25, +3.5)");
  assert_eq!(flt.text, "SELECT * FROM t WHERE p = ANY($1)");
  assert_eq!(flt.param_type_li, vec![SqlType::Float8Array]);
  assert_eq!(flt.param_text_li, vec!["{1.5,-2.25,3.5}"]);

  // Preserve exact scientific literal spelling so downstream execution can
  // detect f64 overflow/underflow (`1e500` / `1e-500`) and fall back safely.
  let extreme_flt = normalize_sql_key("SELECT * FROM t WHERE p IN (1e500, 1e-500)");
  assert_eq!(extreme_flt.text, "SELECT * FROM t WHERE p = ANY($1)");
  assert_eq!(extreme_flt.param_type_li, vec![SqlType::Float8Array]);
  assert_eq!(extreme_flt.param_text_li, vec!["{1e500,1e-500}"]);
}

#[test]
fn in_list_lhs_variants_and_comments_fold_safely() {
  let cases = [
    (
      "SELECT * FROM t WHERE t.id IN (1, 2)",
      "SELECT * FROM t WHERE t.id = ANY($1)",
      SqlType::Int8Array,
      "{1,2}",
    ),
    (
      "SELECT * FROM t WHERE (a + b) IN (1, 2)",
      "SELECT * FROM t WHERE (a + b) = ANY($1)",
      SqlType::Int8Array,
      "{1,2}",
    ),
    (
      "SELECT * FROM t WHERE id::int4 IN (1, 2)",
      "SELECT * FROM t WHERE id::int4 = ANY($1)",
      SqlType::Int8Array,
      "{1,2}",
    ),
    (
      "SELECT * FROM t WHERE name::varchar(10) IN ('a', 'b')",
      "SELECT * FROM t WHERE name::varchar(10) = ANY($1)",
      SqlType::TextArray,
      "{a,b}",
    ),
    (
      "SELECT * FROM t WHERE payload->>'k' IN ('x', 'y')",
      "SELECT * FROM t WHERE payload->>$1 = ANY($2)",
      SqlType::TextArray,
      "{x,y}",
    ),
    (
      "SELECT * FROM t WHERE NOT id IN (1, 2)",
      "SELECT * FROM t WHERE NOT id = ANY($1)",
      SqlType::Int8Array,
      "{1,2}",
    ),
    (
      "SELECT * FROM t WHERE id /*c*/ IN (1, /*d*/ 2)",
      "SELECT * FROM t WHERE id /*c*/ = ANY($1)",
      SqlType::Int8Array,
      "{1,2}",
    ),
  ];
  for (sql, expected_text, expected_ty, expected_arr) in cases {
    let norm = normalize_sql_key(sql);
    assert_eq!(norm.text, expected_text, "sql: {sql}");
    assert_eq!(norm.param_type_li.last().copied(), Some(expected_ty));
    assert_eq!(
      norm.param_text_li.last().map(String::as_str),
      Some(expected_arr)
    );
  }
}

#[test]
fn in_list_negative_boundaries_do_not_fold() {
  let no_fold_cases = [
    "SELECT * FROM t WHERE id IN (NULL)",
    "SELECT * FROM t WHERE id IN (1, NULL)",
    "SELECT * FROM t WHERE name IN ('a', NULL)",
    "SELECT * FROM t WHERE id NOT IN (NULL)",
    "SELECT * FROM t WHERE id IN ()",
    "SELECT * FROM t WHERE id IN (1, '2')",
    "SELECT * FROM t WHERE id IN ('a', 1)",
    "SELECT * FROM t WHERE id IN (1, 2.5)",
    "SELECT * FROM t WHERE flag IN (true, false)",
    "SELECT * FROM t WHERE id IN (true, 1)",
    "SELECT * FROM t WHERE id IN (col1, col2)",
    "SELECT * FROM t WHERE id IN (1, col1)",
    "SELECT * FROM t WHERE id IN (f(1), f(2))",
    "SELECT * FROM t WHERE id IN (1 + 2, 3)",
    "SELECT * FROM t WHERE id IN ((1), (2))",
    "SELECT * FROM t WHERE id IN (SELECT id FROM other)",
    "SELECT * FROM t WHERE id IN (1, (SELECT 2))",
    "SELECT * FROM t WHERE id IN (1::int8, 2::int8)",
    "SELECT * FROM t WHERE id IN (1, 2::int8)",
    "SELECT * FROM t WHERE name IN ('a'::varchar, 'b'::varchar)",
    "SELECT * FROM t WHERE id IN (CAST(1 AS BIGINT), CAST(2 AS BIGINT))",
    "SELECT * FROM t WHERE d IN (DATE '2025-01-01', DATE '2025-01-02')",
    "SELECT * FROM t WHERE (a, b) IN ((1, 2), (3, 4))",
    "SELECT * FROM t WHERE bits IN (B'101', B'010')",
    "SELECT * FROM t WHERE bits IN (X'ff', X'00')",
    "SELECT * FROM t WHERE s IN ($$a$$, $$b$$)",
    "SELECT * FROM t WHERE id IN (0x10, 0x20)",
    "SELECT * FROM t WHERE id IN (1_000, 2_000)",
    "SELECT * FROM t WHERE s IN (N'a', N'b')",
    "SELECT * FROM t WHERE a = b IN (1, 2)",
    "SELECT t.in(1, 2)",
    "SELECT in(1, 2)",
    "SELECT * FROM t WHERE id IN (1, )",
    "SELECT * FROM t WHERE flag = CASE WHEN x = 1 THEN 1 ELSE 2 END IN (1, 2)",
    "SELECT * FROM t WHERE flag BETWEEN false AND 2 IN (1, 2)",
    "SELECT * FROM t WHERE flag BETWEEN CASE WHEN x = 1 THEN false ELSE true END AND 2 IN (1, 2)",
  ];
  for sql in no_fold_cases {
    let norm = normalize_sql_key(sql);
    assert!(
      !norm.text.contains("ANY(") && !norm.text.contains("ALL("),
      "unexpected fold for `{sql}` -> `{}`",
      norm.text
    );
  }

  // `CASE` without an outer comparison prefix and `BETWEEN ... AND` followed by
  // a boolean `AND` restore normal expression folding afterwards.
  let case_standalone =
    normalize_sql_key("SELECT * FROM t WHERE CASE WHEN x IN (1, 2) THEN 1 ELSE 2 END IN (1, 2)");
  assert_eq!(
    case_standalone.text,
    "SELECT * FROM t WHERE CASE WHEN x = ANY($1) THEN $2 ELSE $3 END = ANY($4)"
  );
  assert_eq!(
    case_standalone.param_type_li,
    vec![
      SqlType::Int8Array,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8Array,
    ]
  );

  let between_then_and =
    normalize_sql_key("SELECT * FROM t WHERE x BETWEEN 1 AND 5 AND y IN (1, 2)");
  assert_eq!(
    between_then_and.text,
    "SELECT * FROM t WHERE x BETWEEN $1 AND $2 AND y = ANY($3)"
  );
  assert_eq!(
    between_then_and.param_type_li,
    vec![SqlType::Int8, SqlType::Int8, SqlType::Int8Array]
  );
  assert_eq!(between_then_and.param_text_li, vec!["1", "5", "{1,2}"]);

  // Outer subquery stays unfolded while inner constant IN-list folds safely.
  let nested =
    normalize_sql_key("SELECT * FROM t WHERE id IN (SELECT user_id FROM o WHERE kind IN (1, 2))");
  assert_eq!(
    nested.text,
    "SELECT * FROM t WHERE id IN (SELECT user_id FROM o WHERE kind = ANY($1))"
  );
  assert_eq!(nested.param_type_li, vec![SqlType::Int8Array]);
  assert_eq!(nested.param_text_li, vec!["{1,2}"]);

  // Existing `$n` placeholders leave the SQL untouched even when `IN` precedes them.
  let prepared = "SELECT * FROM t WHERE id IN (1, 2) AND x = $1";
  let prepared_norm = normalize_sql_key(prepared);
  assert_eq!(prepared_norm.text, prepared);
  assert!(prepared_norm.param_type_li.is_empty());
  assert!(prepared_norm.param_text_li.is_empty());

  // `normalize_sql` keeps `IN (...)` numeric lists untouched.
  let plain = normalize_sql("SELECT * FROM t WHERE id IN (1, 2) AND name = 'alice'");
  assert_eq!(
    plain.text,
    "SELECT * FROM t WHERE id IN (1, 2) AND name = $1"
  );
  assert_eq!(plain.param_type_li, vec![SqlType::Text]);
}

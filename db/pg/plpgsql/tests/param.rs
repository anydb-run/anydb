//! Parameter, return-mode and set-returning integration tests.

mod support;

use anydb_base::OwnedDatum;
use anydb_plpgsql::{CallCfg, invoke};
use support::{MockHost, compile, outcome};

fn int(value: i32) -> OwnedDatum {
  OwnedDatum::Int4(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

#[test]
fn default_argument_is_evaluated_when_omitted() {
  let func = compile(
    r#"
    CREATE FUNCTION scaled(a int, b int DEFAULT 10) RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      RETURN a * b;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[int(3)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(30)));
  let result = invoke(&func, &mut host, &[int(3), int(4)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(12)));
}

#[test]
fn out_and_inout_param_form_result_row() {
  let func = compile(
    r#"
    CREATE FUNCTION split(IN a int, OUT doubled int, INOUT tripled int) LANGUAGE plpgsql AS $$
    BEGIN
      doubled := a * 2;
      tripled := tripled * 3;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[int(4), int(5)], CallCfg::nested()).expect("runs");
  assert_eq!(result.row_li, vec![vec![int(8), int(15)]]);
  assert_eq!(result.col_li, vec!["doubled", "tripled"]);
}

#[test]
fn variadic_argument_is_an_array_parameter() {
  let func = compile(
    r#"
    CREATE FUNCTION add_pair(VARIADIC value_li int[]) RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      RETURN value_li[1] + value_li[2];
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[int(7), int(8)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(15)));

  let result = invoke(&func, &mut host, &[int(7)], CallCfg::nested()).expect("null element");
  assert_eq!(result.scalar, Some(OwnedDatum::Null));
}

#[test]
fn setof_scalar_return_next() {
  let func = compile(
    r#"
    CREATE FUNCTION counter(n int) RETURNS SETOF int LANGUAGE plpgsql AS $$
    DECLARE i int;
    BEGIN
      FOR i IN 1..n LOOP
        RETURN NEXT i;
      END LOOP;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[int(3)], CallCfg::nested()).expect("runs");
  assert_eq!(
    result.row_li,
    vec![vec![int(1)], vec![int(2)], vec![int(3)]]
  );
}

#[test]
fn table_return_with_return_next_and_return_query() {
  let func = compile(
    r#"
    CREATE FUNCTION table_fn() RETURNS TABLE (x int, label text) LANGUAGE plpgsql AS $$
    BEGIN
      x := 10;
      label := 'first';
      RETURN NEXT;
      RETURN QUERY SELECT 20, 'second';
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(
    &["x", "label"],
    vec![vec![int(20), text("second")]],
  ));
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(
    result.row_li,
    vec![vec![int(10), text("first")], vec![int(20), text("second")]]
  );
  assert_eq!(result.col_li, vec!["x", "label"]);
  assert_eq!(host.sql_li(), vec!["SELECT 20 , 'second'"]);
}

#[test]
fn return_query_execute_uses_param() {
  let func = compile(
    r#"
    CREATE FUNCTION dynamic_set(n int) RETURNS SETOF int LANGUAGE plpgsql AS $$
    BEGIN
      RETURN QUERY EXECUTE 'SELECT v FROM t WHERE v > $1' USING n;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["v"], vec![vec![int(10)], vec![int(11)]]));
  let result = invoke(&func, &mut host, &[int(9)], CallCfg::nested()).expect("runs");
  assert_eq!(result.row_li, vec![vec![int(10)], vec![int(11)]]);
  assert_eq!(host.sql_li(), vec!["SELECT v FROM t WHERE v > $1"]);
  assert_eq!(host.last_param_li(), vec![int(9)]);
}

#[test]
fn setof_record_with_out_param_returns_next() {
  let func = compile(
    r#"
    CREATE FUNCTION pair(OUT a int, OUT b int) RETURNS SETOF record LANGUAGE plpgsql AS $$
    BEGIN
      a := 1;
      b := 2;
      RETURN NEXT;
      a := 3;
      b := 4;
      RETURN NEXT;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(
    result.row_li,
    vec![vec![int(1), int(2)], vec![int(3), int(4)]]
  );
  assert_eq!(result.col_li, vec!["a", "b"]);
}

#[test]
fn out_param_falls_through_to_the_result_row() {
  let func = compile(
    r#"
    CREATE FUNCTION out_scalar(OUT value int) RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      value := 7;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("falls through");
  assert_eq!(result.scalar, Some(int(7)));
}

#[test]
fn strict_function_skips_body_on_null() {
  let func = compile(
    r#"
    CREATE FUNCTION only_nonnull(a int) RETURNS int LANGUAGE plpgsql STRICT AS $$
    BEGIN
      RAISE NOTICE 'body ran';
      RETURN a;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[OwnedDatum::Null], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(OwnedDatum::Null));
  assert!(host.notice_li.is_empty());
}

#[test]
fn function_aliases_a_positional_parameter() {
  let func = compile(
    r#"
    CREATE FUNCTION aliased(a int) RETURNS int LANGUAGE plpgsql AS $$
    DECLARE b ALIAS FOR $1;
    BEGIN
      RETURN b + 1;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[int(41)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(42)));
}

#[test]
fn strict_fn_applies_after_default() {
  let func = compile(
    r#"
    CREATE FUNCTION strict_default(a int DEFAULT NULL) RETURNS int LANGUAGE plpgsql STRICT AS $$
    BEGIN
      RAISE NOTICE 'body ran';
      RETURN a;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(OwnedDatum::Null));
  assert!(host.notice_li.is_empty());
}

#[test]
fn positional_param_numbering_skips_out_arg() {
  let func = compile(
    r#"
    CREATE FUNCTION out_first(OUT captured int, IN value int) LANGUAGE plpgsql AS $$
    BEGIN
      captured := $1;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[int(5)], CallCfg::nested()).expect("runs");
  assert_eq!(result.row_li, vec![vec![int(5)]]);
}

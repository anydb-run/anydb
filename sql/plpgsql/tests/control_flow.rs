//! Control-flow, loop and case integration tests.

mod support;

use anydb_base::OwnedDatum;
use anydb_plpgsql::{CallCfg, invoke};
use support::{MockHost, compile, outcome};

fn int(value: i32) -> OwnedDatum {
  OwnedDatum::Int4(value)
}

#[test]
fn integer_for_loop_and_if() {
  let func = compile(
    r#"
    CREATE FUNCTION sum_even(n int) RETURNS int LANGUAGE plpgsql AS $$
    DECLARE
      total int := 0;
      i int;
    BEGIN
      FOR i IN 1..n LOOP
        IF i % 2 = 0 THEN
          total := total + i;
        ELSE
          total := total + 1;
        END IF;
      END LOOP;
      RETURN total;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[int(5)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(9)));
}

#[test]
fn labeled_loop_exit_continue_and_case() {
  let func = compile(
    r#"
    CREATE FUNCTION case_loop() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE
      i int := 0;
      total int := 0;
    BEGIN
      <<outer>> LOOP
        i := i + 1;
        CONTINUE WHEN i = 2;
        EXIT WHEN i > 4;
        CASE i WHEN 3 THEN total := total + 10;
        ELSE total := total + 1;
        END CASE;
      END LOOP outer;
      RETURN total;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(12)));
}

#[test]
fn while_loop_and_reverse_range() {
  let func = compile(
    r#"
    CREATE FUNCTION reverse_sum(n int) RETURNS int LANGUAGE plpgsql AS $$
    DECLARE
      i int;
      total int := 0;
      guard int := 0;
    BEGIN
      FOR i IN REVERSE 1..n LOOP
        total := total * 10 + i;
      END LOOP;
      WHILE guard < 2 LOOP
        guard := guard + 1;
        total := total + 1;
      END LOOP;
      RETURN total;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[int(3)], CallCfg::nested()).expect("runs");
  // 3,2,1 => 321, then two while iterations.
  assert_eq!(result.scalar, Some(int(323)));
}

#[test]
fn nested_block_scope_shadows_outer() {
  let func = compile(
    r#"
    CREATE FUNCTION shadow() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE
      value int := 1;
    BEGIN
      DECLARE
        value int := 10;
      BEGIN
        value := value + 5;
      END;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(1)));
}

#[test]
fn for_record_in_select() {
  let func = compile(
    r#"
    CREATE FUNCTION total_amount() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE
      rec record;
      total int := 0;
    BEGIN
      FOR rec IN SELECT id, amount FROM ledger LOOP
        total := total + rec.amount;
      END LOOP;
      RETURN total;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(
    &["id", "amount"],
    vec![vec![int(1), int(10)], vec![int(2), int(20)]],
  ));
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(30)));
  assert_eq!(host.sql_li(), vec!["SELECT id , amount FROM ledger"]);
  assert_eq!(host.prepare_cnt, 1);
}

#[test]
fn numeric_for_with_step_and_by_zero_error() {
  let func = compile(
    r#"
    CREATE FUNCTION stepped(n int) RETURNS int LANGUAGE plpgsql AS $$
    DECLARE
      i int;
      total int := 0;
    BEGIN
      FOR i IN 1..n BY 2 LOOP
        total := total + i;
      END LOOP;
      RETURN total;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[int(6)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(9)));

  let broken = compile(
    r#"
    CREATE FUNCTION zero_step() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE i int;
    BEGIN
      FOR i IN 1..3 BY 0 LOOP
        NULL;
      END LOOP;
      RETURN 0;
    END;
    $$;
    "#,
  );
  let error = invoke(&broken, &mut host, &[], CallCfg::nested()).expect_err("zero step fails");
  assert_eq!(error.sqlstate(), "22012");
}

#[test]
fn elsif_and_searched_case() {
  let func = compile(
    r#"
    CREATE FUNCTION classify(v int) RETURNS text LANGUAGE plpgsql AS $$
    DECLARE label text;
    BEGIN
      IF v < 0 THEN
        label := 'negative';
      ELSIF v = 0 THEN
        label := 'zero';
      ELSE
        label := 'positive';
      END IF;
      CASE
      WHEN v < 0 THEN label := label || '-small';
      WHEN v > 100 THEN label := label || '-large';
      ELSE label := label || '-mid';
      END CASE;
      RETURN label;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[int(7)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(OwnedDatum::Text("positive-mid".into())));
  let result = invoke(&func, &mut host, &[int(0)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(OwnedDatum::Text("zero-mid".into())));
}

#[test]
fn exit_leaves_a_labeled_block() {
  let func = compile(
    r#"
    CREATE FUNCTION block_exit() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE value int := 1;
    BEGIN
      <<guard>> BEGIN
        value := 2;
        EXIT guard;
        value := 3;
      END;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(2)));
}

#[test]
fn exit_from_nested_exception_block_releases_its_frame() {
  let func = compile(
    r#"
    CREATE FUNCTION exit_frame() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      <<lp>> LOOP
        BEGIN
          EXIT lp;
        EXCEPTION WHEN OTHERS THEN
          RETURN 99;
        END;
      END LOOP;
      RAISE EXCEPTION 'frame-leaked';
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("propagates");
  assert_eq!(error.sqlstate(), "P0001");
  assert_eq!(host.depth, 0);
  assert_eq!(host.release_cnt, 1);
  assert_eq!(host.rollback_cnt, 0);
}

#[test]
fn exit_labeled_block_from_nested_exception_block() {
  let func = compile(
    r#"
    CREATE FUNCTION exit_block_frame() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      <<outer>> BEGIN
        BEGIN
          EXIT outer;
        EXCEPTION WHEN OTHERS THEN
          RETURN 99;
        END;
      END;
      RAISE EXCEPTION 'frame-leaked';
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("propagates");
  assert_eq!(error.sqlstate(), "P0001");
  assert_eq!(host.depth, 0);
  assert_eq!(host.release_cnt, 1);
  assert_eq!(host.rollback_cnt, 0);
}

#[test]
fn between_uses_three_valued_logic() {
  let func = compile(
    r#"
    CREATE FUNCTION in_range(v int, hi int) RETURNS bool LANGUAGE plpgsql AS $$
    BEGIN
      RETURN v BETWEEN 0 AND hi;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let lower_false = invoke(
    &func,
    &mut host,
    &[int(-1), OwnedDatum::Null],
    CallCfg::nested(),
  )
  .expect("runs");
  assert_eq!(lower_false.scalar, Some(OwnedDatum::Bool(false)));
  let unknown = invoke(
    &func,
    &mut host,
    &[int(5), OwnedDatum::Null],
    CallCfg::nested(),
  )
  .expect("runs");
  assert_eq!(unknown.scalar, Some(OwnedDatum::Null));
}

#[test]
fn wide_int_compares_exactly() {
  let func = compile(
    r#"
    CREATE FUNCTION same(a int8, b int8) RETURNS bool LANGUAGE plpgsql AS $$
    BEGIN
      RETURN a = b;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(
    &func,
    &mut host,
    &[
      OwnedDatum::Int8(9_007_199_254_740_993),
      OwnedDatum::Int8(9_007_199_254_740_992),
    ],
    CallCfg::nested(),
  )
  .expect("runs");
  assert_eq!(result.scalar, Some(OwnedDatum::Bool(false)));
}

#[test]
fn bool_op_short_circuit() {
  let func = compile(
    r#"
    CREATE FUNCTION guard(x int) RETURNS bool LANGUAGE plpgsql AS $$
    BEGIN
      RETURN x <> 0 AND 10 / x > 2;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let zero = invoke(&func, &mut host, &[int(0)], CallCfg::nested()).expect("no division");
  assert_eq!(zero.scalar, Some(OwnedDatum::Bool(false)));
  let one = invoke(&func, &mut host, &[int(1)], CallCfg::nested()).expect("divides");
  assert_eq!(one.scalar, Some(OwnedDatum::Bool(true)));

  let or_func = compile(
    r#"
    CREATE FUNCTION either(x int) RETURNS bool LANGUAGE plpgsql AS $$
    BEGIN
      RETURN x = 0 OR 10 / x > 2;
    END;
    $$;
    "#,
  );
  let zero = invoke(&or_func, &mut host, &[int(0)], CallCfg::nested()).expect("no division");
  assert_eq!(zero.scalar, Some(OwnedDatum::Bool(true)));
}

#[test]
fn nested_block_resets_local_slot_on_reentry() {
  let func = compile(
    r#"
    CREATE FUNCTION reset_local() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE total int := 0;
    BEGIN
      FOR i IN 1..2 LOOP
        DECLARE x int;
        BEGIN
          IF x IS NOT NULL THEN
            total := total + 1;
          END IF;
          x := 1;
        END;
      END LOOP;
      RETURN total;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(0)));
}

#[test]
fn nested_block_resets_record_slot_on_reentry() {
  let func = compile(
    r#"
    CREATE FUNCTION reset_record() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE total int := 0;
    BEGIN
      FOR i IN 1..2 LOOP
        DECLARE r record;
        BEGIN
          BEGIN
            PERFORM r.missing;
          EXCEPTION WHEN OTHERS THEN
            total := total + 1;
          END;
          SELECT 1 AS n INTO r;
        END;
      END LOOP;
      RETURN total;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new()
    .with_result(outcome(&["n"], vec![vec![int(1)]]))
    .with_result(outcome(&["n"], vec![vec![int(1)]]));
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(2)));
}

#[test]
fn case_accepts_comma_separated_when() {
  let func = compile(
    r#"
    CREATE FUNCTION bucket(v int) RETURNS text LANGUAGE plpgsql AS $$
    DECLARE label text;
    BEGIN
      CASE v
      WHEN 1, 2 THEN label := 'low';
      WHEN 3, 4 THEN label := 'mid';
      ELSE label := 'high';
      END CASE;
      RETURN label;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[int(2)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(OwnedDatum::Text("low".into())));
  let result = invoke(&func, &mut host, &[int(4)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(OwnedDatum::Text("mid".into())));
}

#[test]
fn negative_for_step_is_rejected_before_reverse() {
  let func = compile(
    r#"
    CREATE FUNCTION down() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE i int;
    BEGIN
      FOR i IN 3..1 BY -1 LOOP
        NULL;
      END LOOP;
      RETURN 0;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("negative step fails");
  assert_eq!(error.sqlstate(), "22012");
}

#[test]
fn like_honours_the_default_escape() {
  let func = compile(
    r#"
    CREATE FUNCTION literal_percent(v text) RETURNS bool LANGUAGE plpgsql AS $$
    BEGIN
      RETURN v LIKE 'a\%b';
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let hit = invoke(
    &func,
    &mut host,
    &[OwnedDatum::Text("a%b".into())],
    CallCfg::nested(),
  )
  .expect("runs");
  assert_eq!(hit.scalar, Some(OwnedDatum::Bool(true)));
  let miss = invoke(
    &func,
    &mut host,
    &[OwnedDatum::Text("axb".into())],
    CallCfg::nested(),
  )
  .expect("runs");
  assert_eq!(miss.scalar, Some(OwnedDatum::Bool(false)));
}

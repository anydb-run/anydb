//! `EXCEPTION`, savepoint and stacked-diagnostics integration tests.

mod support;

use anydb_base::OwnedDatum;
use anydb_plpgsql::{CallCfg, NoticeLevel, invoke};
use support::{MockHost, compile, outcome};

fn int(value: i32) -> OwnedDatum {
  OwnedDatum::Int4(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

#[test]
fn catches_and_restores_transaction_usable_state() {
  let func = compile(
    r#"
    CREATE FUNCTION guarded() RETURNS text LANGUAGE plpgsql AS $$
    DECLARE
      value text := 'before';
      code text;
      message text;
      detail text;
      hint text;
      total int := 0;
    BEGIN
      BEGIN
        value := 'inside';
        RAISE EXCEPTION 'boom %', 7 USING DETAIL = 'the detail', HINT = 'the hint';
      EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS
          code = RETURNED_SQLSTATE,
          message = MESSAGE_TEXT,
          detail = PG_EXCEPTION_DETAIL,
          hint = PG_EXCEPTION_HINT;
        value := value || ':' || message;
      END;
      PERFORM count(*) FROM ledger;
      total := total + 1;
      RETURN value || ':' || code || ':' || detail || ':' || hint || ':' || total;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["count"], vec![vec![int(3)]]));
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("handler catches");
  assert_eq!(
    result.scalar,
    Some(text("inside:boom 7:P0001:the detail:the hint:1"))
  );
  assert_eq!(host.push_cnt, 1);
  assert_eq!(host.rollback_cnt, 1);
  assert_eq!(host.release_cnt, 0);
  assert_eq!(host.depth, 0);
  assert_eq!(host.max_depth, 1);
  // The statement after the handler still runs against a usable transaction.
  assert_eq!(host.sql_li(), vec!["SELECT count ( * ) FROM ledger"]);
}

#[test]
fn normal_block_releases_savepoint() {
  let func = compile(
    r#"
    CREATE FUNCTION clean() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE value int := 1;
    BEGIN
      BEGIN
        value := value + 1;
      EXCEPTION WHEN OTHERS THEN
        value := 100;
      END;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(2)));
  assert_eq!(host.push_cnt, 1);
  assert_eq!(host.release_cnt, 1);
  assert_eq!(host.rollback_cnt, 0);
  assert_eq!(host.depth, 0);
}

#[test]
fn nested_handler_rethrow_reaches_outer_handler() {
  let func = compile(
    r#"
    CREATE FUNCTION nested() RETURNS text LANGUAGE plpgsql AS $$
    DECLARE
      value text := 'start';
      message text;
    BEGIN
      BEGIN
        BEGIN
          RAISE EXCEPTION 'inner';
        EXCEPTION WHEN OTHERS THEN
          RAISE;
        END;
        value := 'unreachable';
      EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS message = MESSAGE_TEXT;
        value := value || ':' || message;
      END;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("outer catches");
  assert_eq!(result.scalar, Some(text("start:inner")));
  assert_eq!(host.push_cnt, 2);
  assert_eq!(host.rollback_cnt, 2);
  assert_eq!(host.release_cnt, 0);
  assert_eq!(host.depth, 0);
}

#[test]
fn unhandled_exception_rolls_back_and_propagates() {
  let func = compile(
    r#"
    CREATE FUNCTION fail() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      BEGIN
        RAISE EXCEPTION 'no handler' USING ERRCODE = '22012';
      EXCEPTION WHEN division_by_zero THEN
        RAISE;
      END;
      RETURN 1;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("propagates");
  assert_eq!(error.sqlstate(), "22012");
  assert_eq!(host.push_cnt, 1);
  assert_eq!(host.rollback_cnt, 1);
  assert_eq!(host.depth, 0);
}

#[test]
fn condition_sqlstate_and_others_matching() {
  let func = compile(
    r#"
    CREATE FUNCTION matching() RETURNS text LANGUAGE plpgsql AS $$
    DECLARE result text := '';
    BEGIN
      BEGIN
        RAISE EXCEPTION USING ERRCODE = '22012', MESSAGE = 'dividing';
      EXCEPTION WHEN division_by_zero THEN
        result := 'division';
      END;
      BEGIN
        RAISE EXCEPTION USING ERRCODE = '23505', MESSAGE = 'duplicate';
      EXCEPTION WHEN unique_violation OR OTHERS THEN
        result := result || ':other';
      END;
      RETURN result;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(text("division:other")));
}

#[test]
fn notice_output() {
  let func = compile(
    r#"
    CREATE FUNCTION notices() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      RAISE NOTICE 'hello %', 5;
      RAISE WARNING USING MESSAGE = 'careful', HINT = 'look';
      RETURN 9;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(int(9)));
  assert_eq!(host.notice_li.len(), 2);
  assert_eq!(
    host.notice_li[0],
    (NoticeLevel::Notice, "hello 5".to_owned())
  );
  assert_eq!(host.notice_li[1].0, NoticeLevel::Warning);
  assert_eq!(host.notice_li[1].1, "careful");
}

#[test]
fn select_into_strict_no_row_and_too_many_row() {
  let one = compile(
    r#"
    CREATE FUNCTION strict_one() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE value int;
    BEGIN
      SELECT v INTO STRICT value FROM t;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["v"], Vec::new()));
  let error = invoke(&one, &mut host, &[], CallCfg::nested()).expect_err("no rows");
  assert_eq!(error.sqlstate(), "P0002");

  let many = compile(
    r#"
    CREATE FUNCTION strict_many() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE value int;
    BEGIN
      SELECT v INTO STRICT value FROM t;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new().with_result(outcome(&["v"], vec![vec![int(1)], vec![int(2)]]));
  let error = invoke(&many, &mut host, &[], CallCfg::nested()).expect_err("too many");
  assert_eq!(error.sqlstate(), "P0003");
}

#[test]
fn case_without_else_raises_case_not_found() {
  let func = compile(
    r#"
    CREATE FUNCTION missing_case(v int) RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      CASE v
      WHEN 1 THEN RETURN 10;
      END CASE;
      RETURN 0;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[int(7)], CallCfg::nested()).expect_err("case fails");
  assert_eq!(error.sqlstate(), "20000");
}

#[test]
fn stacked_context_is_populated() {
  let func = compile(
    r#"
    CREATE FUNCTION contextual() RETURNS text LANGUAGE plpgsql AS $$
    DECLARE context text;
    BEGIN
      BEGIN
        RAISE EXCEPTION 'with context';
      EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS context = PG_EXCEPTION_CONTEXT;
      END;
      IF context IS NULL THEN
        RETURN 'missing';
      END IF;
      RETURN context;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  match result.scalar {
    Some(OwnedDatum::Text(value)) => assert!(value.as_str().contains("PL/pgSQL function")),
    other => panic!("unexpected result: {other:?}"),
  }
}

#[test]
fn scalar_function_without_return_is_an_error() {
  let func = compile(
    r#"
    CREATE FUNCTION no_return(flag bool) RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      IF flag THEN
        RETURN 1;
      END IF;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error = invoke(
    &func,
    &mut host,
    &[OwnedDatum::Bool(false)],
    CallCfg::nested(),
  )
  .expect_err("falls through");
  assert_eq!(error.sqlstate(), "2F005");
}

#[test]
fn declaration_initializer_is_inside_the_block_savepoint() {
  let func = compile(
    r#"
    CREATE FUNCTION default_guard() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      DECLARE bad int := 1 / 0;
      BEGIN
        NULL;
      EXCEPTION WHEN division_by_zero THEN
        RETURN 1;
      END;
      RETURN 0;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result =
    invoke(&func, &mut host, &[], CallCfg::nested()).expect("handler catches initializer");
  assert_eq!(result.scalar, Some(int(1)));
  assert_eq!(host.depth, 0);
}

#[test]
fn stacked_diagnostics_restore_after_nested_handler() {
  let func = compile(
    r#"
    CREATE FUNCTION nested_diag() RETURNS text LANGUAGE plpgsql AS $$
    DECLARE inner_msg text; outer_msg text;
    BEGIN
      BEGIN
        RAISE EXCEPTION 'outer-error';
      EXCEPTION WHEN OTHERS THEN
        BEGIN
          RAISE EXCEPTION 'inner-error';
        EXCEPTION WHEN OTHERS THEN
          GET STACKED DIAGNOSTICS inner_msg = MESSAGE_TEXT;
        END;
        GET STACKED DIAGNOSTICS outer_msg = MESSAGE_TEXT;
      END;
      RETURN outer_msg || ':' || inner_msg;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(text("outer-error:inner-error")));
}

#[test]
fn stacked_diagnostics_outside_a_handler_is_an_error() {
  let func = compile(
    r#"
    CREATE FUNCTION stray_diag() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE message text;
    BEGIN
      GET STACKED DIAGNOSTICS message = MESSAGE_TEXT;
      RETURN 0;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("no handler");
  assert_eq!(error.sqlstate(), "0Z002");
}

#[test]
fn exit_leaves_a_labeled_block_from_its_handler() {
  let func = compile(
    r#"
    CREATE FUNCTION handler_exit() RETURNS int LANGUAGE plpgsql AS $$
    DECLARE value int := 0;
    BEGIN
      <<guard>> BEGIN
        RAISE EXCEPTION 'boom';
      EXCEPTION WHEN OTHERS THEN
        value := 1;
        EXIT guard;
        value := 2;
      END;
      RETURN value;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("exits handler");
  assert_eq!(result.scalar, Some(int(1)));
  assert_eq!(host.depth, 0);
  assert_eq!(host.rollback_cnt, 1);
  assert_eq!(host.release_cnt, 0);
}

#[test]
fn bare_raise_outside_a_handler_is_an_error() {
  let func = compile(
    r#"
    CREATE FUNCTION stray_raise() RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
      RAISE;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("no exception");
  assert_eq!(error.sqlstate(), "P0001");
}

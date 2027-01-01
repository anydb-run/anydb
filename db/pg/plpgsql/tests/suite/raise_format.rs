//! Regression tests for `RAISE` format placeholder escaping and arity checks.

use anydb_base::OwnedDatum;
use anydb_pg_plpgsql::{CallCfg, NoticeLevel};

use crate::support::{MockHost, compile, invoke};

fn int(value: i32) -> OwnedDatum {
  OwnedDatum::Int4(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

#[test]
fn raise_percent_escaping_renders_literal_percent() {
  let func = compile(
    r#"
    CREATE FUNCTION percent_escape(x int) RETURNS text LANGUAGE plpgsql AS $$
    DECLARE msg text;
    BEGIN
      RAISE NOTICE 'progress 100%% for %', x;
      BEGIN
        RAISE EXCEPTION '50%% of % is %%', 10;
      EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
      END;
      RETURN msg;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[int(7)], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(text("50% of 10 is %")));
  assert_eq!(
    host.notice_li,
    vec![(NoticeLevel::Notice, String::from("progress 100% for 7"))]
  );
}

#[test]
fn runtime_raise_format_placeholder_mismatch_fails_closed() {
  struct Case {
    name: &'static str,
    sql: &'static str,
    args: Vec<OwnedDatum>,
    sqlstate: &'static str,
  }

  let cases = [
    Case {
      name: "dynamic_exception_too_few_args",
      sql: r#"
      CREATE FUNCTION dyn_few(fmt text, arg int) RETURNS int LANGUAGE plpgsql AS $$
      BEGIN
        RAISE EXCEPTION fmt, arg;
      END;
      $$;
      "#,
      args: vec![text("a % and %"), int(1)],
      sqlstate: "42601",
    },
    Case {
      name: "dynamic_exception_too_many_args",
      sql: r#"
      CREATE FUNCTION dyn_many(fmt text, arg int) RETURNS int LANGUAGE plpgsql AS $$
      BEGIN
        RAISE EXCEPTION fmt, arg;
      END;
      $$;
      "#,
      args: vec![text("100%% done"), int(1)],
      sqlstate: "42601",
    },
    Case {
      name: "dynamic_notice_too_few_args",
      sql: r#"
      CREATE FUNCTION dyn_notice_few(fmt text, arg int) RETURNS int LANGUAGE plpgsql AS $$
      BEGIN
        RAISE NOTICE fmt, arg;
        RETURN 0;
      END;
      $$;
      "#,
      args: vec![text("a % and %"), int(1)],
      sqlstate: "42601",
    },
    Case {
      name: "dynamic_notice_too_many_args",
      sql: r#"
      CREATE FUNCTION dyn_notice_many(fmt text, arg int) RETURNS int LANGUAGE plpgsql AS $$
      BEGIN
        RAISE NOTICE fmt, arg;
        RETURN 0;
      END;
      $$;
      "#,
      args: vec![text("100%% done"), int(1)],
      sqlstate: "42601",
    },
  ];

  for case in cases {
    let func = compile(case.sql);
    let mut host = MockHost::new();
    let error = invoke(&func, &mut host, &case.args, CallCfg::nested()).expect_err(case.name);
    assert_eq!(error.sqlstate(), case.sqlstate, "{}", case.name);
  }
}

#[test]
fn runtime_raise_format_escaped_percent_and_null_succeed() {
  let func = compile(
    r#"
    CREATE FUNCTION dyn_ok(fmt text, a int, b text) RETURNS text LANGUAGE plpgsql AS $$
    DECLARE msg text;
    BEGIN
      BEGIN
        RAISE EXCEPTION fmt, a, b;
      EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
      END;
      RETURN msg;
    END;
    $$;
    "#,
  );
  let mut host = MockHost::new();
  let result = invoke(
    &func,
    &mut host,
    &[text("100%% -> % / %"), int(42), OwnedDatum::Null],
    CallCfg::nested(),
  )
  .expect("runs");
  assert_eq!(result.scalar, Some(text("100% -> 42 / <NULL>")));
}

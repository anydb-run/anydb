//! Compiler diagnostics and anonymous `DO` blocks.

mod support;

use anydb_base::OwnedDatum;
use anydb_plpgsql::{CallCfg, compile_create, compile_do_block, invoke, invoke_do};
use support::MockHost;

#[test]
fn unknown_variable_is_a_compile_error() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN missing := 1; RETURN 1; END; $$;",
  )
  .expect_err("unknown variable");
  assert_eq!(error.sqlstate(), "42703");
}

#[test]
fn duplicate_declaration_is_rejected() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE a int; a int; BEGIN RETURN 1; END; $$;",
  )
  .expect_err("duplicate");
  assert_eq!(error.sqlstate(), "42701");
}

#[test]
fn non_plpgsql_language_is_rejected() {
  let error = compile_create("CREATE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1; $$;")
    .expect_err("sql language");
  assert_eq!(error.sqlstate(), "0A000");
}

#[test]
fn malformed_body_is_rejected() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN IF THEN END IF; END; $$;",
  )
  .expect_err("syntax");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn missing_end_is_rejected() {
  let error =
    compile_create("CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; $$;")
      .expect_err("missing end");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn unknown_exception_condition_is_rejected() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN NULL; EXCEPTION WHEN no_such_condition THEN NULL; END; $$;",
  )
  .expect_err("unknown condition");
  assert_eq!(error.sqlstate(), "42704");
}

#[test]
fn invalid_raise_sqlstate_length_is_rejected() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RAISE SQLSTATE '123'; END; $$;",
  )
  .expect_err("short sqlstate");
  assert_eq!(error.sqlstate(), "22023");
}

#[test]
fn return_next_requires_a_set_function() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN NEXT 1; END; $$;",
  )
  .expect_err("not a set function");
  assert_eq!(error.sqlstate(), "42804");
}

#[test]
fn explicit_cursor_is_not_supported() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE c CURSOR FOR SELECT 1; BEGIN RETURN 1; END; $$;",
  )
  .expect_err("cursor");
  assert_eq!(error.sqlstate(), "0A000");
}

#[test]
fn anonymous_do_block_runs() {
  let func = compile_do_block("DO $$ DECLARE value int := 0; BEGIN value := value + 1; END $$;")
    .expect("compiles");
  let mut host = MockHost::new();
  let result = invoke_do(&func, &mut host).expect("runs");
  assert!(result.scalar.is_none());
  assert!(result.row_li.is_empty());
}

#[test]
fn create_or_replace_is_accepted() {
  let func = compile_create(
    "CREATE OR REPLACE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END; $$;",
  )
  .expect("compiles");
  let mut host = MockHost::new();
  let result = invoke(&func, &mut host, &[], CallCfg::nested()).expect("runs");
  assert_eq!(result.scalar, Some(OwnedDatum::Int4(1)));
}

#[test]
fn constant_requires_an_initial_value() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE k CONSTANT int; BEGIN RETURN 0; END; $$;",
  )
  .expect_err("constant without default");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn assignment_to_a_constant_is_rejected() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE k CONSTANT int := 1; BEGIN k := 2; RETURN k; END; $$;",
  )
  .expect_err("constant assignment");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn field_assignment_to_a_constant_record_is_rejected() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE r CONSTANT record := NULL; BEGIN r.x := 1; RETURN 1; END; $$;",
  )
  .expect_err("constant field assignment");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn assigning_null_to_a_not_null_variable_is_rejected() {
  let func = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE k int NOT NULL := 1; BEGIN k := NULL; RETURN 0; END; $$;",
  )
  .expect("compiles");
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("null assignment");
  assert_eq!(error.sqlstate(), "22004");
}

#[test]
fn not_null_declaration_without_default_is_rejected() {
  let func = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE k int NOT NULL; BEGIN RETURN 0; END; $$;",
  )
  .expect("compiles");
  let mut host = MockHost::new();
  let error = invoke(&func, &mut host, &[], CallCfg::nested()).expect_err("implicit null");
  assert_eq!(error.sqlstate(), "22004");
}

#[test]
fn stacked_diagnostics_rejects_row_count() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE n int; BEGIN NULL; EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS n = ROW_COUNT; END; $$;",
  )
  .expect_err("stacked row_count");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn current_diagnostics_rejects_exception_item() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE m text; BEGIN GET CURRENT DIAGNOSTICS m = MESSAGE_TEXT; RETURN 0; END; $$;",
  )
  .expect_err("current exception item");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn end_if_rejects_trailing_token() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN IF true THEN NULL; END IF foo; RETURN 0; END; $$;",
  )
  .expect_err("trailing token after END IF");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn end_label_must_match_the_block_label() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN <<a>> BEGIN NULL; END b; RETURN 1; END; $$;",
  )
  .expect_err("block label mismatch");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn end_label_must_match_the_loop_label() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN <<lp>> LOOP NULL; END LOOP wrong; RETURN 1; END; $$;",
  )
  .expect_err("loop label mismatch");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn nested_block_requires_a_semicolon() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN BEGIN NULL; END RETURN 1; END; $$;",
  )
  .expect_err("missing semicolon after nested block");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn end_if_cannot_close_a_block() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN NULL; END IF; $$;",
  )
  .expect_err("END IF closes block");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn trailing_token_after_create_is_rejected() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END; $$; garbage",
  )
  .expect_err("trailing create token");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn trailing_token_after_do_is_rejected() {
  let error = compile_do_block("DO $$ BEGIN NULL; END $$; garbage").expect_err("trailing do token");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn into_target_list_rejects_trailing_token() {
  let error = compile_create(
    "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE a int; BEGIN SELECT v INTO a b FROM t; RETURN a; END; $$;",
  )
  .expect_err("trailing INTO token");
  assert_eq!(error.sqlstate(), "42601");
}

#[test]
fn quoted_do_language_with_subquery_condition_compiles() {
  let sql = "DO\n$body$\nBEGIN\n  IF (SELECT to_regclass('public.river_migration') IS NOT NULL) THEN\n    DROP TABLE public.river_migration_old;\n  END IF;\nEND;\n$body$\nLANGUAGE 'plpgsql';";
  compile_do_block(sql).expect("quoted DO language");
}

#[test]
fn migration_do_block_compiles() {
  let sql = r"DO
$body$
BEGIN
    IF (SELECT to_regclass('public.river_migration') IS NOT NULL) THEN
        ALTER TABLE public.river_migration
            RENAME TO river_migration_old;

        CREATE TABLE public.river_migration(
            line TEXT NOT NULL,
            version bigint NOT NULL,
            PRIMARY KEY (line, version)
        );

        INSERT INTO public.river_migration
            (created_at, line, version)
        SELECT created_at, 'main', version
        FROM public.river_migration_old;

        DROP TABLE public.river_migration_old;
    END IF;
END;
$body$
LANGUAGE 'plpgsql';";
  compile_do_block(sql).expect("migration DO block");
}

#[test]
fn assignment_to_a_staged_constant_is_rejected() {
  let error = compile_create(
    "CREATE FUNCTION f(x text) RETURNS text LANGUAGE plpgsql AS $$ DECLARE k CONSTANT text := upper(x); BEGIN k := 'y'; RETURN k; END; $$;",
  )
  .expect_err("staged constant assignment");
  assert_eq!(error.sqlstate(), "42601");
}

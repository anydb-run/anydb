use anydb_oracle_plsql::{Error, MAX_INPUT_BYTES, compile_block, run_block};
use anydb_sql_vm::CallCfg;

use crate::support::{MockHost, block_on, text};

#[test]
fn oversized_source_is_rejected() {
  let src = "A".repeat(MAX_INPUT_BYTES + 1);
  let error = compile_block(&src).expect_err("oversized source is rejected");
  assert!(matches!(error, Error::Limit { .. }));
}

#[test]
fn oversized_token_stream_is_rejected() {
  let mut src = String::from("BEGIN ");
  for _ in 0..70_000 {
    src.push_str("NULL; ");
  }
  src.push_str("END;");
  let error = compile_block(&src).expect_err("token limit is enforced");
  assert!(matches!(error, Error::Limit { .. }));
}

#[test]
fn nesting_depth_is_bounded() {
  let mut src = String::from("DECLARE x NUMBER := 0; BEGIN ");
  for _ in 0..120 {
    src.push_str("IF TRUE THEN ");
  }
  src.push_str("x := 1; ");
  for _ in 0..120 {
    src.push_str("END IF; ");
  }
  src.push_str("END;");
  let error = compile_block(&src).expect_err("depth limit is enforced");
  assert!(matches!(error, Error::DepthLimit));
}

#[test]
fn unterminated_forms_are_rejected_without_panicking() {
  assert!(matches!(
    compile_block("BEGIN NULL; x := 'abc; END;"),
    Err(Error::Parse { .. })
  ));
  assert!(matches!(
    compile_block("BEGIN /* unterminated"),
    Err(Error::Parse { .. })
  ));
  assert!(matches!(
    compile_block("BEGIN x := 1 @ 2; END;"),
    Err(Error::Parse { .. })
  ));
}

#[test]
fn unicode_identifiers_and_doubled_quotes() {
  let compiled = compile_block(
    "DECLARE 变量 NUMBER := 1; s VARCHAR2(10);
     BEGIN
       变量 := 2;
       s := 'it''s';
     END;",
  )
  .expect("unicode identifiers compile");
  let mut host = MockHost::new();
  let outcome =
    block_on(run_block(&compiled, &mut host, CallCfg::default())).expect("block executes");
  assert_eq!(text(outcome.value("变量").expect("captured")), "2");
  assert_eq!(text(outcome.value("S").expect("captured")), "it's");
}

#[test]
fn comments_are_ignored() {
  let compiled = compile_block(
    "DECLARE x NUMBER := 1; -- line comment
     BEGIN
       /* block comment */ x := x + 1;
     END;",
  )
  .expect("comments compile");
  let mut host = MockHost::new();
  let outcome =
    block_on(run_block(&compiled, &mut host, CallCfg::default())).expect("block executes");
  assert_eq!(text(outcome.value("X").expect("captured")), "2");
}

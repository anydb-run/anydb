use anydb_trigger::{EngineError, is_anydb_invoke_fn, is_anydb_invoke_parts, parse_invoke_path};
use hipstr::LocalHipStr;

#[test]
fn invoke_name_and_path_validation() {
  assert!(is_anydb_invoke_fn("anydb.invoke"));
  assert!(is_anydb_invoke_fn("ANYDB.INVOKE"));
  assert!(!is_anydb_invoke_fn("public.invoke"));
  assert!(is_anydb_invoke_parts(Some("anydb"), "invoke"));
  assert!(!is_anydb_invoke_parts(None, "invoke"));

  let ok = parse_invoke_path(&[LocalHipStr::from("'/ops/cert/dispatch'")]).unwrap();
  assert_eq!(ok, "/ops/cert/dispatch");

  let esc = parse_invoke_path(&[LocalHipStr::from("'/ops/a''b'")]).unwrap();
  assert_eq!(esc, "/ops/a'b");

  assert!(matches!(
    parse_invoke_path(&[]),
    Err(EngineError::InvalidInvokePath(
      "anydb.invoke() requires exactly one path string argument"
    ))
  ));
  assert!(matches!(
    parse_invoke_path(&[LocalHipStr::from("'ops/no_slash'")]),
    Err(EngineError::InvalidInvokePath(
      "anydb.invoke() path must start with '/'"
    ))
  ));
  assert!(matches!(
    parse_invoke_path(&[LocalHipStr::from("'/'")]),
    Err(EngineError::InvalidInvokePath(
      "anydb.invoke() path must not be root '/' alone"
    ))
  ));
  assert!(matches!(
    parse_invoke_path(&[LocalHipStr::from("'/ops/../secret'")]),
    Err(EngineError::InvalidInvokePath(
      "anydb.invoke() path must not contain '.' or '..' segments"
    ))
  ));
  assert!(matches!(
    parse_invoke_path(&[LocalHipStr::from("'/ops/./x'")]),
    Err(EngineError::InvalidInvokePath(
      "anydb.invoke() path must not contain '.' or '..' segments"
    ))
  ));
  assert!(matches!(
    parse_invoke_path(&[LocalHipStr::from("'/ops\\bad'")]),
    Err(EngineError::InvalidInvokePath(
      "anydb.invoke() path contains illegal control or backslash character"
    ))
  ));
}

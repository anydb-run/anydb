use anydb_trigger::{
  is_anydb_invoke_fn, is_anydb_invoke_parts, parse_invoke_path,
};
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

  assert!(parse_invoke_path(&[]).is_err());
  assert!(parse_invoke_path(&[LocalHipStr::from("'ops/no_slash'")]).is_err());
  assert!(parse_invoke_path(&[LocalHipStr::from("'/'")]).is_err());
  assert!(parse_invoke_path(&[LocalHipStr::from("'/ops/../secret'")]).is_err());
  assert!(parse_invoke_path(&[LocalHipStr::from("'/ops/./x'")]).is_err());
  assert!(parse_invoke_path(&[LocalHipStr::from("'/ops\\bad'")]).is_err());
}

use anydb_trigger::{
  InvokeOutboxEntry, invoke_outbox_key, is_anydb_invoke_fn, is_anydb_invoke_parts,
  parse_invoke_path, split_invoke_target,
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
  assert_eq!(
    split_invoke_target(&ok),
    (String::from("ops/cert/dispatch"), String::from("/"))
  );

  let esc = parse_invoke_path(&[LocalHipStr::from("'/ops/a''b'")]).unwrap();
  assert_eq!(esc, "/ops/a'b");

  assert!(parse_invoke_path(&[]).is_err());
  assert!(parse_invoke_path(&[LocalHipStr::from("'ops/no_slash'")]).is_err());
  assert!(parse_invoke_path(&[LocalHipStr::from("'/'")]).is_err());
  assert!(parse_invoke_path(&[LocalHipStr::from("'/ops/../secret'")]).is_err());
  assert!(parse_invoke_path(&[LocalHipStr::from("'/ops/./x'")]).is_err());
  assert!(parse_invoke_path(&[LocalHipStr::from("'/ops\\bad'")]).is_err());
}

#[test]
fn invoke_outbox_encoding_matches_wire_layout() {
  let entry = InvokeOutboxEntry {
    event_id: 42,
    tenant_id: 7,
    source_path: String::from("pg/cert/cert"),
    event_kind: String::from("insert"),
    ts_ms: 1_700_000_000_000,
    target_module: String::from("ops/cert/dispatch"),
    target_sub_path: String::from("/"),
    payload: b"{\"id\":1,\"domain\":\"a.com\"}".to_vec(),
    next_attempt_ms: 1_700_000_000_000,
    max_retry: 5,
    base_backoff_ms: 1_000,
  };
  let key = invoke_outbox_key(entry.next_attempt_ms, entry.event_id);
  assert_eq!(
    key,
    b"trg/outbox/00000001700000000000/00000000000000000042"
  );
  let json = String::from_utf8(entry.encode_json()).unwrap();
  assert!(json.contains("\"event_id\":42"), "{json}");
  assert!(json.contains("\"source_kind\":0"), "{json}");
  assert!(json.contains("\"source_path\":\"pg/cert/cert\""), "{json}");
  assert!(
    json.contains("\"mod_name\":\"ops/cert/dispatch\""),
    "{json}"
  );
  assert!(json.contains("\"tenant_id\":7"), "{json}");
}

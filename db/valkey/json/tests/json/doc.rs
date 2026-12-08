use anydb_base::KeyspaceId;
use anydb_valkey_json::{JsonStore, parse_document};
use anydb_valkey_store::ValkeyKeyspace;

#[test]
fn parses_document_into_jsonb() {
  let doc = parse_document(r#"{"a":[1,2,3]}"#).unwrap();
  assert_eq!(doc.to_json_string(), r#"{"a":[1,2,3]}"#);
}

#[test]
fn rejects_malformed_json() {
  assert!(parse_document("{").is_err());
  assert!(parse_document("not json").is_err());
}

#[test]
fn store_binds_keyspace_and_parses() {
  let keyspace = ValkeyKeyspace::new(KeyspaceId::new(8).unwrap(), "valkey");
  let store = JsonStore::new(keyspace.clone());
  assert_eq!(store.keyspace().codec().id(), keyspace.codec().id());
  assert!(store.parse(r#"{"a":1}"#).is_ok());
}

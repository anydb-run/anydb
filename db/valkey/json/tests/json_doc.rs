use anydb_base::{DatabaseId, KeyspaceId, TenantId};
use anydb_valkey_json::{JsonStore, canonical_text, parse_document};
use anydb_valkey_store::{SubTag, ValkeyKeyspace, sub_key};

#[test]
fn canonicalizes_whitespace_and_key_order() {
  let raw = canonical_text(" { \"b\" : 2, \"a\" : 1 } ").unwrap();
  assert!(!raw.contains(' '));
  assert!(raw.contains("\"a\":1"));
  assert!(raw.contains("\"b\":2"));
}

#[test]
fn parses_document_into_jsonb() {
  let doc = parse_document("{\"a\":[1,2,3]}").unwrap();
  assert!(!doc.as_bytes().is_empty());
}

#[test]
fn rejects_malformed_json() {
  assert!(parse_document("{").is_err());
  assert!(canonical_text("not json").is_err());
}

#[test]
fn path_key_uses_versioned_sub_key_layout() {
  let keyspace = ValkeyKeyspace::new(KeyspaceId::new(8).unwrap(), "valkey");
  let store = JsonStore::new(keyspace.clone());
  let key = store.path_key(TenantId::new(1), DatabaseId::new(2), 4, b"$.a");
  let logical = sub_key(
    TenantId::new(1),
    DatabaseId::new(2),
    4,
    SubTag::Data,
    b"$.a",
  );
  assert_eq!(key, keyspace.pack(&logical));
  assert!(store.parse("{\"a\":1}").is_ok());
}

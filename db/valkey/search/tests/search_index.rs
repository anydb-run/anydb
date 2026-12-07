use anydb_base::{DatabaseId, IndexId, KeyspaceId, TenantId};
use anydb_fts_core::TsConfig;
use anydb_valkey_search::{SearchCfg, SearchStore, document_vector, parse_query};
use anydb_valkey_store::{SubTag, ValkeyKeyspace, sub_key};

fn cfg() -> SearchCfg {
  SearchCfg {
    phys_table_id: 2048,
    index_id: IndexId::new(7),
    scope_id: None,
    tokenizer: TsConfig::Simple,
  }
}

#[test]
fn tokenizes_documents_with_the_shared_kernel() {
  let vector = document_vector("Hello Rust World", cfg());
  assert!(vector.contains("hello"));
  assert!(vector.contains("rust"));
  assert!(!vector.lexeme_li().is_empty());
}

#[test]
fn parses_search_queries() {
  let query = parse_query("hello world", cfg()).unwrap();
  assert!(!query.to_string().is_empty());
}

#[test]
fn projects_gin_configuration() {
  let gin = cfg().gin_config();
  assert_eq!(gin.phys_table_id, 2048);
  assert_eq!(gin.index_id, IndexId::new(7));
  assert_eq!(gin.tokenizer, TsConfig::Simple);
}

#[test]
fn document_key_uses_versioned_sub_key_layout() {
  let keyspace = ValkeyKeyspace::new(KeyspaceId::new(3).unwrap(), "valkey");
  let store = SearchStore::new(keyspace.clone(), cfg());
  let key = store.document_key(TenantId::new(1), DatabaseId::new(2), 5, 9);
  let logical = sub_key(
    TenantId::new(1),
    DatabaseId::new(2),
    5,
    SubTag::Index,
    &9_u64.to_be_bytes(),
  );
  assert_eq!(key, keyspace.pack(&logical));
  assert!(!store.key_space().unwrap().prefix().is_empty());
  assert!(store.chunk_range().is_ok());
}

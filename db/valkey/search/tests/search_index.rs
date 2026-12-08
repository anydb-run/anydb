mod common;

use anydb_base::{DatabaseId, IndexId, KeyspaceId, TenantId};
use anydb_fts::{GinKeySpace, ShardedGin};
use anydb_fts_core::TsConfig;
use anydb_valkey_search::{RowScope, SearchCfg, ValkeySearchKey, document_vector, parse_query};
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
  let operator = ShardedGin::new(gin).unwrap();
  assert!(!operator.key().prefix().is_empty());
}

#[test]
fn document_key_uses_versioned_sub_key_layout() {
  let keyspace = ValkeyKeyspace::new(KeyspaceId::new(3).unwrap(), "valkey");
  let key = ValkeySearchKey::new(
    keyspace.clone(),
    RowScope::new(TenantId::new(1), DatabaseId::new(2), 5),
  );
  let doc_key = key.doc_key(9, 17);
  let versioned = sub_key(TenantId::new(1), DatabaseId::new(2), 5, SubTag::Index, &[]);
  assert!(doc_key.starts_with(&versioned));
  assert!(key.record_key("idx").starts_with(&key.record_prefix()));
  assert_eq!(key.pack(&doc_key), keyspace.pack(&doc_key));
  let space = GinKeySpace::new(cfg().gin_config()).unwrap();
  assert!(!space.prefix().is_empty());
}

use anydb_valkey_store::{
  LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE, ValkeyMeta, ValkeyType,
};

#[test]
fn external_row_ownership_is_one_shared_truth() {
  // Lists own rows only when they left the inline metadata row.
  let mut list = ValkeyMeta::new(ValkeyType::List, 7);
  list.encoding = LIST_ENC_INLINE;
  assert!(!list.owns_external_rows());
  list.encoding = LIST_ENC_CHUNKED;
  assert!(list.owns_external_rows());
  list.encoding = LIST_ENC_AUTOID;
  assert!(list.owns_external_rows());

  // Streams always keep state in external rows.
  assert!(ValkeyMeta::new(ValkeyType::Stream, 7).owns_external_rows());

  // Strings own chunk rows only once they exceed the inline budget.
  let mut string = ValkeyMeta::new(ValkeyType::String, 7);
  assert!(!string.owns_external_rows());
  string.encoding = 1;
  assert!(string.owns_external_rows());

  // Inline hash, set and sorted-set rows stay in the metadata row.
  for kind in [ValkeyType::Hash, ValkeyType::Set, ValkeyType::ZSet] {
    assert!(!ValkeyMeta::new(kind, 7).owns_external_rows());
  }
}

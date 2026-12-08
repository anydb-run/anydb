use anydb_valkey_store::{
  LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE, ValkeyMeta, ValkeyType, decode_meta,
  encode_meta,
};

#[test]
fn fixed_header_matches_the_big_endian_wire_layout() {
  let meta = ValkeyMeta {
    kind: ValkeyType::ZSet,
    version: 0x0102_0304_0506_0708,
    expire_at_ms: 0x1112_1314_1516_1718,
    encoding: 0x83,
    len_mode: 1,
    exact_len: -1,
    ext_header: Vec::new(),
  };
  let want = [
    &[ValkeyType::ZSet.tag()][..],
    &0x0102_0304_0506_0708_u64.to_be_bytes(),
    &0x1112_1314_1516_1718_u64.to_be_bytes(),
    &[0x83, 1],
    &(-1_i64).to_be_bytes(),
  ]
  .concat();
  assert_eq!(encode_meta(&meta).expect("meta encodes"), want);
  assert_eq!(decode_meta(&want).expect("meta decodes"), meta);
}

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

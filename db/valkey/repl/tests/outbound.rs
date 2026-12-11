use anydb_base::{DatabaseId, EngineKind, TenantId, Tso};
use anydb_engine_spi::{CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation};
use anydb_frame::Frame;
use anydb_valkey_proto::{RespDecoder, RespFrame, RespVersion};
use anydb_valkey_queue::encode_chunk;
use anydb_valkey_repl::{Error, OutboundCfg, ValkeyCdcEncoder, source_tag};
use anydb_valkey_store::{
  Error as StoreError, STRING_ENC_INT64, SubTag, ValkeyMeta, ValkeyType, chunk_key, encode_meta,
  hash_field_key, meta_key, set_data_key, sub_key, zset_data_key,
};

fn tenant() -> TenantId {
  TenantId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn encoder() -> ValkeyCdcEncoder {
  ValkeyCdcEncoder::new(OutboundCfg::new(tenant(), db(), RespVersion::Resp2))
}

/// Encodes one framed list chunk with a zero start offset.
fn list_chunk(item_li: &[&[u8]]) -> Vec<u8> {
  let mut body = Vec::new();
  body.push(0);
  body.extend_from_slice(&(item_li.len() as u32).to_be_bytes());
  for item in item_li {
    body.extend_from_slice(&(item.len() as u32).to_be_bytes());
    body.extend_from_slice(item);
  }
  Frame::pack_adaptive(&body).unwrap()
}

type FieldPair<'a> = (&'a [u8], &'a [u8]);
type FieldDeadline<'a> = (&'a [u8], &'a [u8], u64);

fn string_meta(version: u64, value: &[u8], expire_at_ms: u64) -> Vec<u8> {
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::String,
    version,
    expire_at_ms,
    encoding: 0,
    len_mode: 0,
    exact_len: value.len() as i64,
    ext_header: value.to_vec(),
  })
  .unwrap()
}

fn external_meta(kind: ValkeyType, version: u64) -> Vec<u8> {
  encode_meta(&ValkeyMeta {
    kind,
    version,
    expire_at_ms: 0,
    encoding: 1,
    len_mode: 0,
    exact_len: 0,
    ext_header: vec![0],
  })
  .unwrap()
}

fn inline_hash_meta(version: u64, expire_at_ms: u64, field_li: &[FieldPair<'_>]) -> Vec<u8> {
  let mut ext_header = Vec::new();
  ext_header.extend_from_slice(&(field_li.len() as u16).to_be_bytes());
  for (field, value) in field_li {
    ext_header.extend_from_slice(&0_u64.to_be_bytes());
    ext_header.extend_from_slice(&(field.len() as u16).to_be_bytes());
    ext_header.extend_from_slice(field);
    ext_header.extend_from_slice(&(value.len() as u16).to_be_bytes());
    ext_header.extend_from_slice(value);
  }
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::Hash,
    version,
    expire_at_ms,
    encoding: 0,
    len_mode: 0,
    exact_len: field_li.len() as i64,
    ext_header,
  })
  .unwrap()
}

fn inline_hash_ttl_meta(version: u64, field_li: &[FieldDeadline<'_>]) -> Vec<u8> {
  let mut ext_header = Vec::new();
  ext_header.extend_from_slice(&(field_li.len() as u16).to_be_bytes());
  for (field, value, expire_at_ms) in field_li {
    ext_header.extend_from_slice(&expire_at_ms.to_be_bytes());
    ext_header.extend_from_slice(&(field.len() as u16).to_be_bytes());
    ext_header.extend_from_slice(field);
    ext_header.extend_from_slice(&(value.len() as u16).to_be_bytes());
    ext_header.extend_from_slice(value);
  }
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::Hash,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: field_li.len() as i64,
    ext_header,
  })
  .unwrap()
}

fn inline_list_meta(version: u64, item_li: &[&[u8]]) -> Vec<u8> {
  let mut ext_header = Vec::new();
  ext_header.extend_from_slice(&(item_li.len() as u32).to_be_bytes());
  for item in item_li {
    ext_header.extend_from_slice(&(item.len() as u32).to_be_bytes());
    ext_header.extend_from_slice(item);
  }
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::List,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: item_li.len() as i64,
    ext_header,
  })
  .unwrap()
}

fn inline_body_meta(kind: ValkeyType, version: u64, ext_header: Vec<u8>) -> Vec<u8> {
  encode_meta(&ValkeyMeta {
    kind,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: 0,
    ext_header,
  })
  .unwrap()
}

fn inline_set_meta(version: u64, member_li: &[&[u8]]) -> Vec<u8> {
  let mut ext_header = Vec::new();
  ext_header.extend_from_slice(&(member_li.len() as u16).to_be_bytes());
  for member in member_li {
    ext_header.extend_from_slice(&(member.len() as u16).to_be_bytes());
    ext_header.extend_from_slice(member);
  }
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::Set,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: member_li.len() as i64,
    ext_header,
  })
  .unwrap()
}

fn inline_zset_meta(version: u64, item_li: &[(&[u8], f64)]) -> Vec<u8> {
  let mut ext_header = Vec::new();
  ext_header.extend_from_slice(&(item_li.len() as u32).to_be_bytes());
  for (member, score) in item_li {
    ext_header.extend_from_slice(&(member.len() as u32).to_be_bytes());
    ext_header.extend_from_slice(member);
    // Scores use the little-endian layout shared with the store's `D` rows.
    ext_header.extend_from_slice(&score.to_bits().to_le_bytes());
  }
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::ZSet,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: item_li.len() as i64,
    ext_header,
  })
  .unwrap()
}

fn put<'a>(key: &'a [u8], value: &'a [u8]) -> LogicalMutation<'a> {
  LogicalMutation {
    op: ChangeOp::Put,
    key,
    value: Some(value),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Local,
  }
}

fn put_with_old<'a>(key: &'a [u8], value: &'a [u8], old_value: &'a [u8]) -> LogicalMutation<'a> {
  LogicalMutation {
    op: ChangeOp::Put,
    key,
    value: Some(value),
    old_value: Some(old_value),
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Local,
  }
}

fn delete<'a>(key: &'a [u8]) -> LogicalMutation<'a> {
  LogicalMutation {
    op: ChangeOp::Delete,
    key,
    value: None,
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Local,
  }
}

fn batch<'a>(engine: EngineKind, mutation_li: &'a [LogicalMutation<'a>]) -> LogicalBatch<'a> {
  LogicalBatch {
    engine,
    resolved_ts: Tso::new(9),
    mutation_li,
  }
}

fn decode_command_li(raw: &[u8]) -> Vec<Vec<Vec<u8>>> {
  let mut decoder = RespDecoder::new(raw);
  let mut out = Vec::new();
  while let Some(frame) = decoder.next_frame().unwrap() {
    let RespFrame::Array(Some(element_li)) = frame else {
      panic!("every command must be a RESP array");
    };
    let mut arg_li = Vec::with_capacity(element_li.len());
    for element in element_li {
      let RespFrame::Bulk(Some(arg)) = element else {
        panic!("every command argument must be a bulk string");
      };
      arg_li.push(arg.to_vec());
    }
    out.push(arg_li);
  }
  out
}

fn cmd(arg_li: &[&[u8]]) -> Vec<Vec<u8>> {
  arg_li.iter().map(|arg| arg.to_vec()).collect()
}

#[test]
fn filters_foreign_scope_and_emits_select_once() {
  let mut encoder = encoder();
  let owner_key = meta_key(tenant(), db(), b"user:1");
  let foreign_key = meta_key(TenantId::new(9), db(), b"user:1");
  let system_key = b"SYS_VALKEY_GC\x00\x00\x00\x00\x00\x00\x00\x01";
  let owner_value = string_meta(5, b"hello", 0);
  let foreign_value = string_meta(5, b"foreign", 0);
  let mutation_li = [
    put(&foreign_key, &foreign_value),
    put(system_key, &foreign_value),
    put(&owner_key, &owner_value),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(frame.mutation_cnt, 2);
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"user:1"]),
      cmd(&[b"SET", b"user:1", b"hello"]),
    ]
  );
  assert_eq!(encoder.offset(), frame.bytes.len() as u64);
  assert!(encoder.is_selected());

  let next_key = meta_key(tenant(), db(), b"user:2");
  let next_value = string_meta(6, b"world", 0);
  let mutation_li = [put(&next_key, &next_value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"DEL", b"user:2"]),
      cmd(&[b"SET", b"user:2", b"world"]),
    ]
  );
}

#[test]
fn orders_inline_hash_and_key_expiry_after_del() {
  let mut encoder = encoder();
  let key = meta_key(tenant(), db(), b"hash");
  let value = inline_hash_meta(7, 123, &[(b"f1", b"v1"), (b"f2", b"v2")]);
  let mutation_li = [put(&key, &value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"hash"]),
      cmd(&[b"HSET", b"hash", b"f1", b"v1", b"f2", b"v2"]),
      cmd(&[b"PEXPIREAT", b"hash", b"123"]),
    ]
  );
}

#[test]
fn resolves_external_rows_through_metadata() {
  let mut encoder = encoder();
  let meta = meta_key(tenant(), db(), b"user:h");
  let meta_value = external_meta(ValkeyType::Hash, 42);
  let field_one = hash_field_key(tenant(), db(), 42, b"f1");
  let field_two = hash_field_key(tenant(), db(), 42, b"f2");
  let field_three = hash_field_key(tenant(), db(), 42, b"f3");
  let mut value_one = 0_u64.to_be_bytes().to_vec();
  value_one.extend_from_slice(b"v1");
  let mut value_two = 999_u64.to_be_bytes().to_vec();
  value_two.extend_from_slice(b"v2");
  let mutation_li = [
    put(&meta, &meta_value),
    put(&field_one, &value_one),
    put(&field_two, &value_two),
    delete(&field_three),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"user:h"]),
      cmd(&[b"HSET", b"user:h", b"f1", b"v1"]),
      cmd(&[b"HSET", b"user:h", b"f2", b"v2"]),
      cmd(&[b"HPEXPIREAT", b"user:h", b"999", b"FIELDS", b"1", b"f2"]),
      cmd(&[b"HDEL", b"user:h", b"f3"]),
    ]
  );
}

#[test]
fn projects_set_zset_list_and_stream_rows() {
  let mut encoder = encoder();
  let set_meta = meta_key(tenant(), db(), b"set");
  let zset_meta = meta_key(tenant(), db(), b"zset");
  let list_meta = meta_key(tenant(), db(), b"list");
  let stream_meta = meta_key(tenant(), db(), b"stream");
  let set_value = external_meta(ValkeyType::Set, 7);
  let zset_value = external_meta(ValkeyType::ZSet, 8);
  let list_value = external_meta(ValkeyType::List, 9);
  let stream_value = external_meta(ValkeyType::Stream, 10);
  let set_member = set_data_key(tenant(), db(), 7, b"m1");
  let zset_member = zset_data_key(tenant(), db(), 8, b"m2");
  let list_row = sub_key(tenant(), db(), 9, SubTag::Data, &0_u32.to_be_bytes());
  let mut entry_id = Vec::with_capacity(16);
  entry_id.extend_from_slice(&1_u64.to_be_bytes());
  entry_id.extend_from_slice(&0_u64.to_be_bytes());
  let stream_row = sub_key(tenant(), db(), 10, SubTag::Data, &entry_id);
  let score = 2.5_f64.to_le_bytes();
  let list_body = list_chunk(&[b"element"]);
  let stream_body = encode_chunk(&[b"field".to_vec(), b"entry".to_vec()]).unwrap();
  let mutation_li = [
    put(&set_meta, &set_value),
    put(&zset_meta, &zset_value),
    put(&list_meta, &list_value),
    put(&stream_meta, &stream_value),
    put(&set_member, b""),
    put(&zset_member, &score),
    put(&list_row, &list_body),
    put(&stream_row, &stream_body),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"set"]),
      cmd(&[b"DEL", b"zset"]),
      cmd(&[b"DEL", b"list"]),
      cmd(&[b"DEL", b"stream"]),
      cmd(&[b"SADD", b"set", b"m1"]),
      cmd(&[b"ZADD", b"zset", b"2.5", b"m2"]),
      cmd(&[b"RPUSH", b"list", b"element"]),
      cmd(&[b"XADD", b"stream", b"1-0", b"field", b"entry"]),
    ]
  );
}

#[test]
fn projects_inline_set_and_zset_bodies() {
  let mut encoder = encoder();
  let set_key = meta_key(tenant(), db(), b"set");
  let set_value = inline_set_meta(11, &[b"a", b"b"]);
  let zset_key = meta_key(tenant(), db(), b"zset");
  let zset_value = inline_zset_meta(12, &[(b"m", 3.5)]);
  let mutation_li = [put(&set_key, &set_value), put(&zset_key, &zset_value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"set"]),
      cmd(&[b"SADD", b"set", b"a", b"b"]),
      cmd(&[b"DEL", b"zset"]),
      cmd(&[b"ZADD", b"zset", b"3.5", b"m"]),
    ]
  );
}

#[test]
fn inline_hash_field_deadlines_are_replicated() {
  let mut encoder = encoder();
  let key = meta_key(tenant(), db(), b"hash");
  let value = inline_hash_ttl_meta(7, &[(b"f1", b"v1", 0), (b"f2", b"v2", 123)]);
  let mutation_li = [put(&key, &value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"hash"]),
      cmd(&[b"HSET", b"hash", b"f1", b"v1", b"f2", b"v2"]),
      cmd(&[b"HPEXPIREAT", b"hash", b"123", b"FIELDS", b"1", b"f2"]),
    ]
  );
}

#[test]
fn projects_inline_list_bodies() {
  let mut encoder = encoder();
  let key = meta_key(tenant(), db(), b"list");
  let value = inline_list_meta(9, &[b"a", b"b"]);
  let mutation_li = [put(&key, &value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"list"]),
      cmd(&[b"RPUSH", b"list", b"a", b"b"]),
    ]
  );
}

#[test]
fn truncated_inline_headers_are_corrupt() {
  for kind in [
    ValkeyType::Hash,
    ValkeyType::List,
    ValkeyType::Set,
    ValkeyType::ZSet,
  ] {
    let mut encoder = encoder();
    let key = meta_key(tenant(), db(), b"broken");
    let value = inline_body_meta(kind, 7, vec![0]);
    let result = encoder.encode_batch(&batch(EngineKind::Valkey, &[put(&key, &value)]));
    let corrupt = match kind {
      ValkeyType::Hash => matches!(result, Err(Error::Store(StoreError::CorruptHash))),
      ValkeyType::List => matches!(result, Err(Error::Corrupt)),
      ValkeyType::Set => matches!(result, Err(Error::Store(StoreError::CorruptSet))),
      ValkeyType::ZSet => matches!(result, Err(Error::Store(StoreError::CorruptZSet))),
      _ => false,
    };
    assert!(corrupt, "kind {kind:?}");
  }
}

#[test]
fn projects_infinite_and_negative_zero_scores() {
  let mut encoder = encoder();
  let key = meta_key(tenant(), db(), b"zset");
  let value = inline_zset_meta(
    12,
    &[
      (b"pos", f64::INFINITY),
      (b"neg", f64::NEG_INFINITY),
      (b"zero", -0.0),
    ],
  );
  let mutation_li = [put(&key, &value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"zset"]),
      cmd(&[
        b"ZADD", b"zset", b"inf", b"pos", b"-inf", b"neg", b"0", b"zero"
      ]),
    ]
  );
}

#[test]
fn projects_external_infinite_scores() {
  let mut encoder = encoder();
  let key = meta_key(tenant(), db(), b"zset");
  let value = external_meta(ValkeyType::ZSet, 8);
  let member = zset_data_key(tenant(), db(), 8, b"m");
  let score = f64::NEG_INFINITY.to_le_bytes();
  let mutation_li = [put(&key, &value), put(&member, &score)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"zset"]),
      cmd(&[b"ZADD", b"zset", b"-inf", b"m"]),
    ]
  );
}

#[test]
fn rejects_nan_scores() {
  let mut encoder = encoder();
  let key = meta_key(tenant(), db(), b"zset");
  let value = inline_zset_meta(12, &[(b"m", f64::NAN)]);
  let result = encoder.encode_batch(&batch(EngineKind::Valkey, &[put(&key, &value)]));
  assert!(matches!(result, Err(Error::Store(StoreError::CorruptZSet))));
}

#[test]
fn metadata_delete_and_foreign_engine_are_handled() {
  let mut encoder = encoder();
  let key = meta_key(tenant(), db(), b"gone");
  let mutation_li = [delete(&key)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"SELECT", b"2"]), cmd(&[b"DEL", b"gone"])]
  );
  assert!(
    encoder
      .encode_batch(&batch(EngineKind::Pg, &mutation_li))
      .unwrap()
      .is_none()
  );
  assert!(
    encoder
      .encode_batch(&batch(EngineKind::Valkey, &[]))
      .unwrap()
      .is_none()
  );
}

#[test]
fn metadata_only_updates_keep_the_external_body() {
  let mut encoder = encoder();
  let key = meta_key(tenant(), db(), b"hash");
  let old = external_meta(ValkeyType::Hash, 42);
  let ttl = encode_meta(&ValkeyMeta {
    kind: ValkeyType::Hash,
    version: 42,
    expire_at_ms: 500,
    encoding: 1,
    len_mode: 0,
    exact_len: 0,
    ext_header: vec![0],
  })
  .unwrap();
  let mutation_li = [put_with_old(&key, &ttl, &old)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"PEXPIREAT", b"hash", b"500"]),
    ],
    "a metadata-only TTL update must not delete the container"
  );
  let clear = external_meta(ValkeyType::Hash, 42);
  let mutation_li = [put_with_old(&key, &clear, &ttl)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"PERSIST", b"hash"])]
  );
}

#[test]
fn superseded_versions_are_forgotten() {
  let mut encoder = encoder();
  let key = meta_key(tenant(), db(), b"hash");
  let version_one = external_meta(ValkeyType::Hash, 41);
  let version_two = external_meta(ValkeyType::Hash, 42);
  let stale_row = hash_field_key(tenant(), db(), 41, b"f");
  let mutation_li = [
    put(&key, &version_one),
    put(&key, &version_two),
    delete(&stale_row),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"hash"]),
      cmd(&[b"DEL", b"hash"]),
    ],
    "a delete of a superseded version must not reach the live key"
  );
}

#[test]
fn an_inline_empty_string_is_replicated_as_set() {
  let mut encoder = encoder();
  let key = meta_key(tenant(), db(), b"empty");
  let value = string_meta(3, b"", 0);
  let mutation_li = [put(&key, &value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"empty"]),
      cmd(&[b"SET", b"empty", b""]),
    ]
  );
}

#[test]
fn replica_origin_rows_are_not_echoed() {
  let mut encoder = encoder();
  let key = meta_key(tenant(), db(), b"user:1");
  let value = string_meta(5, b"hello", 0);
  let mutation = LogicalMutation {
    op: ChangeOp::Put,
    key: &key,
    value: Some(&value),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Replica(source_tag()),
  };
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &[mutation]))
    .unwrap();
  assert!(frame.is_none());
}

fn body_meta(kind: ValkeyType, version: u64, encoding: u8, ext_header: Vec<u8>) -> Vec<u8> {
  encode_meta(&ValkeyMeta {
    kind,
    version,
    expire_at_ms: 0,
    encoding,
    len_mode: 0,
    exact_len: 0,
    ext_header,
  })
  .unwrap()
}

#[test]
fn projects_int64_json_hll_and_bitmap_bodies() {
  let mut encoder = encoder();
  let int_key = meta_key(tenant(), db(), b"counter");
  let int_value = body_meta(
    ValkeyType::String,
    3,
    STRING_ENC_INT64,
    (-42_i64).to_be_bytes().to_vec(),
  );
  let json_key = meta_key(tenant(), db(), b"doc");
  let json_value = body_meta(ValkeyType::Json, 4, 0, b"{\"a\":1}".to_vec());
  let hll_key = meta_key(tenant(), db(), b"hll");
  let hll_value = body_meta(ValkeyType::Hll, 5, 0, b"REGISTERS".to_vec());
  let bitmap_key = meta_key(tenant(), db(), b"bitmap");
  let bitmap_value = string_meta(6, &[0x00, 0xFF, 0x80], 0);
  let mutation_li = [
    put(&int_key, &int_value),
    put(&json_key, &json_value),
    put(&hll_key, &hll_value),
    put(&bitmap_key, &bitmap_value),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"counter"]),
      cmd(&[b"SET", b"counter", b"-42"]),
      cmd(&[b"DEL", b"doc"]),
      cmd(&[b"JSON.SET", b"doc", b"$", b"{\"a\":1}"]),
      cmd(&[b"DEL", b"hll"]),
      cmd(&[b"SET", b"hll", b"REGISTERS"]),
      cmd(&[b"DEL", b"bitmap"]),
      cmd(&[b"SET", b"bitmap", &[0x00, 0xFF, 0x80]]),
    ]
  );
}

#[test]
fn projects_chunked_json_from_ordered_chunk_rows() {
  let mut encoder = encoder();
  let key = meta_key(tenant(), db(), b"doc");
  let value = body_meta(ValkeyType::Json, 77, 1, Vec::new());
  let second = chunk_key(tenant(), db(), 77, 1);
  let first = chunk_key(tenant(), db(), 77, 0);
  let mutation_li = [put(&key, &value), put(&second, b"def"), put(&first, b"abc")];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"doc"]),
      cmd(&[b"JSON.SET", b"doc", b"$", b"abcdef"]),
    ]
  );
}

#[test]
fn cold_start_sub_rows_without_metadata_are_rejected() {
  let mut encoder = encoder();
  let row = hash_field_key(tenant(), db(), 4242, b"field");
  let mut value = 0_u64.to_be_bytes().to_vec();
  value.extend_from_slice(b"v");
  assert!(matches!(
    encoder.encode_batch(&batch(EngineKind::Valkey, &[put(&row, &value)])),
    Err(Error::Protocol(_))
  ));
}

#[test]
fn replica_origin_metadata_never_teaches_the_projector() {
  let mut encoder = encoder();
  let meta = meta_key(tenant(), db(), b"user:h");
  let meta_value = external_meta(ValkeyType::Hash, 42);
  let field = hash_field_key(tenant(), db(), 42, b"f1");
  let replica = CdcOrigin::Replica(source_tag());
  let meta_row = LogicalMutation {
    origin: replica,
    ..put(&meta, &meta_value)
  };
  assert!(
    encoder
      .encode_batch(&batch(EngineKind::Valkey, &[meta_row]))
      .unwrap()
      .is_none()
  );

  // Without the replica metadata the version is unknown, so a later local
  // sub-row cannot resolve through it. The projector rejects the row instead of
  // silently dropping a valid write.
  let mut value = 0_u64.to_be_bytes().to_vec();
  value.extend_from_slice(b"v1");
  let field_row = put(&field, &value);
  assert!(matches!(
    encoder.encode_batch(&batch(EngineKind::Valkey, &[field_row])),
    Err(Error::Protocol(_))
  ));
}

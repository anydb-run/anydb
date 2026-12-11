//! Chunked JSON, chunked strings and external list chunks.

use anydb_base::{EngineKind, JsonbDoc};
use anydb_valkey_repl::Error;
use anydb_valkey_store::{JSON_ENC_CHUNKED, STRING_CHUNK_BYTES, ValkeyType};

use crate::support::{
  batch, body_meta, cmd, data_key, decode_command_li, delete, encoder, external_meta,
  json_chunk_key, json_payload, list_chunk, meta_key_of, meta_with_expire, put, put_with_old,
};

#[test]
fn projects_chunked_json_from_ordered_chunk_rows() {
  let mut encoder = encoder();
  let key = meta_key_of(b"doc");
  let doc = JsonbDoc::from_json_str("{\"a\":1}").unwrap();
  let raw = doc.as_bytes();
  let value = body_meta(
    ValkeyType::Json,
    77,
    JSON_ENC_CHUNKED,
    raw.len() as i64,
    Vec::new(),
  );
  let second = json_chunk_key(77, 1);
  let first = json_chunk_key(77, 0);
  let split = raw.len() / 2;
  let mutation_li = [
    put(&key, &value),
    put(&second, &raw[split..]),
    put(&first, &raw[..split]),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"doc"]),
      cmd(&[b"JSON.SET", b"doc", b"$", doc.to_json_string().as_bytes()]),
    ]
  );
}

#[test]
fn incomplete_chunked_json_is_rejected() {
  let key = meta_key_of(b"doc");
  let raw = json_payload("{\"a\":1}");
  let missing = body_meta(
    ValkeyType::Json,
    78,
    JSON_ENC_CHUNKED,
    raw.len() as i64,
    Vec::new(),
  );
  let mut projector = encoder();
  assert!(matches!(
    projector.encode_batch(&batch(EngineKind::Valkey, &[put(&key, &missing)])),
    Err(Error::Corrupt)
  ));

  let short = body_meta(
    ValkeyType::Json,
    79,
    JSON_ENC_CHUNKED,
    (raw.len() + 1) as i64,
    Vec::new(),
  );
  let chunk = json_chunk_key(79, 0);
  let mut projector = encoder();
  assert!(matches!(
    projector.encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &short), put(&chunk, &raw)]
    )),
    Err(Error::Corrupt)
  ));

  let gap = body_meta(
    ValkeyType::Json,
    80,
    JSON_ENC_CHUNKED,
    raw.len() as i64,
    Vec::new(),
  );
  let second = json_chunk_key(80, 1);
  let mut projector = encoder();
  assert!(matches!(
    projector.encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &gap), put(&second, &raw)]
    )),
    Err(Error::Corrupt)
  ));
}

#[test]
fn chunked_json_metadata_update_only_emits_the_deadline() {
  let mut encoder = encoder();
  let key = meta_key_of(b"doc");
  let raw = json_payload("{\"a\":1}");
  let value = body_meta(
    ValkeyType::Json,
    81,
    JSON_ENC_CHUNKED,
    raw.len() as i64,
    Vec::new(),
  );
  let chunk = json_chunk_key(81, 0);
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &value), put(&chunk, &raw)],
    ))
    .unwrap()
    .unwrap();

  let ttl = meta_with_expire(
    ValkeyType::Json,
    81,
    500,
    JSON_ENC_CHUNKED,
    raw.len() as i64,
    Vec::new(),
  );
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &[put(&key, &ttl)]))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"PEXPIREAT", b"doc", b"500"])],
    "a TTL-only metadata update must not delete or empty the document"
  );
}

#[test]
fn chunked_strings_use_byte_offset_setrange() {
  let mut encoder = encoder();
  let key = meta_key_of(b"blob");
  let value = external_meta(ValkeyType::String, 5);
  let second = json_chunk_key(5, 1);
  let first = json_chunk_key(5, 0);
  let offset = STRING_CHUNK_BYTES.to_string();
  let mutation_li = [put(&key, &value), put(&second, b"def"), put(&first, b"abc")];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"SETRANGE", b"blob", offset.as_bytes(), b"def"]),
      cmd(&[b"SETRANGE", b"blob", b"0", b"abc"]),
    ],
    "an index-zero rewrite must not truncate the chunks that follow it"
  );
}

#[test]
fn empty_index_zero_string_is_created_with_set() {
  let mut encoder = encoder();
  let key = meta_key_of(b"blob");
  let value = external_meta(ValkeyType::String, 6);
  let first = json_chunk_key(6, 0);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &value), put(&first, b"")],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"SELECT", b"2"]), cmd(&[b"SET", b"blob", b""]),]
  );
}

#[test]
fn list_chunk_rewrites_emit_only_the_appended_elements() {
  let mut encoder = encoder();
  let key = meta_key_of(b"list");
  let row = data_key(9, &0_u64.to_be_bytes());
  let meta = external_meta(ValkeyType::List, 9);
  let first = list_chunk(0, &[b"a", b"b"]);
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &meta), put(&row, &first)],
    ))
    .unwrap()
    .unwrap();

  let tail = list_chunk(0, &[b"a", b"b", b"c"]);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put_with_old(&row, &tail, &first)],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"RPUSH", b"list", b"c"])]
  );

  let head = list_chunk(0, &[b"y", b"x", b"a", b"b", b"c"]);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put_with_old(&row, &head, &tail)],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"LPUSH", b"list", b"x", b"y"])],
    "LPUSH arguments must be reversed so the logical order survives"
  );
}

#[test]
fn list_chunk_in_place_rewrites_and_deletes_are_rejected() {
  let mut encoder = encoder();
  let key = meta_key_of(b"list");
  let row = data_key(9, &0_u64.to_be_bytes());
  let meta = external_meta(ValkeyType::List, 9);
  let first = list_chunk(0, &[b"a", b"b"]);
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &meta), put(&row, &first)],
    ))
    .unwrap()
    .unwrap();

  let rewritten = list_chunk(0, &[b"a", b"c"]);
  assert!(matches!(
    encoder.encode_batch(&batch(
      EngineKind::Valkey,
      &[put_with_old(&row, &rewritten, &first)]
    )),
    Err(Error::Corrupt)
  ));
  assert!(matches!(
    encoder.encode_batch(&batch(EngineKind::Valkey, &[delete(&row)])),
    Err(Error::Corrupt)
  ));
}

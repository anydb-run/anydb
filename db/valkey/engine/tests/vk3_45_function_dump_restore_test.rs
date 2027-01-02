//! Integration tests for `VK3_45`: `FUNCTION DUMP` and atomic `FUNCTION RESTORE`.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, Meter, Session};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{
  Crc64, DUMP_VERSION, RDB_OPCODE_EOF, RDB_OPCODE_FUNCTION2, RDB_TYPE_STRING,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const BAD_DUMP_ERR: &[u8] = b"-ERR DUMP payload version or checksum are wrong\r\n";
const SYNTAX_ERR: &[u8] = b"-ERR syntax error\r\n";
const LIB_EXISTS_ERR: &[u8] = b"-ERR Library already exists\r\n";
const FUNC_EXISTS_ERR: &[u8] = b"-ERR Function already exists\r\n";

const ALPHA_V1: &[u8] = b"#!lua name=alpha\n\
  redis.register_function('fa', function() return 'alpha-v1' end)\n";
const ALPHA_V2: &[u8] = b"#!lua name=alpha\n\
  redis.register_function('fa', function() return 'alpha-v2' end)\n\
  redis.register_function('fa2', function() return 'alpha-extra' end)\n";
const BETA_SRC: &[u8] = b"#!lua name=beta\n\
  redis.register_function{function_name='fb', callback=function() return 'beta-ro' end, flags={'no-writes'}}\n";
const GAMMA_SRC: &[u8] = b"#!lua name=gamma\n\
  redis.register_function('fg', function() return 'gamma' end)\n";
const DELTA_SRC: &[u8] = b"#!lua name=delta\n\
  redis.register_function('fd', function() return 'delta' end)\n";
const CONFLICT_FN_SRC: &[u8] = b"#!lua name=other\n\
  redis.register_function('fa', function() return 'conflict' end)\n";
const CONFLICT_FN_CASE_SRC: &[u8] = b"#!lua name=other_case\n\
  redis.register_function('FA', function() return 'conflict-case' end)\n";
const ALPHA_DUP_SRC: &[u8] = b"#!lua name=alpha\n\
  redis.register_function('fa_dup', function() return 'dup' end)\n";
const BAD_SYNTAX_SRC: &[u8] = b"#!lua name=broken\n\
  redis.register_function('fbad', function( return 'oops' end)\n";

fn session(org: u64, resource: u64, write: bool, replica: bool) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(resource),
    user: UserId::new(1),
    generation: resource,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write,
      script: true,
      replica,
    },
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
}

fn resp_cmd(part_li: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", part_li.len()).into_bytes();
  for part in part_li {
    out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
    out.extend_from_slice(part);
    out.extend_from_slice(b"\r\n");
  }
  out
}

fn bulk_frame(raw: &[u8]) -> Vec<u8> {
  let mut out = format!("${}\r\n", raw.len()).into_bytes();
  out.extend_from_slice(raw);
  out.extend_from_slice(b"\r\n");
  out
}

fn decode_bulk(raw: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
  let rest = raw.strip_prefix(b"$").ok_or("expected bulk string")?;
  let end = rest
    .windows(2)
    .position(|pair| pair == b"\r\n")
    .ok_or("missing CRLF")?;
  let len: usize = str::from_utf8(&rest[..end])?.parse()?;
  let start = end + 2;
  let body = rest.get(start..start + len).ok_or("truncated bulk body")?;
  if rest.get(start + len..start + len + 2) != Some(b"\r\n") {
    return Err("missing trailing CRLF".into());
  }
  Ok(body.to_vec())
}

async fn run<K: KvStore>(
  store: &K,
  sess: &mut Session,
  raw: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let used = sess
    .pipeline(store, &meter, raw, &mut out, &abort.token())
    .await?;
  if used != raw.len() {
    return Err("pipeline did not consume full request".into());
  }
  Ok(out.as_slice().to_vec())
}

fn encode_rdb_len(out: &mut Vec<u8>, len: usize) {
  if len < (1 << 6) {
    out.push(len as u8);
  } else if len < (1 << 14) {
    out.push(((len >> 8) as u8) | 0x40);
    out.push(len as u8);
  } else {
    out.push(0x80);
    out.extend_from_slice(&(len as u32).to_be_bytes());
  }
}

fn seal_with_version(mut body: Vec<u8>, version: u16) -> Vec<u8> {
  body.extend_from_slice(&version.to_le_bytes());
  let mut crc = Crc64::new();
  crc.update(&body);
  body.extend_from_slice(&crc.digest().to_le_bytes());
  body
}

fn craft_dump(src_li: &[&[u8]], version: u16) -> Vec<u8> {
  let mut body = Vec::new();
  for src in src_li {
    body.push(RDB_OPCODE_FUNCTION2);
    encode_rdb_len(&mut body, src.len());
    body.extend_from_slice(src);
  }
  seal_with_version(body, version)
}

fn craft_lzf_shrinking_dump(src: &[u8]) -> Vec<u8> {
  // Append a repeated Lua comment run so LZF strictly compresses (`compressed < plain`).
  let mut plain = Vec::with_capacity(src.len() + 36);
  plain.extend_from_slice(src);
  plain.extend_from_slice(b"-- ");
  let prefix_len = plain.len();
  plain.extend_from_slice(&[b'a'; 32]);
  plain.push(b'\n');

  let mut compressed = Vec::new();
  for chunk in plain[..prefix_len].chunks(32) {
    compressed.push((chunk.len() - 1) as u8);
    compressed.extend_from_slice(chunk);
  }
  // Literal `'a'`, back-reference of length 31 at distance 1, and trailing `'\n'`.
  compressed.extend_from_slice(&[0x00, b'a', 0xE0, 22, 0x00, 0x00, b'\n']);
  assert!(compressed.len() < plain.len());

  let mut body = Vec::new();
  body.push(RDB_OPCODE_FUNCTION2);
  body.push(0xC3);
  encode_rdb_len(&mut body, compressed.len());
  encode_rdb_len(&mut body, plain.len());
  body.extend_from_slice(&compressed);
  seal_with_version(body, DUMP_VERSION)
}

async fn load_lib<K: KvStore>(
  store: &K,
  sess: &mut Session,
  src: &[u8],
  name: &[u8],
) -> TestResult {
  let reply = run(store, sess, &resp_cmd(&[b"FUNCTION", b"LOAD", src])).await?;
  assert_eq!(reply, bulk_frame(name));
  Ok(())
}

async fn fcall<K: KvStore>(
  store: &K,
  sess: &mut Session,
  func: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  run(store, sess, &resp_cmd(&[b"FCALL", func, b"0"])).await
}

async fn dump_libs<K: KvStore>(store: &K, sess: &mut Session) -> Result<Vec<u8>, Box<dyn Error>> {
  let raw = run(store, sess, &resp_cmd(&[b"FUNCTION", b"DUMP"])).await?;
  decode_bulk(&raw)
}

#[test]
fn vk3_45_cross_resource_dump_restore_reconnect_and_isolation() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut res_a = session(45, 4501, true, false);
    let mut res_b = session(45, 4502, true, false);
    let mut res_c = session(45, 4503, true, false);
    let mut res_a_ro = session(45, 4501, false, false);
    let mut res_a_replica = session(45, 4501, true, true);

    load_lib(&store, &mut res_a, ALPHA_V1, b"alpha").await?;
    load_lib(&store, &mut res_a, BETA_SRC, b"beta").await?;
    load_lib(&store, &mut res_c, GAMMA_SRC, b"gamma").await?;

    // Read-only and replica sessions may execute FUNCTION DUMP.
    let dump_a = dump_libs(&store, &mut res_a).await?;
    assert_eq!(dump_libs(&store, &mut res_a_ro).await?, dump_a);
    assert_eq!(dump_libs(&store, &mut res_a_replica).await?, dump_a);

    // Restore into empty resource B using the default APPEND policy.
    assert_eq!(
      run(
        &store,
        &mut res_b,
        &resp_cmd(&[b"FUNCTION", b"RESTORE", &dump_a]),
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(
      fcall(&store, &mut res_b, b"fa").await?,
      bulk_frame(b"alpha-v1")
    );
    assert_eq!(
      run(&store, &mut res_b, &resp_cmd(&[b"FCALL_RO", b"fb", b"0"])).await?,
      bulk_frame(b"beta-ro")
    );

    // Reverse restore: B adds delta and restores into A with REPLACE.
    load_lib(&store, &mut res_b, DELTA_SRC, b"delta").await?;
    let dump_b = dump_libs(&store, &mut res_b).await?;
    assert_eq!(
      run(
        &store,
        &mut res_a,
        &resp_cmd(&[b"FUNCTION", b"RESTORE", &dump_b, b"REPLACE"]),
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(
      fcall(&store, &mut res_a, b"fd").await?,
      bulk_frame(b"delta")
    );

    // A brand-new session on B observes persisted libraries after reconnect.
    let mut res_b_reconnected = session(45, 4502, true, false);
    assert_eq!(
      fcall(&store, &mut res_b_reconnected, b"fa").await?,
      bulk_frame(b"alpha-v1")
    );
    assert_eq!(
      fcall(&store, &mut res_b_reconnected, b"fd").await?,
      bulk_frame(b"delta")
    );
    assert_eq!(dump_libs(&store, &mut res_b_reconnected).await?, dump_b);

    // Unrelated resource C remains untouched.
    assert_eq!(
      fcall(&store, &mut res_c, b"fg").await?,
      bulk_frame(b"gamma")
    );
    assert_eq!(
      fcall(&store, &mut res_c, b"fa").await?,
      b"-ERR Function not found\r\n"
    );

    // Empty resource dump is valid (10-byte trailer only).
    let mut res_empty = session(45, 4504, true, false);
    let empty_dump = dump_libs(&store, &mut res_empty).await?;
    assert_eq!(empty_dump.len(), 10);
    assert_eq!(
      run(
        &store,
        &mut res_c,
        &resp_cmd(&[b"FUNCTION", b"RESTORE", &empty_dump]),
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(
      fcall(&store, &mut res_c, b"fg").await?,
      bulk_frame(b"gamma")
    );
    assert_eq!(
      run(
        &store,
        &mut res_c,
        &resp_cmd(&[b"FUNCTION", b"RESTORE", &empty_dump, b"FLUSH"]),
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(
      fcall(&store, &mut res_c, b"fg").await?,
      b"-ERR Function not found\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn vk3_45_modes_and_conflict_rejection_are_atomic() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(45, 4510, true, false);
    load_lib(&store, &mut sess, ALPHA_V1, b"alpha").await?;

    // Library name conflict under default APPEND and explicit lowercase append.
    let lib_conflict = craft_dump(&[DELTA_SRC, ALPHA_V2], DUMP_VERSION);
    for cmd in [
      resp_cmd(&[b"FUNCTION", b"RESTORE", &lib_conflict]),
      resp_cmd(&[b"FUNCTION", b"RESTORE", &lib_conflict, b"append"]),
    ] {
      assert_eq!(run(&store, &mut sess, &cmd).await?, LIB_EXISTS_ERR);
      assert_eq!(
        fcall(&store, &mut sess, b"fa").await?,
        bulk_frame(b"alpha-v1")
      );
      assert_eq!(
        fcall(&store, &mut sess, b"fd").await?,
        b"-ERR Function not found\r\n"
      );
    }

    // Function name conflict across different libraries (exact and case-insensitive).
    for conflict_src in [CONFLICT_FN_SRC, CONFLICT_FN_CASE_SRC] {
      let fn_conflict = craft_dump(&[DELTA_SRC, conflict_src], DUMP_VERSION);
      for mode in [&b"APPEND"[..], &b"REPLACE"[..]] {
        assert_eq!(
          run(
            &store,
            &mut sess,
            &resp_cmd(&[b"FUNCTION", b"RESTORE", &fn_conflict, mode]),
          )
          .await?,
          FUNC_EXISTS_ERR
        );
        assert_eq!(
          fcall(&store, &mut sess, b"fa").await?,
          bulk_frame(b"alpha-v1")
        );
        assert_eq!(
          fcall(&store, &mut sess, b"fd").await?,
          b"-ERR Function not found\r\n"
        );
      }
    }

    // Duplicate library name inside the same payload fails in every mode.
    let dup_lib = craft_dump(&[ALPHA_V1, ALPHA_DUP_SRC], DUMP_VERSION);
    for mode in [&b"APPEND"[..], &b"REPLACE"[..], &b"FLUSH"[..]] {
      assert_eq!(
        run(
          &store,
          &mut sess,
          &resp_cmd(&[b"FUNCTION", b"RESTORE", &dup_lib, mode]),
        )
        .await?,
        LIB_EXISTS_ERR
      );
      assert_eq!(
        fcall(&store, &mut sess, b"fa").await?,
        bulk_frame(b"alpha-v1")
      );
    }

    // Duplicate function name inside the same payload under FLUSH keeps existing state.
    let dup_fn = craft_dump(&[ALPHA_V1, CONFLICT_FN_SRC], DUMP_VERSION);
    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&[b"FUNCTION", b"RESTORE", &dup_fn, b"FLUSH"]),
      )
      .await?,
      FUNC_EXISTS_ERR
    );
    assert_eq!(
      fcall(&store, &mut sess, b"fa").await?,
      bulk_frame(b"alpha-v1")
    );

    // REPLACE overwrites matching library and adds new ones without dropping unrelated libs.
    load_lib(&store, &mut sess, GAMMA_SRC, b"gamma").await?;
    let replace_dump = craft_dump(&[ALPHA_V2, DELTA_SRC], DUMP_VERSION);
    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&[b"FUNCTION", b"RESTORE", &replace_dump, b"RePlAcE"]),
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(
      fcall(&store, &mut sess, b"fa").await?,
      bulk_frame(b"alpha-v2")
    );
    assert_eq!(
      fcall(&store, &mut sess, b"fa2").await?,
      bulk_frame(b"alpha-extra")
    );
    assert_eq!(fcall(&store, &mut sess, b"fd").await?, bulk_frame(b"delta"));
    assert_eq!(fcall(&store, &mut sess, b"fg").await?, bulk_frame(b"gamma"));

    // FLUSH clears existing libraries and accepts a function name previously owned elsewhere.
    let flush_dump = craft_dump(&[CONFLICT_FN_SRC], DUMP_VERSION);
    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&[b"FUNCTION", b"RESTORE", &flush_dump, b"flush"]),
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(
      fcall(&store, &mut sess, b"fa").await?,
      bulk_frame(b"conflict")
    );
    assert_eq!(
      fcall(&store, &mut sess, b"fg").await?,
      b"-ERR Function not found\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn vk3_45_corrupt_payload_bad_version_bad_crc_and_compile_failure() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(45, 4520, true, false);
    load_lib(&store, &mut sess, ALPHA_V1, b"alpha").await?;

    let valid = craft_dump(&[BETA_SRC], DUMP_VERSION);
    let mut bad_body = valid.clone();
    bad_body[2] ^= 0x01;
    let mut bad_crc = valid.clone();
    let last = bad_crc.len() - 1;
    bad_crc[last] ^= 0xFF;

    let zero_ver = craft_dump(&[BETA_SRC], 0);
    let future_ver = craft_dump(&[BETA_SRC], DUMP_VERSION + 1);
    let wrong_opcode = seal_with_version(vec![RDB_TYPE_STRING, 1, b'x'], DUMP_VERSION);
    let trailing_eof = seal_with_version(vec![RDB_OPCODE_EOF], DUMP_VERSION);
    let truncated_entry =
      seal_with_version(vec![RDB_OPCODE_FUNCTION2, 10, b'a', b'b'], DUMP_VERSION);

    for bad in [
      b"".as_slice(),
      b"short".as_slice(),
      bad_body.as_slice(),
      bad_crc.as_slice(),
      zero_ver.as_slice(),
      future_ver.as_slice(),
      wrong_opcode.as_slice(),
      trailing_eof.as_slice(),
      truncated_entry.as_slice(),
    ] {
      assert_eq!(
        run(
          &store,
          &mut sess,
          &resp_cmd(&[b"FUNCTION", b"RESTORE", bad, b"FLUSH"]),
        )
        .await?,
        BAD_DUMP_ERR
      );
      assert_eq!(
        fcall(&store, &mut sess, b"fa").await?,
        bulk_frame(b"alpha-v1")
      );
    }

    // Last-library compile failure leaves persisted state untouched across all modes.
    let bad_last = craft_dump(&[BETA_SRC, DELTA_SRC, BAD_SYNTAX_SRC], DUMP_VERSION);
    for mode in [&b"APPEND"[..], &b"REPLACE"[..], &b"FLUSH"[..]] {
      let reply = run(
        &store,
        &mut sess,
        &resp_cmd(&[b"FUNCTION", b"RESTORE", &bad_last, mode]),
      )
      .await?;
      assert!(
        reply.starts_with(b"-ERR "),
        "{}",
        String::from_utf8_lossy(&reply)
      );
      assert_eq!(
        fcall(&store, &mut sess, b"fa").await?,
        bulk_frame(b"alpha-v1")
      );
      assert_eq!(
        fcall(&store, &mut sess, b"fb").await?,
        b"-ERR Function not found\r\n"
      );
      assert_eq!(
        fcall(&store, &mut sess, b"fd").await?,
        b"-ERR Function not found\r\n"
      );
    }

    // Syntax and write-permission checks.
    for bad_cmd in [
      vec![b"FUNCTION".as_slice(), b"DUMP", b"extra"],
      vec![b"FUNCTION".as_slice(), b"RESTORE"],
      vec![b"FUNCTION".as_slice(), b"RESTORE", &valid, b"UNKNOWN"],
      vec![
        b"FUNCTION".as_slice(),
        b"RESTORE",
        &valid,
        b"APPEND",
        b"extra",
      ],
    ] {
      assert_eq!(
        run(&store, &mut sess, &resp_cmd(&bad_cmd)).await?,
        SYNTAX_ERR
      );
    }

    let mut ro = session(45, 4520, false, false);
    assert_eq!(
      run(
        &store,
        &mut ro,
        &resp_cmd(&[b"FUNCTION", b"RESTORE", &valid])
      )
      .await?,
      b"-NOPERM write access denied\r\n"
    );
    let mut replica = session(45, 4520, true, true);
    assert_eq!(
      run(
        &store,
        &mut replica,
        &resp_cmd(&[b"FUNCTION", b"RESTORE", &valid]),
      )
      .await?,
      b"-READONLY You can't write against a read only replica.\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn vk3_45_accepts_older_rdb_version_and_lzf_encoded_entry() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(45, 4530, true, false);

    // Older RDB v11 payload with a 14-bit length string (>= 64 bytes).
    let v11_dump = craft_dump(&[BETA_SRC], 11);
    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&[b"FUNCTION", b"RESTORE", &v11_dump]),
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(
      run(&store, &mut sess, &resp_cmd(&[b"FCALL_RO", b"fb", b"0"])).await?,
      bulk_frame(b"beta-ro")
    );

    // LZF-encoded special RDB string entry.
    let lzf_dump = craft_lzf_shrinking_dump(GAMMA_SRC);
    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&[b"FUNCTION", b"RESTORE", &lzf_dump, b"APPEND"]),
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(fcall(&store, &mut sess, b"fg").await?, bulk_frame(b"gamma"));
    TestResult::Ok(())
  })
}

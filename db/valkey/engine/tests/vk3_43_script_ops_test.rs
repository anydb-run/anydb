//! Integration tests for `VK3_43`: `SCRIPT SHOW`, `SCRIPT FLUSH [ASYNC|SYNC]`,
//! and `SCRIPT HELP`.

use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, Meter, Session};
use anydb_valkey_lua::{Error as LuaError, ScriptStore, compile_source};
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;
type BulkList = Vec<Vec<u8>>;

const NOSCRIPT: &[u8] = b"-NOSCRIPT No matching script. Please use EVAL.\r\n";
const SYNTAX_ERR: &[u8] = b"-ERR syntax error\r\n";

fn session(org: u64, resource: u64, user: u64) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(resource),
    user: UserId::new(user),
    generation: resource,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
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

fn take_crlf<'a>(raw: &'a [u8], at: &mut usize) -> Result<&'a [u8], Box<dyn Error>> {
  let rest = raw.get(*at..).ok_or("truncated RESP frame")?;
  let end = rest
    .windows(2)
    .position(|pair| pair == b"\r\n")
    .ok_or("missing CRLF in RESP frame")?;
  let line = &rest[..end];
  *at += end + 2;
  Ok(line)
}

fn decode_bulk_array(raw: &[u8]) -> Result<BulkList, Box<dyn Error>> {
  let mut at = 0;
  let head = take_crlf(raw, &mut at)?;
  let count_raw = head.strip_prefix(b"*").ok_or("expected RESP array")?;
  let count: usize = str::from_utf8(count_raw)?.parse()?;
  let mut items = Vec::with_capacity(count);
  for _ in 0..count {
    let len_head = take_crlf(raw, &mut at)?;
    let len_raw = len_head.strip_prefix(b"$").ok_or("expected bulk string")?;
    let len: usize = str::from_utf8(len_raw)?.parse()?;
    let end = at.checked_add(len).ok_or("bulk length overflow")?;
    let body = raw.get(at..end).ok_or("truncated bulk payload")?;
    if raw.get(end..end + 2) != Some(b"\r\n") {
      return Err("missing trailing CRLF after bulk payload".into());
    }
    items.push(body.to_vec());
    at = end + 2;
  }
  if at != raw.len() {
    return Err("unexpected trailing bytes after RESP array".into());
  }
  Ok(items)
}

#[test]
fn vk3_43_load_show_bytes_case_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let src = b"-- raw \x00\xff bytes\r\nreturn 'ok'";
    let sha = ScriptStore::sha1hex(src);
    let upper = sha.to_ascii_uppercase();
    let mut owner = session(43, 4301, 1);
    let mut peer = session(43, 4301, 2);
    let mut other = session(43, 4302, 1);

    // SCRIPT LOAD stores exact source bytes shared across the same resource.
    let loaded = run(&store, &mut owner, &resp_cmd(&[b"SCRIPT", b"LOAD", src])).await?;
    assert_eq!(loaded, bulk_frame(&sha));
    assert_eq!(
      run(&store, &mut owner, &resp_cmd(&[b"SCRIPT", b"SHOW", &sha])).await?,
      bulk_frame(src)
    );
    assert_eq!(
      run(&store, &mut peer, &resp_cmd(&[b"SCRIPT", b"SHOW", &sha])).await?,
      bulk_frame(src)
    );

    // SHA1 lookup matches case-insensitively like EVALSHA and SCRIPT EXISTS.
    assert_eq!(
      run(&store, &mut peer, &resp_cmd(&[b"SCRIPT", b"SHOW", &upper])).await?,
      bulk_frame(src)
    );

    // Another resource cannot read the cached script source.
    assert_eq!(
      run(&store, &mut other, &resp_cmd(&[b"SCRIPT", b"SHOW", &sha])).await?,
      NOSCRIPT
    );

    // EVAL also populates the cached source entry.
    let eval_src = b"return 'from_eval'";
    let eval_sha = ScriptStore::sha1hex(eval_src);
    assert_eq!(
      run(&store, &mut owner, &resp_cmd(&[b"EVAL", eval_src, b"0"])).await?,
      bulk_frame(b"from_eval")
    );
    assert_eq!(
      run(
        &store,
        &mut peer,
        &resp_cmd(&[b"SCRIPT", b"SHOW", &eval_sha]),
      )
      .await?,
      bulk_frame(eval_src)
    );

    // Missing digest, invalid lengths, non-hex digits, and bad arity fail.
    let missing = [b'0'; 40];
    let non_hex = [b'g'; 40];
    let short = [b'a'; 39];
    for bad in [&missing[..], &non_hex[..], &short[..]] {
      assert_eq!(
        run(&store, &mut owner, &resp_cmd(&[b"SCRIPT", b"SHOW", bad])).await?,
        NOSCRIPT
      );
    }
    assert_eq!(
      run(&store, &mut owner, &resp_cmd(&[b"SCRIPT", b"SHOW"])).await?,
      SYNTAX_ERR
    );
    assert_eq!(
      run(
        &store,
        &mut owner,
        &resp_cmd(&[b"SCRIPT", b"SHOW", &sha, b"extra"]),
      )
      .await?,
      SYNTAX_ERR
    );
    TestResult::Ok(())
  })
}

#[test]
fn vk3_43_flush_modes_and_invalid_options() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let src = b"return 42";
    let sha = ScriptStore::sha1hex(src);
    let mut target = session(43, 4311, 1);
    let mut other = session(43, 4312, 1);

    assert_eq!(
      run(&store, &mut other, &resp_cmd(&[b"SCRIPT", b"LOAD", src])).await?,
      bulk_frame(&sha)
    );

    for flush_args in [
      &[b"SCRIPT".as_slice(), b"FLUSH".as_slice()][..],
      &[
        b"SCRIPT".as_slice(),
        b"FLUSH".as_slice(),
        b"ASYNC".as_slice(),
      ][..],
      &[
        b"SCRIPT".as_slice(),
        b"FLUSH".as_slice(),
        b"async".as_slice(),
      ][..],
      &[
        b"SCRIPT".as_slice(),
        b"FLUSH".as_slice(),
        b"SYNC".as_slice(),
      ][..],
      &[
        b"SCRIPT".as_slice(),
        b"FLUSH".as_slice(),
        b"sync".as_slice(),
      ][..],
    ] {
      assert_eq!(
        run(&store, &mut target, &resp_cmd(&[b"SCRIPT", b"LOAD", src])).await?,
        bulk_frame(&sha)
      );
      // Invalid flush options must fail without clearing the cache.
      assert_eq!(
        run(
          &store,
          &mut target,
          &resp_cmd(&[b"SCRIPT", b"FLUSH", b"FAST"]),
        )
        .await?,
        SYNTAX_ERR
      );
      assert_eq!(
        run(
          &store,
          &mut target,
          &resp_cmd(&[b"SCRIPT", b"FLUSH", b"ASYNC", b"SYNC"]),
        )
        .await?,
        SYNTAX_ERR
      );
      assert_eq!(
        run(&store, &mut target, &resp_cmd(&[b"SCRIPT", b"SHOW", &sha])).await?,
        bulk_frame(src)
      );

      assert_eq!(
        run(&store, &mut target, &resp_cmd(flush_args)).await?,
        b"+OK\r\n"
      );
      assert_eq!(
        run(&store, &mut target, &resp_cmd(&[b"SCRIPT", b"SHOW", &sha])).await?,
        NOSCRIPT
      );
      assert_eq!(
        run(
          &store,
          &mut target,
          &resp_cmd(&[b"SCRIPT", b"EXISTS", &sha]),
        )
        .await?,
        b"*1\r\n:0\r\n"
      );
      // Other resource cache remains intact.
      assert_eq!(
        run(&store, &mut other, &resp_cmd(&[b"SCRIPT", b"SHOW", &sha])).await?,
        bulk_frame(src)
      );
    }
    TestResult::Ok(())
  })
}

#[test]
fn vk3_43_help_array_and_arity() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(43, 4321, 1);

    let raw = run(&store, &mut sess, &resp_cmd(&[b"SCRIPT", b"HELP"])).await?;
    let lines = decode_bulk_array(&raw)?;
    assert!(!lines.is_empty());
    assert!(lines.iter().all(|line| !line.is_empty()));
    for sub in [b"EXISTS".as_slice(), b"FLUSH", b"HELP", b"LOAD", b"SHOW"] {
      assert!(
        lines
          .iter()
          .any(|line| line.windows(sub.len()).any(|window| window == sub)),
        "missing help entry for {}",
        str::from_utf8(sub)?
      );
    }

    assert_eq!(
      run(
        &store,
        &mut sess,
        &resp_cmd(&[b"SCRIPT", b"HELP", b"extra"])
      )
      .await?,
      SYNTAX_ERR
    );
    TestResult::Ok(())
  })
}

#[test]
fn vk3_43_source_follows_cache_eviction_and_legacy_insert() -> TestResult {
  let org = OrgId::new(43);
  let database = DatabaseId::new(4331);
  let mut store = ScriptStore::for_resource(org, database);
  let peer = ScriptStore::for_resource(org, database);
  let proto = compile_source(b"return 1")?;

  let mut digest_li = Vec::new();
  for index in 0u32..1025 {
    let src = format!("return {index}").into_bytes();
    let digest = ScriptStore::digest(&src);
    store.insert_digest_with_source(&digest, Rc::clone(&proto), &src);
    digest_li.push((digest, src));
  }

  let mut retained = 0usize;
  for (digest, src) in &digest_li {
    match peer.find_source_digest(digest) {
      Ok(cached) => {
        assert_eq!(cached.as_ref(), src.as_slice());
        retained += 1;
      }
      Err(LuaError::NoScript) => {
        assert!(!peer.contains_digest(digest));
      }
      Err(err) => return Err(err.into()),
    }
  }
  assert_eq!(retained, 1024);

  // Legacy insert_digest stores prototype only without fabricating source bytes.
  let legacy_src = b"return 'legacy'";
  let legacy_digest = ScriptStore::digest(legacy_src);
  store.insert_digest(&legacy_digest, Rc::clone(&proto));
  assert!(peer.find_digest(&legacy_digest).is_ok());
  assert!(matches!(
    peer.find_source_digest(&legacy_digest),
    Err(LuaError::NoScript)
  ));
  TestResult::Ok(())
}

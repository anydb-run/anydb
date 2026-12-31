//! Integration tests for `VK3_16`: `SCAN`, `KEYS`, `RANDOMKEY`, and `DBSIZE`.

use core::ops::{Deref, DerefMut};
use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KvStore, KvTxn, push_unique_fence};
use anydb_valkey_engine::{Access, Meter, PipelineCursors, ScanCursors, Session};
use anydb_valkey_lua::ScriptStore;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::{HashSet, HashSetExt, fnv1a64};

type TestResult = Result<(), Box<dyn Error>>;
type BulkList = Vec<Vec<u8>>;
type ScanReply = (Vec<u8>, BulkList);

const INVALID_CURSOR_ERR: &str = "-ERR invalid cursor\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const DENIED_ERR: &str = "-NOPERM access denied\r\n";

struct TestSession {
  inner: Session,
  cursors: ScanCursors,
}

impl Deref for TestSession {
  type Target = Session;
  fn deref(&self) -> &Self::Target {
    &self.inner
  }
}

impl DerefMut for TestSession {
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.inner
  }
}

fn session(org: u64, generation: u64, db: u64, prefix: &[u8], replica: bool) -> TestSession {
  TestSession {
    inner: Session {
      org: OrgId::new(org),
      resource: DatabaseId::new(1),
      user: UserId::new(1),
      generation,
      db,
      access: Access {
        prefix: prefix.to_vec(),
        read: true,
        write: true,
        script: true,
        replica,
      },
      scripts: ScriptStore::new(),
      version: Default::default(),
    },
    cursors: ScanCursors::new(),
  }
}

fn no_read_session() -> TestSession {
  TestSession {
    inner: Session {
      org: OrgId::new(1),
      resource: DatabaseId::new(1),
      user: UserId::new(2),
      generation: 1,
      db: 0,
      access: Access {
        prefix: b"p:".to_vec(),
        read: false,
        write: true,
        script: false,
        replica: false,
      },
      scripts: ScriptStore::new(),
      version: Default::default(),
    },
    cursors: ScanCursors::new(),
  }
}

fn resp_cmd(parts: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", parts.len()).into_bytes();
  for part in parts {
    out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
    out.extend_from_slice(part);
    out.extend_from_slice(b"\r\n");
  }
  out
}

async fn run_bytes<K: KvStore>(
  store: &K,
  sess: &mut TestSession,
  raw: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let mut args = PipelineCursors {
    out: &mut out,
    cursors: &mut sess.cursors,
    abort: &abort.token(),
  };
  assert_eq!(
    sess
      .inner
      .pipeline_with_cursors(store, &meter, raw, &mut args)
      .await?,
    raw.len()
  );
  Ok(out.as_slice().to_vec())
}

async fn run_text<K: KvStore>(
  store: &K,
  sess: &mut TestSession,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let bytes = run_bytes(store, sess, raw.as_bytes()).await?;
  Ok(String::from_utf8(bytes)?)
}

fn parse_crlf(raw: &[u8], pos: &mut usize) -> Result<Vec<u8>, Box<dyn Error>> {
  let tail = raw.get(*pos..).ok_or("truncated frame")?;
  let end = tail
    .windows(2)
    .position(|w| w == b"\r\n")
    .ok_or("missing crlf")?;
  let line = tail[..end].to_vec();
  *pos += end + 2;
  Ok(line)
}

fn parse_bulk(raw: &[u8], pos: &mut usize) -> Result<Vec<u8>, Box<dyn Error>> {
  if raw.get(*pos) != Some(&b'$') {
    return Err(format!("expected bulk at {pos}").into());
  }
  *pos += 1;
  let len_bytes = parse_crlf(raw, pos)?;
  let len = str::from_utf8(&len_bytes)?.parse::<usize>()?;
  let end = pos.checked_add(len).ok_or("bulk length overflow")?;
  let body = raw.get(*pos..end).ok_or("truncated bulk body")?.to_vec();
  if raw.get(end..end + 2) != Some(b"\r\n") {
    return Err("missing bulk terminator".into());
  }
  *pos = end + 2;
  Ok(body)
}

fn parse_bulk_array_at(raw: &[u8], pos: &mut usize) -> Result<BulkList, Box<dyn Error>> {
  if raw.get(*pos) != Some(&b'*') {
    return Err("expected array reply".into());
  }
  *pos += 1;
  let count_bytes = parse_crlf(raw, pos)?;
  let count = str::from_utf8(&count_bytes)?.parse::<usize>()?;
  let mut items = Vec::with_capacity(count);
  for _ in 0..count {
    items.push(parse_bulk(raw, pos)?);
  }
  Ok(items)
}

fn parse_bulk_array(raw: &[u8]) -> Result<BulkList, Box<dyn Error>> {
  let mut pos = 0_usize;
  let items = parse_bulk_array_at(raw, &mut pos)?;
  if pos != raw.len() {
    return Err("trailing bytes after array reply".into());
  }
  Ok(items)
}

fn parse_scan_reply(raw: &[u8]) -> Result<ScanReply, Box<dyn Error>> {
  let mut pos = 0_usize;
  if raw.get(pos) != Some(&b'*') {
    return Err(
      format!(
        "expected scan array, got {:?}",
        String::from_utf8_lossy(raw)
      )
      .into(),
    );
  }
  pos += 1;
  let arity = parse_crlf(raw, &mut pos)?;
  if arity != b"2" {
    return Err("expected 2-element scan reply".into());
  }
  let cursor = parse_bulk(raw, &mut pos)?;
  let items = parse_bulk_array_at(raw, &mut pos)?;
  if pos != raw.len() {
    return Err("trailing bytes after scan reply".into());
  }
  Ok((cursor, items))
}

fn parse_int(raw: &[u8]) -> Result<i64, Box<dyn Error>> {
  let text = str::from_utf8(raw)?;
  let body = text
    .strip_prefix(':')
    .and_then(|s| s.strip_suffix("\r\n"))
    .ok_or("expected integer reply")?;
  Ok(body.parse::<i64>()?)
}

fn pack_raw_val(expiry: u64, tag: u8, body: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(9 + body.len());
  out.extend_from_slice(&expiry.to_le_bytes());
  out.push(tag);
  out.extend_from_slice(body);
  out
}

fn raw_meta_key(head: ValkeyDbHead, raw_key: &[u8]) -> Vec<u8> {
  valkey_meta_key(head, fnv1a64(raw_key).to_be_bytes(), raw_key)
}

async fn put_raw(store: &MemKvStore, key: Vec<u8>, val: Vec<u8>) -> TestResult {
  let mut txn = store.begin(None).await?;
  let mut fences = Vec::new();
  push_unique_fence(store, &mut fences, &key)?;
  txn.put(key, val)?;
  txn.commit(&fences, None).await?;
  Ok(())
}

async fn scan_all(
  store: &MemKvStore,
  sess: &mut TestSession,
  extra: &[&[u8]],
) -> Result<(Vec<Vec<u8>>, usize), Box<dyn Error>> {
  let mut cursor = b"0".to_vec();
  let mut seen = HashSet::new();
  let mut out = Vec::new();
  let mut rounds = 0_usize;
  loop {
    let mut cmd = Vec::with_capacity(2 + extra.len());
    cmd.push(b"SCAN".as_slice());
    cmd.push(cursor.as_slice());
    cmd.extend_from_slice(extra);
    let reply = run_bytes(store, sess, &resp_cmd(&cmd)).await?;
    let (next, page) = parse_scan_reply(&reply)?;
    rounds += 1;
    assert!(rounds <= 1000, "scan did not terminate");
    for key in page {
      assert!(
        seen.insert(key.clone()),
        "duplicate key emitted by scan: {:?}",
        String::from_utf8_lossy(&key)
      );
      out.push(key);
    }
    if next == b"0" {
      break;
    }
    // Every non-zero cursor must be a canonical unsigned decimal integer.
    let parsed = str::from_utf8(&next)?.parse::<u64>()?;
    assert!(parsed > 0);
    cursor = next;
  }
  out.sort();
  Ok((out, rounds))
}

#[test]
fn scan_full_traversal_mixed_dbs_gens_prefixes_expiry_and_subkeys() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s_main = session(1, 1, 0, b"p:", false);
    let mut s_other_prefix = session(1, 1, 0, b"q:", false);
    let mut s_other_db = session(1, 1, 1, b"p:", false);
    let mut s_other_gen = session(1, 2, 0, b"p:", false);
    let mut s_other_org = session(2, 1, 0, b"p:", false);
    let mut s_replica = session(1, 1, 0, b"p:", true);

    // Populate all six supported types in org=1, gen=1, db=0, prefix=p:.
    run_text(&store, &mut s_main, "SET p:str hello\r\n").await?;
    run_text(&store, &mut s_main, "HSET p:hash f1 v1 f2 v2 f3 v3\r\n").await?;
    run_text(&store, &mut s_main, "RPUSH p:list a b c\r\n").await?;
    run_text(&store, &mut s_main, "SADD p:set m1 m2 m3\r\n").await?;
    run_text(&store, &mut s_main, "ZADD p:zset 1 a 2 b 3 c\r\n").await?;
    run_text(&store, &mut s_main, "PHSET p:ph /a/b FIELDS 1 k1 v1\r\n").await?;
    // Delete a hash to confirm stale subkeys are never surfaced.
    run_text(&store, &mut s_main, "HSET p:gone f1 v1\r\nDEL p:gone\r\n").await?;

    // Inject an already-expired main key and fake subkeys whose value bytes
    // resemble valid main key headers.
    let main_head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);
    put_raw(
      &store,
      raw_meta_key(main_head, b"p:expired"),
      pack_raw_val(1, 0, b"dead"),
    )
    .await?;
    for tag in *b"HELPSZz" {
      let mut sub = raw_meta_key(main_head, b"p:fake_parent");
      sub.push(tag);
      sub.extend_from_slice(&[7_u8; 16]);
      sub.extend_from_slice(b"field");
      put_raw(&store, sub, pack_raw_val(0, 0, b"looks_valid")).await?;
    }

    // Populate sibling scopes that must stay isolated.
    run_text(&store, &mut s_other_prefix, "SET q:other 1\r\n").await?;
    run_text(&store, &mut s_other_db, "SET p:db1 1\r\n").await?;
    run_text(&store, &mut s_other_gen, "SET p:gen2 1\r\n").await?;
    run_text(&store, &mut s_other_org, "SET p:org2 1\r\n").await?;
    put_raw(
      &store,
      raw_meta_key(
        ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_ROTATION, 0),
        b"p:replica_only",
      ),
      pack_raw_val(0, 0, b"r"),
    )
    .await?;

    let expected: Vec<Vec<u8>> = vec![
      b"p:hash".to_vec(),
      b"p:list".to_vec(),
      b"p:ph".to_vec(),
      b"p:set".to_vec(),
      b"p:str".to_vec(),
      b"p:zset".to_vec(),
    ];
    let (got, rounds) = scan_all(&store, &mut s_main, &[b"COUNT", b"2"]).await?;
    assert_eq!(got, expected);
    assert!(rounds >= 3);

    // Sibling scopes see only their own live keys.
    assert_eq!(
      scan_all(&store, &mut s_other_prefix, &[]).await?.0,
      vec![b"q:other".to_vec()]
    );
    assert_eq!(
      scan_all(&store, &mut s_other_db, &[]).await?.0,
      vec![b"p:db1".to_vec()]
    );
    assert_eq!(
      scan_all(&store, &mut s_other_gen, &[]).await?.0,
      vec![b"p:gen2".to_vec()]
    );
    assert_eq!(
      scan_all(&store, &mut s_other_org, &[]).await?.0,
      vec![b"p:org2".to_vec()]
    );
    assert_eq!(
      scan_all(&store, &mut s_replica, &[]).await?.0,
      vec![b"p:replica_only".to_vec()]
    );
    Ok(())
  })
}

#[test]
fn scan_options_match_count_type_cursor_binding_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(1, 1, 0, b"p:", false);

    run_text(&store, &mut s, "SET p:a1 1\r\nSET p:a2 2\r\nSET p:b1 3\r\n").await?;
    run_text(&store, &mut s, "HSET p:ah f v\r\n").await?;
    run_text(&store, &mut s, "RPUSH p:al x\r\n").await?;
    run_text(&store, &mut s, "SADD p:as x\r\n").await?;
    run_text(&store, &mut s, "ZADD p:az 1 x\r\n").await?;
    run_text(&store, &mut s, "PHSET p:ap /x FIELDS 1 f v\r\n").await?;

    // MATCH + TYPE combinations (case-insensitive options and type names).
    let (strings, _) = scan_all(
      &store,
      &mut s,
      &[b"match", b"p:a?", b"type", b"STRING", b"count", b"1"],
    )
    .await?;
    assert_eq!(strings, vec![b"p:a1".to_vec(), b"p:a2".to_vec()]);

    let (hashes, _) = scan_all(&store, &mut s, &[b"TYPE", b"hash"]).await?;
    assert_eq!(hashes, vec![b"p:ah".to_vec()]);

    let (lists, _) = scan_all(&store, &mut s, &[b"TYPE", b"list"]).await?;
    assert_eq!(lists, vec![b"p:al".to_vec()]);

    let (sets, _) = scan_all(&store, &mut s, &[b"TYPE", b"set"]).await?;
    assert_eq!(sets, vec![b"p:as".to_vec()]);

    let (zsets, _) = scan_all(&store, &mut s, &[b"TYPE", b"zset"]).await?;
    assert_eq!(zsets, vec![b"p:az".to_vec()]);

    let (phs, _) = scan_all(&store, &mut s, &[b"TYPE", b"pathhash"]).await?;
    assert_eq!(phs, vec![b"p:ap".to_vec()]);

    // Repeated options follow last-wins semantics; unknown TYPE returns empty without error.
    let (last_wins, _) = scan_all(
      &store,
      &mut s,
      &[
        b"MATCH", b"p:z*", b"MATCH", b"p:b*", b"TYPE", b"hash", b"TYPE", b"string",
      ],
    )
    .await?;
    assert_eq!(last_wins, vec![b"p:b1".to_vec()]);

    let (unknown_type, _) = scan_all(&store, &mut s, &[b"TYPE", b"stream"]).await?;
    assert!(unknown_type.is_empty());

    let (wildcard, _) = scan_all(&store, &mut s, &[b"MATCH", b"*"]).await?;
    assert_eq!(wildcard.len(), 8);

    // Cursor validation and syntax errors.
    for bad in [
      "SCAN abc\r\n",
      "SCAN -1\r\n",
      "SCAN +0\r\n",
      "SCAN 01\r\n",
      "SCAN -0\r\n",
      "SCAN 99999999999999999999999999\r\n",
      "SCAN 42\r\n",
    ] {
      assert_eq!(
        run_text(&store, &mut s, bad).await?,
        INVALID_CURSOR_ERR,
        "{bad}"
      );
    }
    for bad in [
      "SCAN 0 MATCH\r\n",
      "SCAN 0 COUNT\r\n",
      "SCAN 0 TYPE\r\n",
      "SCAN 0 COUNT 0\r\n",
      "SCAN 0 COUNT -3\r\n",
      "SCAN 0 UNKNOWN x\r\n",
    ] {
      assert_eq!(run_text(&store, &mut s, bad).await?, SYNTAX_ERR, "{bad}");
    }
    assert_eq!(
      run_text(&store, &mut s, "SCAN 0 COUNT abc\r\n").await?,
      INTEGER_ERR
    );

    // Cursor binds org, generation, space, db, ACL prefix, and owning session.
    let first_reply =
      run_bytes(&store, &mut s, &resp_cmd(&[b"SCAN", b"0", b"COUNT", b"2"])).await?;
    let (c1, page1) = parse_scan_reply(&first_reply)?;
    assert_ne!(c1, b"0");
    assert!(!page1.is_empty());

    let orig_db = s.db;
    s.db = 1;
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"SCAN", &c1])).await?,
      INVALID_CURSOR_ERR.as_bytes()
    );
    s.db = orig_db;

    s.generation = 2;
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"SCAN", &c1])).await?,
      INVALID_CURSOR_ERR.as_bytes()
    );
    s.generation = 1;

    s.access.prefix = b"q:".to_vec();
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"SCAN", &c1])).await?,
      INVALID_CURSOR_ERR.as_bytes()
    );
    s.access.prefix = b"p:".to_vec();

    let mut other_sess = session(1, 1, 0, b"p:", false);
    assert_eq!(
      run_bytes(&store, &mut other_sess, &resp_cmd(&[b"SCAN", &c1])).await?,
      INVALID_CURSOR_ERR.as_bytes()
    );

    // Original scope still accepts the unconsumed cursor, then rejects replay of `c1`.
    let second_reply =
      run_bytes(&store, &mut s, &resp_cmd(&[b"SCAN", &c1, b"COUNT", b"2"])).await?;
    let (_c2, _page2) = parse_scan_reply(&second_reply)?;
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"SCAN", &c1])).await?,
      INVALID_CURSOR_ERR.as_bytes()
    );
    Ok(())
  })
}

#[test]
fn scan_binary_empty_and_nul_keys_never_skip() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(1, 1, 0, b"", false);
    let keys: Vec<&[u8]> = vec![b"", b"a", b"a\0", b"a\0b", b"\xff", b"\xff\0"];
    for key in &keys {
      run_bytes(&store, &mut s, &resp_cmd(&[b"SET", key, b"v"])).await?;
    }
    let (got, _) = scan_all(&store, &mut s, &[b"COUNT", b"1"]).await?;
    let mut expected: Vec<Vec<u8>> = keys.into_iter().map(<[u8]>::to_vec).collect();
    expected.sort();
    assert_eq!(got, expected);
    Ok(())
  })
}

#[test]
fn scan_small_page_bounds_kv_page_limit() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(1, 1, 0, b"k:", false);
    for idx in 0..120_u32 {
      let key = format!("k:{idx:04}");
      run_bytes(&store, &mut s, &resp_cmd(&[b"SET", key.as_bytes(), b"v"])).await?;
    }
    let mut hcmd: Vec<Vec<u8>> = vec![b"HSET".to_vec(), b"k:big_hash".to_vec()];
    for idx in 0..200_u32 {
      hcmd.push(format!("f{idx:04}").into_bytes());
      hcmd.push(b"val".to_vec());
    }
    let hrefs: Vec<&[u8]> = hcmd.iter().map(Vec::as_slice).collect();
    run_bytes(&store, &mut s, &resp_cmd(&hrefs)).await?;

    let before_len = store.scan_limit_li().len();
    let (got, _) = scan_all(&store, &mut s, &[b"COUNT", b"5"]).await?;
    assert_eq!(got.len(), 121);
    for &limit in &store.scan_limit_li()[before_len..] {
      assert!(limit <= 5, "unexpected scan page limit {limit}");
    }
    Ok(())
  })
}

#[test]
fn keys_randomkey_dbsize_and_acl_enforcement() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(1, 1, 0, b"p:", false);
    let mut denied = no_read_session();

    // Empty database behavior.
    assert_eq!(run_text(&store, &mut s, "DBSIZE\r\n").await?, ":0\r\n");
    assert_eq!(run_text(&store, &mut s, "RANDOMKEY\r\n").await?, "$-1\r\n");
    assert_eq!(run_text(&store, &mut s, "KEYS *\r\n").await?, "*0\r\n");
    assert_eq!(
      run_text(&store, &mut s, "SCAN 0\r\n").await?,
      "*2\r\n$1\r\n0\r\n*0\r\n"
    );

    // Single live key: RANDOMKEY returns it deterministically.
    run_text(&store, &mut s, "SET p:only 1\r\n").await?;
    assert_eq!(run_text(&store, &mut s, "DBSIZE\r\n").await?, ":1\r\n");
    assert_eq!(
      run_text(&store, &mut s, "RANDOMKEY\r\n").await?,
      "$6\r\np:only\r\n"
    );

    // Add collections, expired key, and out-of-scope key.
    run_text(&store, &mut s, "HSET p:h a 1 b 2 c 3\r\n").await?;
    run_text(&store, &mut s, "SADD p:s x y\r\n").await?;
    let head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);
    put_raw(
      &store,
      raw_meta_key(head, b"p:exp"),
      pack_raw_val(1, 0, b"gone"),
    )
    .await?;
    put_raw(
      &store,
      raw_meta_key(head, b"q:other"),
      pack_raw_val(0, 0, b"hidden"),
    )
    .await?;

    let dbsize = parse_int(&run_bytes(&store, &mut s, b"DBSIZE\r\n").await?)?;
    assert_eq!(dbsize, 3);

    let mut matched = parse_bulk_array(&run_bytes(&store, &mut s, b"KEYS p:*\r\n").await?)?;
    matched.sort();
    assert_eq!(
      matched,
      vec![b"p:h".to_vec(), b"p:only".to_vec(), b"p:s".to_vec()]
    );
    let single = parse_bulk_array(&run_bytes(&store, &mut s, b"KEYS p:?\r\n").await?)?;
    let mut single_sorted = single;
    single_sorted.sort();
    assert_eq!(single_sorted, vec![b"p:h".to_vec(), b"p:s".to_vec()]);

    let valid: HashSet<Vec<u8>> = matched.into_iter().collect();
    for _ in 0..16 {
      let raw = run_bytes(&store, &mut s, b"RANDOMKEY\r\n").await?;
      let mut pos = 0;
      let key = parse_bulk(&raw, &mut pos)?;
      assert!(valid.contains(&key));
    }

    // Sessions without read permission are denied on all four commands.
    for cmd in ["DBSIZE\r\n", "RANDOMKEY\r\n", "KEYS *\r\n", "SCAN 0\r\n"] {
      assert_eq!(
        run_text(&store, &mut denied, cmd).await?,
        DENIED_ERR,
        "{cmd}"
      );
    }
    Ok(())
  })
}

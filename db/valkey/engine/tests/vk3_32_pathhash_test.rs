//! Integration tests for `VK3_32`: all 12 Valkey 9.2 path hash (`PH*`) commands.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_mock_kv::MemKvStore;
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{Checkpoint, Receiver},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const INVALID_CURSOR_ERR: &str = "-ERR invalid cursor\r\n";
const BAD_NUMFIELDS_ERR: &str = "-ERR numfields must be greater than zero\r\n";
const BAD_COUNT_ERR: &str = "-ERR COUNT must be greater than zero\r\n";
const BAD_MAXPATHLEN_ERR: &str = "-ERR MAXPATHLEN must be non-negative\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";

fn session(org: OrgId, generation: u64) -> Session {
  Session {
    org,
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
  }
}

fn replica_session(org: OrgId, generation: u64) -> Session {
  Session {
    org,
    resource: DatabaseId::new(1),
    user: UserId::new(2),
    generation,
    db: 0,
    access: Access {
      read: true,
      write: true,
      replica: true,
      ..Default::default()
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
  }
}

async fn run_bytes(
  store: &MemKvStore,
  session: &mut Session,
  raw: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    session
      .pipeline(store, &meter, raw, &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(out.as_slice().to_vec())
}

async fn run(
  store: &MemKvStore,
  session: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  Ok(String::from_utf8(
    run_bytes(store, session, raw.as_bytes()).await?,
  )?)
}

fn resp_cmd(arg_li: &[&[u8]]) -> Vec<u8> {
  let mut out = Vec::new();
  out.push(b'*');
  out.extend_from_slice(arg_li.len().to_string().as_bytes());
  out.extend_from_slice(b"\r\n");
  for arg in arg_li {
    out.push(b'$');
    out.extend_from_slice(arg.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(arg);
    out.extend_from_slice(b"\r\n");
  }
  out
}

fn resp_bulk(body: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  out.push(b'$');
  out.extend_from_slice(body.len().to_string().as_bytes());
  out.extend_from_slice(b"\r\n");
  out.extend_from_slice(body);
  out.extend_from_slice(b"\r\n");
  out
}

type ScanReply = (Vec<u8>, Vec<Vec<u8>>);

fn parse_scan_reply(raw: &[u8]) -> Result<ScanReply, Box<dyn Error>> {
  let rest = raw.strip_prefix(b"*2\r\n$").ok_or("expected *2 scan")?;
  let nl = rest
    .windows(2)
    .position(|w| w == b"\r\n")
    .ok_or("missing cursor len")?;
  let cursor_len: usize = str::from_utf8(&rest[..nl])?.parse()?;
  let rest = &rest[nl + 2..];
  let cursor = rest[..cursor_len].to_vec();
  let rest = rest[cursor_len..]
    .strip_prefix(b"\r\n*")
    .ok_or("missing inner array")?;
  let nl = rest
    .windows(2)
    .position(|w| w == b"\r\n")
    .ok_or("missing item count")?;
  let count: usize = str::from_utf8(&rest[..nl])?.parse()?;
  let mut rest = &rest[nl + 2..];
  let mut items = Vec::with_capacity(count);
  for _ in 0..count {
    rest = rest.strip_prefix(b"$").ok_or("expected bulk item")?;
    let nl = rest
      .windows(2)
      .position(|w| w == b"\r\n")
      .ok_or("missing item len")?;
    let len: usize = str::from_utf8(&rest[..nl])?.parse()?;
    rest = &rest[nl + 2..];
    items.push(rest[..len].to_vec());
    rest = rest[len..].strip_prefix(b"\r\n").ok_or("missing crlf")?;
  }
  assert!(rest.is_empty());
  Ok((cursor, items))
}

fn parse_pttl(reply: &str) -> Result<i64, Box<dyn Error>> {
  let body = reply
    .strip_prefix(':')
    .and_then(|s| s.strip_suffix("\r\n"))
    .ok_or("expected integer PTTL reply")?;
  Ok(body.parse::<i64>()?)
}

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

#[test]
fn phset_phget_phmset_phmget_phgetall_and_conditionals() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1);

    // FXX on missing key does nothing and returns null; FNX creates it.
    assert_eq!(
      run(
        &store,
        &mut s,
        "PHSET p:ph /a FXX FIELDS 1 f v\r\nEXISTS p:ph\r\n\
         PHSET p:ph /a FNX FIELDS 2 f 1 g 2\r\n\
         PHSET p:ph /a FNX FIELDS 2 f 9 h 3\r\n\
         PHSET p:ph /a FXX FIELDS 2 f 10 h 3\r\n\
         PHSET p:ph /a FXX FIELDS 2 f 10 g 20\r\n\
         PHGET p:ph /a f g h\r\n"
      )
      .await?,
      "$-1\r\n:0\r\n+OK\r\n$-1\r\n$-1\r\n+OK\r\n*3\r\n$2\r\n10\r\n$2\r\n20\r\n$-1\r\n"
    );

    // PHMSET with repeated paths (2+ groups) does not double-count paths.
    assert_eq!(
      run(
        &store,
        &mut s,
        "PHMSET p:ph /a FIELDS 1 h 30 /b FIELDS 1 x 1 /b FIELDS 2 y 2 x 3\r\n\
         PHPATHCOUNT p:ph\r\n\
         PHMGET p:ph /a FIELDS 2 f h /b FIELDS 2 x y /missing FIELDS 1 z\r\n\
         PHGETALL p:ph /b\r\n\
         PHGETALL p:ph /missing\r\n"
      )
      .await?,
      "+OK\r\n:2\r\n\
       *5\r\n$2\r\n10\r\n$2\r\n30\r\n$1\r\n3\r\n$1\r\n2\r\n$-1\r\n\
       *4\r\n$1\r\nx\r\n$1\r\n3\r\n$1\r\ny\r\n$1\r\n2\r\n\
       *0\r\n"
    );

    // Missing key PHGET / PHMGET return arrays of null bulks.
    assert_eq!(
      run(
        &store,
        &mut s,
        "PHGET p:none /a f1 f2\r\nPHMGET p:none /a FIELDS 1 f1 /b FIELDS 2 f2 f3\r\n"
      )
      .await?,
      "*2\r\n$-1\r\n$-1\r\n*3\r\n$-1\r\n$-1\r\n$-1\r\n"
    );

    // Duplicate field inside a single PHSET FNX checks pre-command state.
    assert_eq!(
      run(
        &store,
        &mut s,
        "PHSET p:dup /p FNX FIELDS 2 f 1 f 2\r\nPHGET p:dup /p f\r\n"
      )
      .await?,
      "+OK\r\n*1\r\n$1\r\n2\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn binary_empty_and_adjacent_prefix_isolation() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(2), 1);

    // Empty path, empty field, embedded NUL, 0xFF, and adjacent prefixes.
    let paths: &[&[u8]] = &[
      b"",
      b"\x00",
      b"\x00\x00",
      b"0",
      b"a",
      b"a\x00",
      b"a\x00\x00",
      b"a\x01",
      b"ab",
      b"\xff",
      b"\xff\x00",
    ];
    for p in paths {
      assert_eq!(
        run_bytes(
          &store,
          &mut s,
          &resp_cmd(&[b"PHSET", b"p:bin", p, b"FIELDS", b"1", b"", p])
        )
        .await?,
        b"+OK\r\n"
      );
    }
    // Colliding (path="a", field="\x00\x00") vs (path="a\x00", field="").
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[
          b"PHSET",
          b"p:bin",
          b"a",
          b"FIELDS",
          b"1",
          b"\x00\x00",
          b"hit-a"
        ])
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"PHGET", b"p:bin", b"a", b"\x00\x00"])
      )
      .await?,
      [&b"*1\r\n"[..], &resp_bulk(b"hit-a")[..]].concat()
    );
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"PHGET", b"p:bin", b"a\x00", b""])
      )
      .await?,
      [&b"*1\r\n"[..], &resp_bulk(b"a\x00")[..]].concat()
    );

    // Exact path counts for adjacent prefixes.
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"PHPATHCOUNT", b"p:bin"])).await?,
      b":11\r\n"
    );
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"PHPATHCOUNT", b"p:bin", b"PREFIX", b"a"])
      )
      .await?,
      b":5\r\n"
    );
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"PHPATHCOUNT", b"p:bin", b"PREFIX", b"a\x00"])
      )
      .await?,
      b":2\r\n"
    );
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"PHPATHCOUNT", b"p:bin", b"PREFIX", b"\xff"])
      )
      .await?,
      b":2\r\n"
    );

    // Full PHPATHSCAN pagination returns all paths in exact byte lexicographic order,
    // including empty path `""` and path literally named `"0"`.
    let mut cursor = b"0".to_vec();
    let mut collected = Vec::new();
    loop {
      let raw = run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"PHPATHSCAN", b"p:bin", &cursor, b"COUNT", b"2"]),
      )
      .await?;
      let (next, page) = parse_scan_reply(&raw)?;
      collected.extend(page);
      if next == b"0" {
        break;
      }
      cursor = next;
    }
    let expected: Vec<Vec<u8>> = paths.iter().map(|p| p.to_vec()).collect();
    assert_eq!(collected, expected);

    // PHPREFIXES on binary query containing NUL bytes.
    let raw = run_bytes(
      &store,
      &mut s,
      &resp_cmd(&[b"PHPREFIXES", b"p:bin", b"a\x00\x00z", b"LENGTHS"]),
    )
    .await?;
    assert_eq!(raw, b"*4\r\n:3\r\n:2\r\n:1\r\n:0\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn phdel_phpathdel_phpathexists_ttl_and_wrongtype() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(3), 1);

    let deadline = now_ms() + 60_000;
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!(
          "PHMSET p:k /a FIELDS 2 f1 v1 f2 v2 /a/b FIELDS 1 x 1 /ab FIELDS 1 y 2 /c FIELDS 1 z 3\r\n\
           PEXPIREAT p:k {deadline}\r\n\
           PHPATHEXISTS p:k /a\r\nPHPATHEXISTS p:k /\r\n\
           PHDEL p:k /a f1 f1 missing\r\nPHPATHCOUNT p:k\r\n\
           PHDEL p:k /a\r\nPHPATHEXISTS p:k /a\r\nPHPATHCOUNT p:k\r\n"
        )
      )
      .await?,
      "+OK\r\n:1\r\n:1\r\n:0\r\n:1\r\n:4\r\n:1\r\n:0\r\n:3\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:k\r\n").await?)? > 0);

    // WITHSUBPATHS deletes byte-prefixed subpaths `/a/b` and `/ab`, preserving `/c` and TTL.
    assert_eq!(
      run(
        &store,
        &mut s,
        "PHPATHDEL p:k /a WITHSUBPATHS\r\nPHPATHCOUNT p:k\r\nPHPATHDEL p:k /a\r\n"
      )
      .await?,
      ":2\r\n:1\r\n:0\r\n"
    );
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:k\r\n").await?)? > 0);

    // Deleting the last path removes the main key.
    assert_eq!(
      run(
        &store,
        &mut s,
        "PHDEL p:k /c z\r\nEXISTS p:k\r\nPHPATHCOUNT p:k\r\n"
      )
      .await?,
      ":1\r\n:0\r\n:0\r\n"
    );

    // Strict WRONGTYPE separation against plain Hash and String.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:h f v\r\nPHGET p:h / f\r\nPHSET p:h / FIELDS 1 f v\r\n\
         PHSET p:ph / FIELDS 1 f v\r\nHGET p:ph f\r\n\
         SET p:s hi\r\nPHPATHCOUNT p:s\r\nPHPATHEXISTS p:s /\r\n"
      )
      .await?,
      format!(
        ":1\r\n{WRONGTYPE_ERR}{WRONGTYPE_ERR}+OK\r\n{WRONGTYPE_ERR}+OK\r\n{WRONGTYPE_ERR}{WRONGTYPE_ERR}"
      )
    );
    TestResult::Ok(())
  })
}

#[test]
fn phscan_and_phprefixes_options_and_error_cases() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(4), 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "PHSET p:s /api FIELDS 4 a_1 1 a_2 2 b_1 3 c_1 4\r\n\
         PHMSET p:p / FIELDS 1 r 0 /api FIELDS 2 a 1 b 2 /api/v1 FIELDS 1 a 10 /api/other FIELDS 1 z 9 /api/v1/users FIELDS 1 c 3\r\n"
      )
      .await?,
      "+OK\r\n+OK\r\n"
    );

    // PHSCAN with MATCH and bounded COUNT pagination.
    let mut cursor = b"0".to_vec();
    let mut matched = Vec::new();
    loop {
      let raw = run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[
          b"PHSCAN", b"p:s", b"/api", &cursor, b"MATCH", b"a_*", b"COUNT", b"2",
        ]),
      )
      .await?;
      let (next, page) = parse_scan_reply(&raw)?;
      matched.extend(page);
      if next == b"0" {
        break;
      }
      cursor = next;
    }
    assert_eq!(
      matched,
      vec![
        b"a_1".to_vec(),
        b"1".to_vec(),
        b"a_2".to_vec(),
        b"2".to_vec()
      ]
    );

    // PHPREFIXES: default, EXCLUDESELF, MAXPATHLEN, COUNT, LENGTHS, WITHVALUES, FIELDS.
    assert_eq!(
      run(
        &store,
        &mut s,
        "PHPREFIXES p:p /api/v1/users\r\n\
         PHPREFIXES p:p /api/v1/users EXCLUDESELF COUNT 2\r\n\
         PHPREFIXES p:p /api/v1/users MAXPATHLEN 4 LENGTHS\r\n\
         PHPREFIXES p:p /api/v1 FIELDS 2 a missing COUNT 2\r\n\
         PHPREFIXES p:p /api WITHVALUES COUNT 1\r\n"
      )
      .await?,
      "*4\r\n$13\r\n/api/v1/users\r\n$7\r\n/api/v1\r\n$4\r\n/api\r\n$1\r\n/\r\n\
       *2\r\n$7\r\n/api/v1\r\n$4\r\n/api\r\n\
       *2\r\n:4\r\n:1\r\n\
       *2\r\n*2\r\n$7\r\n/api/v1\r\n*2\r\n$2\r\n10\r\n$-1\r\n\
       *2\r\n$4\r\n/api\r\n*2\r\n$1\r\n1\r\n$-1\r\n\
       *1\r\n*2\r\n$4\r\n/api\r\n*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n"
    );

    // Illegal syntax, mutually exclusive flags, invalid cursors, and invalid integers.
    assert_eq!(
      run(
        &store,
        &mut s,
        "PHSET p:e /a FNX FXX FIELDS 1 f v\r\n\
         PHSET p:e /a FIELDS 0 f v\r\n\
         PHSET p:e /a FIELDS 2 f v\r\n\
         PHMSET p:e /a FIELDS 1 f v /b FIELDS 2 g\r\n\
         PHMGET p:e /a FIELDS 1 f extra\r\n\
         PHPATHCOUNT p:e BAD /a\r\n\
         PHPATHDEL p:e /a BAD\r\n\
         PHPATHSCAN p:e badcur\r\n\
         PHPATHSCAN p:e 0 COUNT 0\r\n\
         PHSCAN p:e /a +0\r\n\
         PHSCAN p:e /a 0 COUNT 0\r\n\
         PHPREFIXES p:e /a WITHVALUES FIELDS 1 f\r\n\
         PHPREFIXES p:e /a MAXPATHLEN -1\r\n\
         PHPREFIXES p:e /a COUNT abc\r\n"
      )
      .await?,
      format!(
        "{SYNTAX_ERR}{BAD_NUMFIELDS_ERR}{SYNTAX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}\
         {SYNTAX_ERR}{SYNTAX_ERR}{INVALID_CURSOR_ERR}{BAD_COUNT_ERR}\
         {INVALID_CURSOR_ERR}{BAD_COUNT_ERR}{SYNTAX_ERR}{BAD_MAXPATHLEN_ERR}{INTEGER_ERR}"
      )
    );
    TestResult::Ok(())
  })
}

#[test]
fn scripts_and_replica_replay_commit_pathhash_with_checkpoint() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(5), 1);

    let lua = b"redis.call('PHSET', KEYS[1], '/a', 'FIELDS', '1', 'f', 'v'); \
      return {redis.call('PHPATHEXISTS', KEYS[1], '/a'), \
      redis.call('PHPATHCOUNT', KEYS[1]), \
      redis.call('PHGET', KEYS[1], '/a', 'f')[1]}";
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"EVAL", lua, b"1", b"p:lua"])).await?,
      b"*3\r\n:1\r\n:1\r\n$1\r\nv\r\n"
    );

    let org = OrgId::new(6);
    let pos = ReplPos::new([b'd'; 40], 10);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(vec![Action::FullResync(pos), Action::Streaming], 10)
      .await?;
    rx.apply(
      vec![
        write_act(30, &[b"PHSET", b"ph", b"/a", b"FIELDS", b"1", b"f", b"1"]),
        write_act(
          60,
          &[
            b"PHMSET", b"ph", b"/a/b", b"FIELDS", b"1", b"g", b"2", b"/c", b"FIELDS", b"1", b"h",
            b"3",
          ],
        ),
        write_act(80, &[b"PHPATHDEL", b"ph", b"/a", b"WITHSUBPATHS"]),
      ],
      80,
    )
    .await?;
    let ckpt = Checkpoint::load(&store, org)
      .await?
      .ok_or("missing checkpoint")?;
    assert_eq!(ckpt.pos.offset, 80);
    let mut reader = replica_session(org, ckpt.generation);
    assert_eq!(
      run(
        &store,
        &mut reader,
        "PHPATHCOUNT ph\r\nPHGET ph /c h\r\nPHPATHEXISTS ph /a\r\n"
      )
      .await?,
      ":1\r\n*1\r\n$1\r\n3\r\n:0\r\n"
    );

    // Failing write rolls back both path hash data and checkpoint atomically.
    let mut rx2 = Receiver::open(&store, org).await?;
    assert!(
      rx2
        .apply(
          vec![
            Action::Continue(None),
            write_act(
              100,
              &[b"PHSET", b"ph", b"/new", b"FIELDS", b"1", b"k", b"v"],
            ),
            write_act(120, &[b"PHPATHDEL", b"ph", b"/c", b"BADFLAG"]),
          ],
          120,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(ckpt));
    assert_eq!(
      run(
        &store,
        &mut reader,
        "PHPATHCOUNT ph\r\nPHPATHEXISTS ph /new\r\n"
      )
      .await?,
      ":1\r\n:0\r\n"
    );
    TestResult::Ok(())
  })
}

fn count_resp_array_len(raw: &[u8]) -> Result<usize, Box<dyn Error>> {
  let rest = raw.strip_prefix(b"*").ok_or("expected array")?;
  let nl = rest
    .windows(2)
    .position(|w| w == b"\r\n")
    .ok_or("missing crlf")?;
  Ok(str::from_utf8(&rest[..nl])?.parse()?)
}

async fn scan_all(
  store: &MemKvStore,
  s: &mut Session,
  base_cmd: &[&[u8]],
  cursor_idx: usize,
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  let (mut cur, mut out) = (b"0".to_vec(), Vec::new());
  loop {
    let req = {
      let mut args = base_cmd.to_vec();
      args[cursor_idx] = &cur;
      resp_cmd(&args)
    };
    let raw = run_bytes(store, s, &req).await?;
    let (next, page) = parse_scan_reply(&raw)?;
    out.extend(page);
    if next == b"0" {
      return Ok(out);
    }
    cur = next;
  }
}

#[test]
fn overlapping_fields_large_pages_prefix_scan_and_edge_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(7), 1);

    // Prefix-overlapping fields with PHSCAN COUNT 1 and oversized cursor.
    let fields: &[&[u8]] = &[b"", b"a", b"a\x00", b"ab", b"\xff", b"\xff\x00"];
    for f in fields {
      let c = resp_cmd(&[b"PHSET", b"p:ov", b"/p", b"FIELDS", b"1", f, f]);
      assert_eq!(run_bytes(&store, &mut s, &c).await?, b"+OK\r\n");
    }
    let got = scan_all(
      &store,
      &mut s,
      &[b"PHSCAN", b"p:ov", b"/p", b"0", b"COUNT", b"1"],
      3,
    )
    .await?;
    let want: Vec<_> = fields
      .iter()
      .flat_map(|f| [f.to_vec(), f.to_vec()])
      .collect();
    assert_eq!(got, want);
    let huge = resp_cmd(&[b"PHSCAN", b"p:ov", b"/p", b"c:\xff\xff", b"COUNT", b"1"]);
    assert_eq!(
      run_bytes(&store, &mut s, &huge).await?,
      b"*2\r\n$1\r\n0\r\n*0\r\n"
    );

    // >256 field pagination for PHGETALL, PHPREFIXES WITHVALUES, PHDEL, PHPATHDEL.
    let mut cmd = vec![b"PHSET".as_slice(), b"p:big", b"/big", b"FIELDS", b"270"];
    let names: Vec<String> = (0..270).map(|i| format!("f{i:03}")).collect();
    for n in &names {
      cmd.extend([n.as_bytes(), n.as_bytes()]);
    }
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&cmd)).await?,
      b"+OK\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "PHSET p:big /big/s FIELDS 2 x 1 y 2\r\n").await?,
      "+OK\r\n"
    );
    let all_raw = run_bytes(&store, &mut s, &resp_cmd(&[b"PHGETALL", b"p:big", b"/big"])).await?;
    assert_eq!(count_resp_array_len(&all_raw)?, 540);
    let pref = resp_cmd(&[b"PHPREFIXES", b"p:big", b"/big", b"WITHVALUES"]);
    assert!(
      run_bytes(&store, &mut s, &pref)
        .await?
        .windows(6)
        .any(|w| w == b"*540\r\n")
    );
    let del_res = run(&store, &mut s, "PHDEL p:big /big\r\nPHPATHCOUNT p:big\r\n").await?;
    assert_eq!(del_res, ":270\r\n:1\r\n");
    let sub_del = "PHPATHDEL p:big /big WITHSUBPATHS\r\nEXISTS p:big\r\n";
    assert_eq!(run(&store, &mut s, sub_del).await?, ":1\r\n:0\r\n");

    // PHPATHSCAN PREFIX paging (binary prefix), TTL preservation, empty query, errors.
    let deadline = now_ms() + 60_000;
    let root = resp_cmd(&[b"PHSET", b"p:t", b"", b"FIELDS", b"1", b"r", b"0"]);
    assert_eq!(run_bytes(&store, &mut s, &root).await?, b"+OK\r\n");
    assert_eq!(
      run(&store, &mut s, &format!("PEXPIREAT p:t {deadline}\r\n")).await?,
      ":1\r\n"
    );
    for p in [&b"a\x00x"[..], b"a\x00y", b"a\x01z"] {
      let c = resp_cmd(&[b"PHSET", b"p:t", p, b"FIELDS", b"1", b"k", b"v"]);
      assert_eq!(run_bytes(&store, &mut s, &c).await?, b"+OK\r\n");
    }
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:t\r\n").await?)? > 0);
    let mset = "PHMSET p:t /m1 FIELDS 1 a 1 /m2 FIELDS 1 b 2\r\n";
    assert_eq!(run(&store, &mut s, mset).await?, "+OK\r\n");
    assert!(parse_pttl(&run(&store, &mut s, "PTTL p:t\r\n").await?)? > 0);
    let pgot = scan_all(
      &store,
      &mut s,
      &[
        b"PHPATHSCAN",
        b"p:t",
        b"0",
        b"PREFIX",
        b"a\x00",
        b"COUNT",
        b"1",
      ],
      2,
    )
    .await?;
    assert_eq!(pgot, vec![b"a\x00x".to_vec(), b"a\x00y".to_vec()]);
    let q0 = resp_cmd(&[b"PHPREFIXES", b"p:t", b""]);
    let q1 = resp_cmd(&[b"PHPREFIXES", b"p:t", b"", b"EXCLUDESELF"]);
    let q2 = resp_cmd(&[b"PHPREFIXES", b"p:t", b"/m1", b"MAXPATHLEN", b"0"]);
    assert_eq!(run_bytes(&store, &mut s, &q0).await?, b"*1\r\n$0\r\n\r\n");
    assert_eq!(run_bytes(&store, &mut s, &q1).await?, b"*0\r\n");
    assert_eq!(run_bytes(&store, &mut s, &q2).await?, b"*1\r\n$0\r\n\r\n");
    let errs = "PHPATHSCAN p:t 0 PREFIX a PREFIX b\r\nPHPATHSCAN p:t 0 COUNT 1 COUNT 2\r\n\
                PHMSET p:t /x BAD 1 f v\r\nPHMSET p:t /x FIELDS 0 f v\r\n\
                PHMGET p:t /x FIELDS 0 f\r\nPHMGET p:t /x FIELDS 2 f\r\n";
    let want_errs = format!(
      "{SYNTAX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}{BAD_NUMFIELDS_ERR}{BAD_NUMFIELDS_ERR}{SYNTAX_ERR}"
    );
    assert_eq!(run(&store, &mut s, errs).await?, want_errs);
    TestResult::Ok(())
  })
}

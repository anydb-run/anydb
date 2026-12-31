//! Integration tests for `VK3_11`: `LCS`.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_valkey_engine::{Access, Meter, Session};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const DENIED_ERR: &str = "-NOPERM access denied\r\n";
const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const LEN_AND_IDX_ERR: &str =
  "-ERR If you want both the length and indexes, please just use IDX.\r\n";
const CELL_BUDGET_ERR: &str = "-ERR LCS exceeds computation budget\r\n";
const MEM_BUDGET_ERR: &str = "-ERR LCS exceeds memory budget\r\n";
const ABORTED_ERR: &str = "-ERR LCS aborted\r\n";

fn session(org: OrgId, generation: u64, version: RespVersion) -> Session {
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
    version,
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

#[test]
fn lcs_string_len_and_empty_cases() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1, RespVersion::Resp2);

    // Missing keys and empty strings behave identically as empty byte slices.
    assert_eq!(
      run(
        &store,
        &mut s,
        "LCS p:missing1 p:missing2\r\n\
         LCS p:missing1 p:missing2 LEN\r\n\
         LCS p:missing1 p:missing2 IDX\r\n\
         SET p:empty \"\"\r\n\
         SET p:a ohmytext\r\n\
         SET p:b mynewtext\r\n\
         LCS p:a p:empty\r\n\
         LCS p:empty p:b LEN\r\n\
         LCS p:a p:b\r\n\
         LCS p:a p:b LEN\r\n"
      )
      .await?,
      "$0\r\n\r\n\
       :0\r\n\
       *4\r\n$7\r\nmatches\r\n*0\r\n$3\r\nlen\r\n:0\r\n\
       +OK\r\n+OK\r\n+OK\r\n\
       $0\r\n\r\n\
       :0\r\n\
       $6\r\nmytext\r\n\
       :6\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn lcs_idx_withmatchlen_minmatchlen_and_resp3() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s2 = session(OrgId::new(2), 1, RespVersion::Resp2);
    let mut s3 = session(OrgId::new(2), 1, RespVersion::Resp3);

    assert_eq!(
      run(&store, &mut s2, "MSET p:k1 ohmytext p:k2 mynewtext\r\n").await?,
      "+OK\r\n"
    );

    // RESP2 encodes IDX result as a 4-element flat array ordered from end to start.
    assert_eq!(
      run(&store, &mut s2, "LCS p:k1 p:k2 IDX\r\n").await?,
      "*4\r\n$7\r\nmatches\r\n\
       *2\r\n\
       *2\r\n*2\r\n:4\r\n:7\r\n*2\r\n:5\r\n:8\r\n\
       *2\r\n*2\r\n:2\r\n:3\r\n*2\r\n:0\r\n:1\r\n\
       $3\r\nlen\r\n:6\r\n"
    );

    // WITHMATCHLEN appends match length to each range entry.
    assert_eq!(
      run(&store, &mut s2, "LCS p:k1 p:k2 idx withmatchlen\r\n").await?,
      "*4\r\n$7\r\nmatches\r\n\
       *2\r\n\
       *3\r\n*2\r\n:4\r\n:7\r\n*2\r\n:5\r\n:8\r\n:4\r\n\
       *3\r\n*2\r\n:2\r\n:3\r\n*2\r\n:0\r\n:1\r\n:2\r\n\
       $3\r\nlen\r\n:6\r\n"
    );

    // MINMATCHLEN filters emitted ranges while keeping total LCS length intact.
    assert_eq!(
      run(
        &store,
        &mut s2,
        "LCS p:k1 p:k2 IDX MINMATCHLEN 4 WITHMATCHLEN\r\n\
         LCS p:k1 p:k2 IDX MINMATCHLEN 5\r\n\
         LCS p:k1 p:k2 IDX MINMATCHLEN -3\r\n"
      )
      .await?,
      "*4\r\n$7\r\nmatches\r\n\
       *1\r\n*3\r\n*2\r\n:4\r\n:7\r\n*2\r\n:5\r\n:8\r\n:4\r\n\
       $3\r\nlen\r\n:6\r\n\
       *4\r\n$7\r\nmatches\r\n*0\r\n$3\r\nlen\r\n:6\r\n\
       *4\r\n$7\r\nmatches\r\n\
       *2\r\n\
       *2\r\n*2\r\n:4\r\n:7\r\n*2\r\n:5\r\n:8\r\n\
       *2\r\n*2\r\n:2\r\n:3\r\n*2\r\n:0\r\n:1\r\n\
       $3\r\nlen\r\n:6\r\n"
    );

    // RESP3 encodes the outer IDX result as a 2-entry map.
    assert_eq!(
      run(&store, &mut s3, "LCS p:k1 p:k2 IDX MINMATCHLEN 4\r\n").await?,
      "%2\r\n$7\r\nmatches\r\n\
       *1\r\n*2\r\n*2\r\n:4\r\n:7\r\n*2\r\n:5\r\n:8\r\n\
       $3\r\nlen\r\n:6\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn lcs_repeated_bytes_and_valkey_tie_break() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(3), 1, RespVersion::Resp2);

    // Tie between dp[i-1][j] and dp[i][j-1] steps left (j--), matching Valkey:
    // "abcd" vs "acbd" yields "acd" with ranges [3,3]/[3,3], [2,2]/[1,1], [0,0]/[0,0].
    assert_eq!(
      run(
        &store,
        &mut s,
        "MSET p:t1 abcd p:t2 acbd p:r1 aaa p:r2 aaaaa p:x1 ababab p:x2 bababa\r\n\
         LCS p:t1 p:t2\r\n\
         LCS p:t1 p:t2 IDX WITHMATCHLEN\r\n\
         LCS p:r1 p:r2\r\n\
         LCS p:r1 p:r2 IDX\r\n\
         LCS p:x1 p:x2 LEN\r\n\
         LCS p:x1 p:x2\r\n"
      )
      .await?,
      "+OK\r\n\
       $3\r\nacd\r\n\
       *4\r\n$7\r\nmatches\r\n\
       *3\r\n\
       *3\r\n*2\r\n:3\r\n:3\r\n*2\r\n:3\r\n:3\r\n:1\r\n\
       *3\r\n*2\r\n:2\r\n:2\r\n*2\r\n:1\r\n:1\r\n:1\r\n\
       *3\r\n*2\r\n:0\r\n:0\r\n*2\r\n:0\r\n:0\r\n:1\r\n\
       $3\r\nlen\r\n:3\r\n\
       $3\r\naaa\r\n\
       *4\r\n$7\r\nmatches\r\n\
       *1\r\n*2\r\n*2\r\n:0\r\n:2\r\n*2\r\n:2\r\n:4\r\n\
       $3\r\nlen\r\n:3\r\n\
       :5\r\n\
       $5\r\nbabab\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn lcs_syntax_access_wrongtype_and_replica() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(4), 1, RespVersion::Resp2);

    assert_eq!(
      run(
        &store,
        &mut s,
        "MSET p:a hello p:b world\r\n\
         HSET p:h f v\r\n\
         LCS p:a\r\n\
         LCS p:a p:b UNKNOWN\r\n\
         LCS p:a p:b MINMATCHLEN\r\n\
         LCS p:a p:b MINMATCHLEN abc\r\n\
         LCS p:a p:b MINMATCHLEN +1\r\n\
         LCS p:a p:b LEN IDX\r\n\
         LCS p:a p:b LEN MINMATCHLEN 2\r\n\
         LCS p:a p:b LEN WITHMATCHLEN\r\n\
         LCS p:a other:b\r\n\
         LCS other:a p:b\r\n\
         LCS p:h p:a\r\n\
         LCS p:a p:h\r\n"
      )
      .await?,
      format!(
        "+OK\r\n:1\r\n\
         {SYNTAX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}{INTEGER_ERR}{INTEGER_ERR}\
         {LEN_AND_IDX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}\
         {DENIED_ERR}{DENIED_ERR}{WRONGTYPE_ERR}{WRONGTYPE_ERR}"
      )
    );

    // Expired non-string key behaves as absent rather than WRONGTYPE.
    assert_eq!(
      run(&store, &mut s, "PEXPIREAT p:h 1\r\nLCS p:h p:a\r\n").await?,
      ":1\r\n$0\r\n\r\n"
    );

    // Read-only session reads primary keys; replica session reads rotation space without NOPERM.
    let mut ro = Session {
      access: Access {
        prefix: b"p:".to_vec(),
        read: true,
        write: false,
        script: false,
        replica: false,
      },
      ..session(OrgId::new(4), 1, RespVersion::Resp2)
    };
    assert_eq!(run(&store, &mut ro, "LCS p:a p:b LEN\r\n").await?, ":1\r\n");

    let mut replica = Session {
      access: Access {
        prefix: b"p:".to_vec(),
        read: true,
        write: false,
        script: false,
        replica: true,
      },
      ..session(OrgId::new(4), 1, RespVersion::Resp2)
    };
    assert_eq!(
      run(&store, &mut replica, "LCS p:a p:b LEN\r\n").await?,
      ":0\r\n"
    );

    // Write-only session without read grant is denied.
    let mut wo = Session {
      access: Access {
        prefix: b"p:".to_vec(),
        read: false,
        write: true,
        script: false,
        replica: false,
      },
      ..session(OrgId::new(4), 1, RespVersion::Resp2)
    };
    assert_eq!(run(&store, &mut wo, "LCS p:a p:b\r\n").await?, DENIED_ERR);
    TestResult::Ok(())
  })
}

#[test]
fn lcs_enforces_budgets_and_cooperative_abort() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(5), 1, RespVersion::Resp2);

    // 4096 * 4096 fits cell limit but exceeds the 2 MiB backtrack table budget.
    let big_4096 = vec![b'a'; 4096];
    let mut setup = resp_cmd(&[b"MSET", b"p:b1", &big_4096, b"p:b2", &big_4096]);
    assert_eq!(run_bytes(&store, &mut s, &setup).await?, b"+OK\r\n");
    assert_eq!(
      run(&store, &mut s, "LCS p:b1 p:b2\r\n").await?,
      MEM_BUDGET_ERR
    );
    assert_eq!(
      run(&store, &mut s, "LCS p:b1 p:b2 IDX\r\n").await?,
      MEM_BUDGET_ERR
    );
    // Rolling-row LEN uses only ~16 KiB and succeeds for 4096 * 4096.
    assert_eq!(
      run(&store, &mut s, "LCS p:b1 p:b2 LEN\r\n").await?,
      ":4096\r\n"
    );

    // 4200 * 4200 exceeds the 16M DP cell budget even in LEN mode.
    let big_4200 = vec![b'a'; 4200];
    setup = resp_cmd(&[b"MSET", b"p:c1", &big_4200, b"p:c2", &big_4200]);
    assert_eq!(run_bytes(&store, &mut s, &setup).await?, b"+OK\r\n");
    assert_eq!(
      run(&store, &mut s, "LCS p:c1 p:c2 LEN\r\n").await?,
      CELL_BUDGET_ERR
    );

    // Pre-aborted token cancels LCS cleanly before executing DP loops.
    let (tx, _rx) = anydb_usage::channel_pair(1);
    let meter = Meter::new(tx.sink());
    let mut out = LocalBufMut::new();
    let abort = AbortSource::new();
    abort.abort();
    let raw = b"LCS p:b1 p:b2 LEN\r\n";
    assert_eq!(
      s.pipeline(&store, &meter, raw, &mut out, &abort.token())
        .await?,
      raw.len()
    );
    assert_eq!(out.as_slice(), ABORTED_ERR.as_bytes());
    TestResult::Ok(())
  })
}

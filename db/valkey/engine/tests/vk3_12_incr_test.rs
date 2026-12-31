//! Integration tests for `VK3_12`: `DECRBY`, `INCRBYFLOAT` and `INCREX`.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_mock_kv::MemKvStore;
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{Checkpoint, Receiver},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const FLOAT_ERR: &str = "-ERR value is not a valid float\r\n";
const NAN_INF_ERR: &str = "-ERR increment would produce NaN or Infinity\r\n";
const BOUNDS_ERR: &str = "-ERR lower bound cannot be greater than upper bound\r\n";
const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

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
    version: RespVersion::Resp2,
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

fn parse_pttl(reply: &str) -> Result<i64, Box<dyn Error>> {
  let body = reply
    .strip_prefix(':')
    .and_then(|s| s.strip_suffix("\r\n"))
    .ok_or("expected integer reply")?;
  Ok(body.parse()?)
}

fn write_at(offset: u64, args: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    arg_li: args.iter().map(|arg| arg.to_vec()).collect(),
    offset: Some(offset),
  })
}

#[test]
fn decrby_covers_missing_ttl_wrongtype_and_i64_min_overflow() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(1);
    let mut s = session(org, 1, RespVersion::Resp2);

    assert_eq!(
      run(&store, &mut s, "DECRBY p:miss 7\r\nGET p:miss\r\n").await?,
      ":-7\r\n$2\r\n-7\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "DECRBY p:miss -10\r\n").await?,
      ":3\r\n"
    );

    // Existing TTL must be preserved on DECRBY and rejected overflows must leave value/TTL intact.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:ttl 10 PX 60000\r\nDECRBY p:ttl 4\r\n"
      )
      .await?,
      "+OK\r\n:6\r\n"
    );
    let pttl = parse_pttl(&run(&store, &mut s, "PTTL p:ttl\r\n").await?)?;
    assert!(pttl > 0 && pttl <= 60_000, "unexpected pttl: {pttl}");

    // Expired key starts from 0 with no expiry.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:exp 99 PXAT 1\r\nDECRBY p:exp 5\r\nPTTL p:exp\r\n"
      )
      .await?,
      "+OK\r\n:-5\r\n:-1\r\n"
    );

    // `i64::MIN` negation overflow: `0 - i64::MIN` overflows, `-1 - i64::MIN == i64::MAX`.
    assert_eq!(run(&store, &mut s, "SET p:z 0\r\n").await?, "+OK\r\n");
    assert_eq!(
      run(&store, &mut s, "DECRBY p:z -9223372036854775808\r\n").await?,
      INTEGER_ERR
    );
    assert_eq!(run(&store, &mut s, "GET p:z\r\n").await?, "$1\r\n0\r\n");
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:m1 -1\r\nDECRBY p:m1 -9223372036854775808\r\n"
      )
      .await?,
      "+OK\r\n:9223372036854775807\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:min -9223372036854775808\r\nDECRBY p:min 1\r\n"
      )
      .await?,
      format!("+OK\r\n{INTEGER_ERR}")
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:max 9223372036854775807\r\nDECRBY p:max -1\r\n"
      )
      .await?,
      format!("+OK\r\n{INTEGER_ERR}")
    );

    // Wrongtype, non-canonical integer, and arity errors.
    assert_eq!(
      run(&store, &mut s, "HSET p:h f 1\r\nDECRBY p:h 1\r\n").await?,
      format!(":1\r\n{WRONGTYPE_ERR}")
    );
    assert_eq!(
      run(&store, &mut s, "DECRBY p:bad 1.5\r\n").await?,
      INTEGER_ERR
    );
    assert_eq!(
      run(&store, &mut s, "DECRBY p:bad +1\r\n").await?,
      INTEGER_ERR
    );
    assert_eq!(
      run(&store, &mut s, "DECRBY p:bad 01\r\n").await?,
      INTEGER_ERR
    );
    assert_eq!(
      run(&store, &mut s, "DECRBY p:bad -0\r\n").await?,
      INTEGER_ERR
    );
    assert_eq!(run(&store, &mut s, "DECRBY p:bad\r\n").await?, SYNTAX_ERR);
    Ok(())
  })
}

#[test]
fn incrbyfloat_handles_formatting_whitespace_nonfinite_and_ttl() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(1);
    let mut s = session(org, 1, RespVersion::Resp3);

    // Returns bulk string even under RESP3; strips trailing zeros and normalizes `-0`.
    assert_eq!(
      run(&store, &mut s, "INCRBYFLOAT p:f 1.50\r\n").await?,
      "$3\r\n1.5\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "INCRBYFLOAT p:f 3.50\r\n").await?,
      "$1\r\n5\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "INCRBYFLOAT p:f -5\r\n").await?,
      "$1\r\n0\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "INCRBYFLOAT p:neg -0.0\r\nGET p:neg\r\n").await?,
      "$1\r\n0\r\n$1\r\n0\r\n"
    );

    // Extreme small/large finite values format without scientific notation.
    assert_eq!(
      run(&store, &mut s, "INCRBYFLOAT p:tiny 1e-10\r\n").await?,
      "$12\r\n0.0000000001\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "INCRBYFLOAT p:huge 1e20\r\n").await?,
      "$21\r\n100000000000000000000\r\n"
    );

    // Reject NaN, inf, -inf, +inf, NUL bytes and leading/trailing whitespace.
    for bad_ws in [
      b" 1.5".as_slice(),
      b"1.5 ",
      b"\t1",
      b"1\n",
      b"1\0.5",
      b"1.5\0",
      b"",
      b"nan",
    ] {
      let cmd = resp_cmd(&[b"INCRBYFLOAT", b"p:ws", bad_ws]);
      assert_eq!(
        String::from_utf8(run_bytes(&store, &mut s, &cmd).await?)?,
        FLOAT_ERR
      );
    }
    for non_finite in [b"inf".as_slice(), b"-inf", b"+inf", b"1e309"] {
      let cmd = resp_cmd(&[b"INCRBYFLOAT", b"p:nf", non_finite]);
      assert_eq!(
        String::from_utf8(run_bytes(&store, &mut s, &cmd).await?)?,
        NAN_INF_ERR
      );
    }

    // Overflow on addition leaves stored value and TTL intact.
    assert_eq!(
      run(&store, &mut s, "SET p:big 1e308 PX 60000\r\n").await?,
      "+OK\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "INCRBYFLOAT p:big 1e308\r\n").await?,
      NAN_INF_ERR
    );
    assert_eq!(
      run(&store, &mut s, "GET p:big\r\n").await?,
      "$5\r\n1e308\r\n"
    );
    let pttl = parse_pttl(&run(&store, &mut s, "PTTL p:big\r\n").await?)?;
    assert!(pttl > 0 && pttl <= 60_000, "unexpected pttl: {pttl}");

    // Expired key starts from 0 with no expiry; wrongtype rejected.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:exp 12.5 PXAT 1\r\nINCRBYFLOAT p:exp 2.25\r\nPTTL p:exp\r\n"
      )
      .await?,
      "+OK\r\n$4\r\n2.25\r\n:-1\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "SADD p:s a\r\nINCRBYFLOAT p:s 1.5\r\n").await?,
      format!(":1\r\n{WRONGTYPE_ERR}")
    );
    assert_eq!(
      run(&store, &mut s, "INCRBYFLOAT p:s\r\n").await?,
      SYNTAX_ERR
    );
    Ok(())
  })
}

#[test]
fn increx_covers_nx_xx_ttl_enx_bounds_and_saturate() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(1);
    let mut s = session(org, 1, RespVersion::Resp3);

    // Default increment is BYINT 1.
    assert_eq!(
      run(&store, &mut s, "INCREX p:d\r\n").await?,
      "*2\r\n:1\r\n:1\r\n"
    );
    // NX skips existing key without changing value or TTL.
    assert_eq!(
      run(&store, &mut s, "INCREX p:d NX EX 60\r\nPTTL p:d\r\n").await?,
      "*2\r\n:1\r\n:0\r\n:-1\r\n"
    );
    // XX skips missing key without creating it (typed zero applied delta).
    assert_eq!(
      run(&store, &mut s, "INCREX p:miss XX EX 60\r\nGET p:miss\r\n").await?,
      "*2\r\n$-1\r\n:0\r\n$-1\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "INCREX p:missf XX BYFLOAT 1.5 EX 60\r\nGET p:missf\r\n"
      )
      .await?,
      "*2\r\n$-1\r\n,0\r\n$-1\r\n"
    );
    // NX on non-integer string returns INTEGER_ERR; on wrongtype returns WRONGTYPE_ERR.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:str abc\r\nINCREX p:str NX EX 60\r\nGET p:str\r\n"
      )
      .await?,
      format!("+OK\r\n{INTEGER_ERR}$3\r\nabc\r\n")
    );
    assert_eq!(
      run(&store, &mut s, "HSET p:ht f 1\r\nINCREX p:ht NX EX 60\r\n").await?,
      format!(":1\r\n{WRONGTYPE_ERR}")
    );
    // NX creates missing key with EX; ENX preserves existing TTL on later increment.
    assert_eq!(
      run(&store, &mut s, "INCREX p:win NX EX 60\r\n").await?,
      "*2\r\n:1\r\n:1\r\n"
    );
    let first_ttl = parse_pttl(&run(&store, &mut s, "PTTL p:win\r\n").await?)?;
    assert!(first_ttl > 0 && first_ttl <= 60_000);
    assert_eq!(
      run(&store, &mut s, "INCREX p:win EX 600 ENX BYINT 2\r\n").await?,
      "*2\r\n:3\r\n:2\r\n"
    );
    let kept_ttl = parse_pttl(&run(&store, &mut s, "PTTL p:win\r\n").await?)?;
    assert!(kept_ttl <= 60_000, "ENX overwrote existing TTL: {kept_ttl}");

    // PERSIST removes TTL; ENX then applies TTL on persistent key.
    assert_eq!(
      run(
        &store,
        &mut s,
        "INCREX p:win PERSIST BYINT 0\r\nPTTL p:win\r\n"
      )
      .await?,
      "*2\r\n:3\r\n:0\r\n:-1\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "INCREX p:win PX 30000 ENX\r\n").await?,
      "*2\r\n:4\r\n:1\r\n"
    );
    let set_ttl = parse_pttl(&run(&store, &mut s, "PTTL p:win\r\n").await?)?;
    assert!(set_ttl > 0 && set_ttl <= 30_000);

    // ENX treats an expired key as missing and applies the new TTL.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:expt 99 PXAT 1\r\nINCREX p:expt EX 45 ENX BYINT 3\r\n"
      )
      .await?,
      "+OK\r\n*2\r\n:3\r\n:3\r\n"
    );
    let enx_exp_ttl = parse_pttl(&run(&store, &mut s, "PTTL p:expt\r\n").await?)?;
    assert!(
      enx_exp_ttl > 0 && enx_exp_ttl <= 45_000,
      "ttl: {enx_exp_ttl}"
    );

    // Future EXAT sets TTL; past EXAT/PXAT deletes key after applying increment.
    let future_exat = (now_ms() / 1000) + 120;
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!("INCREX p:exat EXAT {future_exat} BYINT 4\r\n")
      )
      .await?,
      "*2\r\n:4\r\n:4\r\n"
    );
    let exat_ttl = parse_pttl(&run(&store, &mut s, "PTTL p:exat\r\n").await?)?;
    assert!(exat_ttl > 0 && exat_ttl <= 125_000, "exat ttl: {exat_ttl}");
    assert_eq!(
      run(
        &store,
        &mut s,
        "INCREX p:past_ex EXAT 1 BYINT 2\r\nGET p:past_ex\r\n"
      )
      .await?,
      "*2\r\n:2\r\n:2\r\n$-1\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "INCREX p:past PXAT 1 BYINT 5\r\nGET p:past\r\n"
      )
      .await?,
      "*2\r\n:5\r\n:5\r\n$-1\r\n"
    );

    // Issue example: `INCREX k BYINT 2 UBOUND 9 SATURATE`.
    assert_eq!(
      run(&store, &mut s, "SET p:cap 8 PX 60000\r\n").await?,
      "+OK\r\n"
    );
    // Without SATURATE: rejected, value and TTL unchanged, applied == 0.
    assert_eq!(
      run(&store, &mut s, "INCREX p:cap BYINT 2 UBOUND 9 PERSIST\r\n").await?,
      "*2\r\n:8\r\n:0\r\n"
    );
    let cap_ttl = parse_pttl(&run(&store, &mut s, "PTTL p:cap\r\n").await?)?;
    assert!(cap_ttl > 0 && cap_ttl <= 60_000);
    // With SATURATE: clamped to 9, applied == 1.
    assert_eq!(
      run(&store, &mut s, "INCREX p:cap BYINT 2 UBOUND 9 SATURATE\r\n").await?,
      "*2\r\n:9\r\n:1\r\n"
    );
    // Lower bound reject and saturate.
    assert_eq!(
      run(&store, &mut s, "INCREX p:cap BYINT -20 LBOUND 2\r\n").await?,
      "*2\r\n:9\r\n:0\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "INCREX p:cap BYINT -20 LBOUND 2 SATURATE\r\n"
      )
      .await?,
      "*2\r\n:2\r\n:-7\r\n"
    );

    // Overflow without explicit bounds: error without SATURATE, clamp with SATURATE.
    assert_eq!(
      run(&store, &mut s, "SET p:ov 9223372036854775800\r\n").await?,
      "+OK\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "INCREX p:ov BYINT 100\r\n").await?,
      INTEGER_ERR
    );
    assert_eq!(
      run(&store, &mut s, "INCREX p:ov BYINT 100 SATURATE\r\n").await?,
      "*2\r\n:9223372036854775807\r\n:7\r\n"
    );

    // Option order independence with BYFLOAT and bounds (RESP3 doubles).
    assert_eq!(
      run(
        &store,
        &mut s,
        "INCREX p:fl LBOUND 0 UBOUND 5 BYFLOAT 3.5 SATURATE EX 60\r\n"
      )
      .await?,
      "*2\r\n,3.5\r\n,3.5\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "INCREX p:fl BYFLOAT 4 UBOUND 5\r\n").await?,
      "*2\r\n,3.5\r\n,0\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "INCREX p:fl BYFLOAT 4 UBOUND 5 SATURATE\r\nGET p:fl\r\n"
      )
      .await?,
      "*2\r\n,5\r\n,1.5\r\n$1\r\n5\r\n"
    );
    // Float overflow: error without bounds/SATURATE, reject with explicit bound, clamp with SATURATE.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:fov 1e308\r\nINCREX p:fov BYFLOAT 1e308\r\n"
      )
      .await?,
      format!("+OK\r\n{NAN_INF_ERR}")
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:fb 10\r\nINCREX p:fb BYFLOAT 1e308 UBOUND 100\r\nGET p:fb\r\n"
      )
      .await?,
      "+OK\r\n*2\r\n,10\r\n,0\r\n$2\r\n10\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "INCREX p:fb BYFLOAT 1e308 UBOUND 100 SATURATE\r\nGET p:fb\r\n"
      )
      .await?,
      "*2\r\n,100\r\n,90\r\n$3\r\n100\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "INCREX p:fb BYFLOAT -1e308 LBOUND -10 SATURATE\r\nGET p:fb\r\n"
      )
      .await?,
      "*2\r\n,-10\r\n,-110\r\n$3\r\n-10\r\n"
    );
    // Unbounded float overflow with SATURATE clamps to finite `f64::MAX` / `f64::MIN`.
    let sat_max = run(&store, &mut s, "INCREX p:fov BYFLOAT 1e308 SATURATE\r\n").await?;
    assert!(
      sat_max.starts_with("*2\r\n,"),
      "unexpected reply: {sat_max}"
    );
    let got_max: f64 = run(&store, &mut s, "GET p:fov\r\n")
      .await?
      .lines()
      .nth(1)
      .ok_or("missing bulk body")?
      .parse()?;
    assert_eq!(got_max, f64::MAX);
    assert_eq!(
      run(&store, &mut s, "SET p:fmin -1e308\r\n").await?,
      "+OK\r\n"
    );
    let sat_min = run(&store, &mut s, "INCREX p:fmin BYFLOAT -1e308 SATURATE\r\n").await?;
    assert!(
      sat_min.starts_with("*2\r\n,-"),
      "unexpected reply: {sat_min}"
    );
    let got_min: f64 = run(&store, &mut s, "GET p:fmin\r\n")
      .await?
      .lines()
      .nth(1)
      .ok_or("missing bulk body")?
      .parse()?;
    assert_eq!(got_min, f64::MIN);

    // Invalid option combinations.
    for bad in [
      "INCREX p:x NX XX\r\n",
      "INCREX p:x EX 10 PX 10\r\n",
      "INCREX p:x EX 10 PERSIST\r\n",
      "INCREX p:x ENX\r\n",
      "INCREX p:x ENX PERSIST\r\n",
      "INCREX p:x BYINT 1 BYFLOAT 1.5\r\n",
      "INCREX p:x SATURATE SATURATE\r\n",
      "INCREX p:x UNKNOWN\r\n",
      "INCREX p:x EX\r\n",
    ] {
      assert_eq!(run(&store, &mut s, bad).await?, SYNTAX_ERR, "cmd: {bad}");
    }
    assert_eq!(
      run(&store, &mut s, "INCREX p:x EX 0\r\n").await?,
      INTEGER_ERR
    );
    assert_eq!(
      run(&store, &mut s, "INCREX p:x LBOUND 10 UBOUND 5\r\n").await?,
      BOUNDS_ERR
    );
    assert_eq!(
      run(&store, &mut s, "INCREX p:x LBOUND 1.5 BYINT 1\r\n").await?,
      INTEGER_ERR
    );
    assert_eq!(
      run(&store, &mut s, "INCREX p:x BYFLOAT inf\r\n").await?,
      NAN_INF_ERR
    );
    assert_eq!(
      run(&store, &mut s, "INCREX p:x BYFLOAT nan\r\n").await?,
      FLOAT_ERR
    );
    Ok(())
  })
}

#[test]
fn replica_replay_matches_primary_bytes_and_commits_checkpoint() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let primary = MemKvStore::new();
    let replica = MemKvStore::new();
    let org = OrgId::new(9);
    let mut ps = session(org, 1, RespVersion::Resp2);
    ps.access.prefix.clear();
    let future_ms = now_ms() + 120_000;
    let future_s = future_ms.to_string();

    let cmds: Vec<Vec<&[u8]>> = vec![
      vec![b"DECRBY", b"d", b"5"],
      vec![b"INCRBYFLOAT", b"f", b"1.2500"],
      vec![b"INCRBYFLOAT", b"f", b"0.75"],
      vec![
        b"INCREX",
        b"x",
        b"PXAT",
        future_s.as_bytes(),
        b"BYINT",
        b"7",
        b"UBOUND",
        b"5",
        b"SATURATE",
      ],
      vec![b"INCREX", b"y", b"BYFLOAT", b"2.50", b"UBOUND", b"10"],
    ];

    let mut actions = Vec::with_capacity(cmds.len());
    let mut offset = 0_u64;
    for args in &cmds {
      let wire = resp_cmd(args);
      run_bytes(&primary, &mut ps, &wire).await?;
      offset += 10;
      actions.push(write_at(offset, args));
    }

    let pos = ReplPos::new([b'a'; 40], 0);
    let mut rx = Receiver::open_for(&replica, org, 1, "primary:6379").await?;
    rx.apply(vec![Action::FullResync(pos), Action::Streaming], 0)
      .await?;
    rx.apply(actions, offset).await?;

    let mut rs = replica_session(org, 1);
    for key_name in ["d", "f", "x", "y"] {
      let cmd = format!("GET {key_name}\r\n");
      let p_val = run(&primary, &mut ps, &cmd).await?;
      let r_val = run(&replica, &mut rs, &cmd).await?;
      assert_eq!(r_val, p_val, "mismatch for key {key_name}");
    }
    let pttl = parse_pttl(&run(&replica, &mut rs, "PTTL x\r\n").await?)?;
    assert!(
      pttl > 0 && pttl <= 120_000,
      "unexpected replica pttl: {pttl}"
    );

    let cp = Checkpoint::load_for(&replica, org, 1, "primary:6379")
      .await?
      .ok_or("missing checkpoint")?;
    assert_eq!(cp.pos.offset, offset);

    // Failed replay batch must roll back both key mutation and checkpoint offset.
    let bad_offset = offset + 20;
    let err = rx
      .apply(
        vec![
          write_at(offset + 10, &[b"DECRBY", b"rolled_back", b"3"]),
          write_at(bad_offset, &[b"INCREX", b"rolled_back", b"ENX"]),
        ],
        bad_offset,
      )
      .await;
    assert!(err.is_err());
    assert_eq!(
      run(&replica, &mut rs, "GET rolled_back\r\n").await?,
      "$-1\r\n"
    );
    let cp_after = Checkpoint::load_for(&replica, org, 1, "primary:6379")
      .await?
      .ok_or("missing checkpoint after rollback")?;
    assert_eq!(cp_after.pos.offset, offset);
    Ok(())
  })
}

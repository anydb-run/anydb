//! Integration tests for `VK3_25`: `SISMEMBER [XX]`, `SMISMEMBER`, `SMOVE`,
//! `SPOP`, `SRANDMEMBER`, `SSCAN`, including ACL checks, TTL preservation,
//! prefix-overlapping `\0` cursor paging, and replication replay.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{Checkpoint, Receiver},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::{HashSet, HashSetExt};

type TestResult = Result<(), Box<dyn Error>>;

fn session(prefix: &[u8]) -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation: 1,
    db: 0,
    access: Access {
      prefix: prefix.to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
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
  sess: &mut Session,
  raw: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    sess
      .pipeline(store, &meter, raw, &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(out.as_slice().to_vec())
}

async fn run_text<K: KvStore>(
  store: &K,
  sess: &mut Session,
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

type BulkList = Vec<Vec<u8>>;
type ScanReply = (Vec<u8>, BulkList);

fn parse_bulk_array(raw: &[u8]) -> Result<BulkList, Box<dyn Error>> {
  let mut pos = 0_usize;
  if raw.get(pos) != Some(&b'*') {
    return Err("expected array reply".into());
  }
  pos += 1;
  let count_bytes = parse_crlf(raw, &mut pos)?;
  let count = str::from_utf8(&count_bytes)?.parse::<usize>()?;
  let mut items = Vec::with_capacity(count);
  for _ in 0..count {
    items.push(parse_bulk(raw, &mut pos)?);
  }
  if pos != raw.len() {
    return Err("trailing bytes after array".into());
  }
  Ok(items)
}

fn parse_scan_reply(raw: &[u8]) -> Result<ScanReply, Box<dyn Error>> {
  let mut pos = 0_usize;
  if raw.get(pos) != Some(&b'*') {
    return Err("expected scan outer array".into());
  }
  pos += 1;
  let outer = parse_crlf(raw, &mut pos)?;
  if outer != b"2" {
    return Err("expected 2-element scan reply".into());
  }
  let cursor = parse_bulk(raw, &mut pos)?;
  if raw.get(pos) != Some(&b'*') {
    return Err("expected scan items array".into());
  }
  pos += 1;
  let count_bytes = parse_crlf(raw, &mut pos)?;
  let count = str::from_utf8(&count_bytes)?.parse::<usize>()?;
  let mut items = Vec::with_capacity(count);
  for _ in 0..count {
    items.push(parse_bulk(raw, &mut pos)?);
  }
  if pos != raw.len() {
    return Err("trailing bytes after scan reply".into());
  }
  Ok((cursor, items))
}

fn parse_pttl(raw: &str) -> Result<i64, Box<dyn Error>> {
  let body = raw
    .strip_prefix(':')
    .and_then(|s| s.strip_suffix("\r\n"))
    .ok_or("expected integer reply")?;
  Ok(body.parse::<i64>()?)
}

fn write_action(offset: u64, arg_li: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: arg_li.iter().map(|part| part.to_vec()).collect(),
  })
}

#[test]
fn sismember_xx_and_smismember_preserve_existence_and_order() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(b"p:");

    // Missing key: without XX returns 0, with XX returns -1 (case-insensitive).
    assert_eq!(
      run_text(
        &store,
        &mut s,
        "SISMEMBER p:miss a\r\nSISMEMBER p:miss a XX\r\nSISMEMBER p:miss a xx\r\n\
         SISMEMBER p:miss a extra\r\nSISMEMBER p:miss\r\n",
      )
      .await?,
      ":0\r\n:-1\r\n:-1\r\n-ERR syntax error\r\n-ERR syntax error\r\n"
    );

    // Existing set: member -> 1, non-member -> 0 (with or without XX).
    assert_eq!(
      run_text(
        &store,
        &mut s,
        "SADD p:s a b\r\nSISMEMBER p:s a XX\r\nSISMEMBER p:s c XX\r\n\
         SISMEMBER p:s c\r\nSISMEMBER p:s a extra\r\n",
      )
      .await?,
      ":2\r\n:1\r\n:0\r\n:0\r\n-ERR syntax error\r\n"
    );

    // WRONGTYPE on non-set key.
    assert_eq!(
      run_text(&store, &mut s, "SET p:str v\r\n").await?,
      "+OK\r\n"
    );
    assert!(
      run_text(&store, &mut s, "SISMEMBER p:str a XX\r\n")
        .await?
        .starts_with("-WRONGTYPE ")
    );
    assert!(
      run_text(&store, &mut s, "SMISMEMBER p:str a b\r\n")
        .await?
        .starts_with("-WRONGTYPE ")
    );

    // SMISMEMBER missing key, duplicates, and request-order preservation.
    assert_eq!(
      run_text(
        &store,
        &mut s,
        "SMISMEMBER p:miss a b a\r\n\
         SMISMEMBER p:s c a b a missing b\r\n",
      )
      .await?,
      "*3\r\n:0\r\n:0\r\n:0\r\n\
       *6\r\n:0\r\n:1\r\n:1\r\n:1\r\n:0\r\n:1\r\n"
    );

    // Large SMISMEMBER (>1024 unique members) exercises batch_get chunking.
    let mut add_parts: Vec<Vec<u8>> = vec![b"SADD".to_vec(), b"p:big".to_vec()];
    for i in 0..600_u32 {
      add_parts.push(format!("m{i:04}").into_bytes());
    }
    let add_refs: Vec<&[u8]> = add_parts.iter().map(Vec::as_slice).collect();
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&add_refs)).await?,
      b":600\r\n"
    );
    let mut query_parts: Vec<Vec<u8>> = vec![b"SMISMEMBER".to_vec(), b"p:big".to_vec()];
    let mut expected = format!("*{}\r\n", 1200).into_bytes();
    for i in 0..1200_u32 {
      query_parts.push(format!("m{i:04}").into_bytes());
      expected.extend_from_slice(if i < 600 { b":1\r\n" } else { b":0\r\n" });
    }
    let query_refs: Vec<&[u8]> = query_parts.iter().map(Vec::as_slice).collect();
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&query_refs)).await?,
      expected
    );

    // Binary and empty members.
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"SADD", b"p:bin", b"", b"a\0b"]),
      )
      .await?,
      b":2\r\n"
    );
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"SMISMEMBER", b"p:bin", b"", b"a", b"a\0b", b"a\0"]),
      )
      .await?,
      b"*4\r\n:1\r\n:0\r\n:1\r\n:0\r\n"
    );

    TestResult::Ok(())
  })
}

#[test]
fn smove_handles_acl_wrongtype_same_key_ttl_and_empty_cleanup() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(b"p:");

    assert_eq!(
      run_text(
        &store,
        &mut s,
        "SADD p:src a b\r\nSADD p:dst x\r\nPEXPIRE p:src 60000\r\nPEXPIRE p:dst 60000\r\n\
         SET p:str v\r\n",
      )
      .await?,
      ":2\r\n:1\r\n:1\r\n:1\r\n+OK\r\n"
    );

    // Unauthorized destination key must fail with NOPERM and leave source untouched.
    assert!(
      run_text(&store, &mut s, "SMOVE p:src q:dst a\r\n")
        .await?
        .starts_with("-NOPERM ")
    );
    assert_eq!(
      run_text(&store, &mut s, "SMOVE q:src p:dst a\r\n").await?,
      "-NOPERM access denied\r\n"
    );
    assert_eq!(
      run_text(&store, &mut s, "SISMEMBER p:src a\r\n").await?,
      ":1\r\n"
    );

    // WRONGTYPE on destination must not mutate source.
    assert!(
      run_text(&store, &mut s, "SMOVE p:src p:str a\r\n")
        .await?
        .starts_with("-WRONGTYPE ")
    );
    assert!(
      run_text(&store, &mut s, "SMOVE p:src p:str missing\r\n")
        .await?
        .starts_with("-WRONGTYPE ")
    );
    assert!(
      run_text(&store, &mut s, "SMOVE p:str p:dst a\r\n")
        .await?
        .starts_with("-WRONGTYPE ")
    );
    assert_eq!(
      run_text(&store, &mut s, "SCARD p:src\r\nSISMEMBER p:src a\r\n").await?,
      ":2\r\n:1\r\n"
    );

    // Same-key move preserves membership and TTL without deleting the key.
    assert_eq!(
      run_text(
        &store,
        &mut s,
        "SMOVE p:src p:src a\r\nSMOVE p:src p:src missing\r\n\
         SMOVE p:miss p:miss a\r\n",
      )
      .await?,
      ":1\r\n:0\r\n:0\r\n"
    );
    assert!(parse_pttl(&run_text(&store, &mut s, "PTTL p:src\r\n").await?)? > 0);

    // Move to existing destination preserves TTL on both source and destination.
    assert_eq!(
      run_text(&store, &mut s, "SMOVE p:src p:dst a\r\n").await?,
      ":1\r\n"
    );
    assert!(parse_pttl(&run_text(&store, &mut s, "PTTL p:src\r\n").await?)? > 0);
    assert!(parse_pttl(&run_text(&store, &mut s, "PTTL p:dst\r\n").await?)? > 0);
    assert_eq!(
      run_text(
        &store,
        &mut s,
        "SISMEMBER p:src a\r\nSISMEMBER p:dst a\r\nSCARD p:dst\r\n",
      )
      .await?,
      ":0\r\n:1\r\n:2\r\n"
    );

    // Moving the last element removes the source main key.
    assert_eq!(
      run_text(
        &store,
        &mut s,
        "SMOVE p:src p:dst b\r\nEXISTS p:src\r\nSCARD p:dst\r\n",
      )
      .await?,
      ":1\r\n:0\r\n:3\r\n"
    );
    assert!(parse_pttl(&run_text(&store, &mut s, "PTTL p:dst\r\n").await?)? > 0);

    // Move into a missing destination creates it; moving an existing member overwrites nothing.
    assert_eq!(
      run_text(
        &store,
        &mut s,
        "SMOVE p:dst p:new a\r\nSADD p:dst a\r\nSMOVE p:dst p:new a\r\nSCARD p:new\r\n",
      )
      .await?,
      ":1\r\n:1\r\n:1\r\n:1\r\n"
    );

    // Missing source returns 0.
    assert_eq!(
      run_text(&store, &mut s, "SMOVE p:nope p:dst a\r\n").await?,
      ":0\r\n"
    );

    TestResult::Ok(())
  })
}

#[test]
fn spop_and_srandmember_enforce_counts_uniqueness_ttl_and_cleanup() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(b"p:");

    // Missing key and invalid counts.
    assert_eq!(
      run_text(
        &store,
        &mut s,
        "SPOP p:miss\r\nSPOP p:miss 0\r\nSPOP p:miss 3\r\n\
         SRANDMEMBER p:miss\r\nSRANDMEMBER p:miss 0\r\n\
         SRANDMEMBER p:miss 3\r\nSRANDMEMBER p:miss -3\r\n",
      )
      .await?,
      "$-1\r\n*0\r\n*0\r\n$-1\r\n*0\r\n*0\r\n*0\r\n"
    );
    assert!(
      run_text(&store, &mut s, "SPOP p:miss -1\r\n")
        .await?
        .starts_with("-ERR value is out of range, must be positive")
    );
    assert_eq!(
      run_text(&store, &mut s, "SET p:str v\r\n").await?,
      "+OK\r\n"
    );
    for cmd in [
      "SPOP p:str\r\n",
      "SPOP p:str 0\r\n",
      "SRANDMEMBER p:str\r\n",
      "SRANDMEMBER p:str 0\r\n",
      "SRANDMEMBER p:str -2\r\n",
    ] {
      assert!(
        run_text(&store, &mut s, cmd)
          .await?
          .starts_with("-WRONGTYPE "),
        "cmd={cmd}"
      );
    }

    assert_eq!(
      run_text(&store, &mut s, "SADD p:r a b c d\r\nPEXPIRE p:r 60000\r\n").await?,
      ":4\r\n:1\r\n"
    );
    let universe: HashSet<Vec<u8>> = [b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]
      .into_iter()
      .collect();

    // SRANDMEMBER single item.
    let single_raw = run_bytes(&store, &mut s, &resp_cmd(&[b"SRANDMEMBER", b"p:r"])).await?;
    let mut pos = 0;
    let single = parse_bulk(&single_raw, &mut pos)?;
    assert!(universe.contains(&single));

    // SRANDMEMBER positive count returns unique items capped to cardinality.
    let pos_raw = run_bytes(&store, &mut s, &resp_cmd(&[b"SRANDMEMBER", b"p:r", b"3"])).await?;
    let pos_items = parse_bulk_array(&pos_raw)?;
    assert_eq!(pos_items.len(), 3);
    let pos_unique: HashSet<Vec<u8>> = pos_items.into_iter().collect();
    assert_eq!(pos_unique.len(), 3);
    assert!(pos_unique.is_subset(&universe));

    let all_raw = run_bytes(&store, &mut s, &resp_cmd(&[b"SRANDMEMBER", b"p:r", b"10"])).await?;
    let all_items: HashSet<Vec<u8>> = parse_bulk_array(&all_raw)?.into_iter().collect();
    assert_eq!(all_items, universe);

    // SRANDMEMBER negative count allows duplicates and returns exact length.
    let neg_raw = run_bytes(&store, &mut s, &resp_cmd(&[b"SRANDMEMBER", b"p:r", b"-12"])).await?;
    let neg_items = parse_bulk_array(&neg_raw)?;
    assert_eq!(neg_items.len(), 12);
    for item in &neg_items {
      assert!(universe.contains(item));
    }

    // i64::MIN must fail cleanly without overflow or panic.
    let min_raw = run_bytes(
      &store,
      &mut s,
      &resp_cmd(&[b"SRANDMEMBER", b"p:r", b"-9223372036854775808"]),
    )
    .await?;
    assert!(min_raw.starts_with(b"-ERR value is out of range"));

    // SPOP count preserves TTL until empty, then deletes the main key.
    let pop1_raw = run_bytes(&store, &mut s, &resp_cmd(&[b"SPOP", b"p:r", b"2"])).await?;
    let pop1 = parse_bulk_array(&pop1_raw)?;
    assert_eq!(pop1.len(), 2);
    let pop1_set: HashSet<Vec<u8>> = pop1.into_iter().collect();
    assert_eq!(pop1_set.len(), 2);
    assert_eq!(run_text(&store, &mut s, "SCARD p:r\r\n").await?, ":2\r\n");
    assert!(parse_pttl(&run_text(&store, &mut s, "PTTL p:r\r\n").await?)? > 0);

    let pop2_raw = run_bytes(&store, &mut s, &resp_cmd(&[b"SPOP", b"p:r"])).await?;
    let mut p2 = 0;
    let pop2_item = parse_bulk(&pop2_raw, &mut p2)?;
    assert!(!pop1_set.contains(&pop2_item));
    assert!(universe.contains(&pop2_item));
    assert_eq!(run_text(&store, &mut s, "SCARD p:r\r\n").await?, ":1\r\n");
    assert!(parse_pttl(&run_text(&store, &mut s, "PTTL p:r\r\n").await?)? > 0);

    let pop3_raw = run_bytes(&store, &mut s, &resp_cmd(&[b"SPOP", b"p:r", b"5"])).await?;
    let pop3 = parse_bulk_array(&pop3_raw)?;
    assert_eq!(pop3.len(), 1);
    assert_eq!(run_text(&store, &mut s, "EXISTS p:r\r\n").await?, ":0\r\n");

    TestResult::Ok(())
  })
}

#[test]
fn sscan_uses_nul_paging_glob_match_and_validates_options() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(b"p:");

    // Invalid cursors and options.
    assert_eq!(
      run_text(&store, &mut s, "SET p:str v\r\n").await?,
      "+OK\r\n"
    );
    for bad in [
      "SSCAN p:miss abc\r\n",
      "SSCAN p:miss -1\r\n",
      "SSCAN p:miss +0\r\n",
      "SSCAN p:miss 01\r\n",
    ] {
      assert_eq!(
        run_text(&store, &mut s, bad).await?,
        "-ERR invalid cursor\r\n",
        "bad={bad}"
      );
    }
    for bad in [
      "SSCAN p:miss 0 MATCH\r\n",
      "SSCAN p:miss 0 COUNT\r\n",
      "SSCAN p:miss 0 COUNT 0\r\n",
      "SSCAN p:miss 0 COUNT -5\r\n",
      "SSCAN p:miss 0 UNKNOWN foo\r\n",
    ] {
      assert_eq!(
        run_text(&store, &mut s, bad).await?,
        "-ERR syntax error\r\n",
        "bad={bad}"
      );
    }
    assert!(
      run_text(&store, &mut s, "SSCAN p:str 0\r\n")
        .await?
        .starts_with("-WRONGTYPE ")
    );
    assert_eq!(
      run_text(&store, &mut s, "SSCAN p:miss 0\r\n").await?,
      "*2\r\n$1\r\n0\r\n*0\r\n"
    );

    // Prefix-overlapping NUL members must never be skipped across COUNT 1 pages.
    let expected_li: Vec<&[u8]> = vec![b"a", b"a\0", b"a\0\0", b"a\x01", b"b"];
    let mut add_parts = vec![b"SADD".as_slice(), b"p:nul"];
    add_parts.extend_from_slice(&expected_li);
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&add_parts)).await?,
      b":5\r\n"
    );
    let mut cursor = b"0".to_vec();
    let mut collected = HashSet::new();
    let mut steps = 0_usize;
    loop {
      steps += 1;
      assert!(steps <= 10, "sscan did not terminate");
      let raw = run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"SSCAN", b"p:nul", &cursor, b"COUNT", b"1"]),
      )
      .await?;
      let (next, items) = parse_scan_reply(&raw)?;
      for item in items {
        collected.insert(item);
      }
      if next == b"0" {
        break;
      }
      cursor = next;
    }
    let expected_set: HashSet<Vec<u8>> = expected_li.into_iter().map(<[u8]>::to_vec).collect();
    assert_eq!(collected, expected_set);

    // MATCH glob filtering across pages.
    assert_eq!(
      run_text(
        &store,
        &mut s,
        "SADD p:pat user:1 user:2 item:1 user:3 item:2\r\n",
      )
      .await?,
      ":5\r\n"
    );
    let mut cursor = b"0".to_vec();
    let mut matched = HashSet::new();
    loop {
      let raw = run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[
          b"SSCAN", b"p:pat", &cursor, b"MATCH", b"user:*", b"COUNT", b"2",
        ]),
      )
      .await?;
      let (next, items) = parse_scan_reply(&raw)?;
      for item in items {
        matched.insert(item);
      }
      if next == b"0" {
        break;
      }
      cursor = next;
    }
    let expected_match: HashSet<Vec<u8>> =
      [b"user:1".to_vec(), b"user:2".to_vec(), b"user:3".to_vec()]
        .into_iter()
        .collect();
    assert_eq!(matched, expected_match);

    TestResult::Ok(())
  })
}

#[test]
fn replica_replays_smove_and_srem_atomically_with_checkpoint() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(9);
    let pos = ReplPos::new([b'b'; 40], 10);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(vec![Action::FullResync(pos), Action::Streaming], 10)
      .await?;
    rx.apply(
      vec![
        write_action(20, &[b"SADD", b"src", b"a", b"b"]),
        write_action(30, &[b"SMOVE", b"src", b"dst", b"a"]),
        // Upstream Valkey propagates SPOP as SREM.
        write_action(40, &[b"SREM", b"src", b"b"]),
      ],
      40,
    )
    .await?;
    let cp = rx.checkpoint().ok_or("missing checkpoint")?;
    assert_eq!(cp.pos.offset, 40);
    assert_eq!(Checkpoint::load(&store, org).await?, Some(cp));

    let mut read_s = Session {
      org,
      resource: DatabaseId::new(1),
      user: UserId::new(2),
      generation: cp.generation,
      db: 0,
      access: Access {
        read: true,
        write: true,
        replica: true,
        ..Default::default()
      },
      scripts: ScriptStore::new(),
      version: Default::default(),
    };
    assert_eq!(
      run_text(
        &store,
        &mut read_s,
        "EXISTS src\r\nSISMEMBER dst a XX\r\nSCARD dst\r\n",
      )
      .await?,
      ":0\r\n:1\r\n:1\r\n"
    );

    TestResult::Ok(())
  })
}

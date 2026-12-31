use std::{
  error::Error,
  io::{self, Write},
  time::Instant,
};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_valkey_engine::{Access, Meter, Session};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::fnv1a64;

type TestResult = Result<(), Box<dyn Error>>;

fn session() -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation: 1,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: false,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
  }
}

async fn run(
  store: &MemKvStore,
  session: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    session
      .pipeline(store, &meter, raw.as_bytes(), &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(str::from_utf8(out.as_slice())?.to_owned())
}

#[test]
fn hash_commands_keep_field_order_and_delete_empty_key() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "HSET p:h f1 v1 f2 v2\r\nHGET p:h f1\r\nHGETALL p:h\r\n\
       HSET p:h f1 v1b\r\nHLEN p:h\r\nHDEL p:h f1 f2\r\nHGET p:h f1\r\nHLEN p:h\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      ":2\r\n$2\r\nv1\r\n*4\r\n$2\r\nf1\r\n$2\r\nv1\r\n$2\r\nf2\r\n$2\r\nv2\r\n\
       :0\r\n:2\r\n:2\r\n$-1\r\n:0\r\n"
    );
    assert_eq!(run(&store, &mut s, "EXISTS p:h\r\n").await?, ":0\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn list_commands_preserve_push_and_pop_order() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "LPUSH p:l a b\r\nLRANGE p:l 0 -1\r\nRPUSH p:l c\r\nLLEN p:l\r\n\
       LPOP p:l\r\nRPOP p:l\r\nLRANGE p:l -1 -1\r\nRPOP p:l\r\nLPOP p:l\r\nLLEN p:l\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      ":2\r\n*2\r\n$1\r\nb\r\n$1\r\na\r\n:3\r\n:3\r\n$1\r\nb\r\n$1\r\nc\r\n\
       *1\r\n$1\r\na\r\n$1\r\na\r\n$-1\r\n:0\r\n"
    );
    assert_eq!(run(&store, &mut s, "EXISTS p:l\r\n").await?, ":0\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn set_commands_deduplicate_members_and_delete_empty_key() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "SADD p:s a b a\r\nSCARD p:s\r\nSISMEMBER p:s a\r\nSISMEMBER p:s c\r\n\
       SMEMBERS p:s\r\nSREM p:s a x\r\nSREM p:s b\r\nSCARD p:s\r\nSMEMBERS p:s\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      ":2\r\n:2\r\n:1\r\n:0\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n:1\r\n:1\r\n:0\r\n*0\r\n"
    );
    assert_eq!(run(&store, &mut s, "EXISTS p:s\r\n").await?, ":0\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn zset_commands_sort_by_score_then_member() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "ZADD p:z 2 b 1 a 1 c\r\nZRANGE p:z 0 -1\r\n\
       ZRANGE p:z 0 -1 WITHSCORES\r\nZSCORE p:z b\r\nZCARD p:z\r\n\
       ZADD p:z 5 b\r\nZSCORE p:z b\r\nZSCORE p:z none\r\n\
       ZREM p:z b x\r\nZCARD p:z\r\nZREM p:z a c\r\nZCARD p:z\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      ":3\r\n*3\r\n$1\r\na\r\n$1\r\nc\r\n$1\r\nb\r\n\
       *6\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nc\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n\
       $1\r\n2\r\n:3\r\n:0\r\n$1\r\n5\r\n$-1\r\n:1\r\n:2\r\n:2\r\n:0\r\n"
    );
    assert_eq!(run(&store, &mut s, "EXISTS p:z\r\n").await?, ":0\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn collection_ttl_wrong_type_and_mutation_preserve_deadline() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "LPUSH p:l a\r\nPEXPIREAT p:l 9223372036854775800\r\nRPUSH p:l b\r\n\
       PERSIST p:l\r\nPTTL p:l\r\nHSET p:h f v\r\nGET p:h\r\nLPUSH p:h x\r\n\
       SADD p:l x\r\nZADD p:l 1 x\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      ":1\r\n:1\r\n:2\r\n:1\r\n:-1\r\n:1\r\n\
       -WRONGTYPE Operation against a key holding the wrong kind of value\r\n\
       -WRONGTYPE Operation against a key holding the wrong kind of value\r\n\
       -WRONGTYPE Operation against a key holding the wrong kind of value\r\n\
       -WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
    );
    let reply = run(
      &store,
      &mut s,
      "HSET p:h f v\r\nPEXPIREAT p:h 1\r\nHGET p:h f\r\nHLEN p:h\r\nPTTL p:h\r\n",
    )
    .await?;
    assert_eq!(reply, ":0\r\n:1\r\n$-1\r\n:0\r\n:-2\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn zadd_options_count_distinct_members_and_signed_zero_order() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "ZADD p:z CH 1 a 2 a\r\nZSCORE p:z a\r\nZADD p:z NX 5 a 3 b\r\n\
       ZADD p:z XX 7 a 9 c\r\nZSCORE p:z a\r\nZADD p:z GT 5 a 1 b\r\n\
       ZADD p:z GT 9 a\r\nZSCORE p:z a\r\nZADD p:z LT 10 a 2 b\r\n\
       ZADD p:z LT 1 b\r\nZSCORE p:z b\r\nZADD p:z INCR 2 a\r\n\
       ZADD p:z NX INCR 1 a\r\nZADD p:z XX INCR 1 c\r\n\
       ZADD p:z GT INCR -2 a\r\nZADD p:z LT INCR 2 b\r\n\
       ZADD p:z GT INCR 2 b\r\nZADD p:z CH 1 new 3 b\r\n\
       ZADD p:z 4 dup 5 dup\r\nZSCORE p:z dup\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      ":2\r\n$1\r\n2\r\n:1\r\n:0\r\n$1\r\n7\r\n:0\r\n:0\r\n$1\r\n9\r\n\
       :0\r\n:0\r\n$1\r\n1\r\n$2\r\n11\r\n$-1\r\n$-1\r\n$-1\r\n$-1\r\n\
       $1\r\n3\r\n:1\r\n:1\r\n$1\r\n5\r\n"
    );
    let reply = run(
      &store,
      &mut s,
      "ZADD p:n 0 a -0 b 0 c\r\nZRANGE p:n 0 -1\r\n\
       ZRANGE p:n 0 -1 WITHSCORES\r\nZRANGE p:n 0 -1 REV\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      ":3\r\n*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n\
       *6\r\n$1\r\na\r\n$1\r\n0\r\n$1\r\nb\r\n$1\r\n0\r\n$1\r\nc\r\n$1\r\n0\r\n\
       *3\r\n$1\r\nc\r\n$1\r\nb\r\n$1\r\na\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn zadd_blocked_incr_returns_null_in_both_protocols() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s2 = session();
    let mut s3 = session();
    s3.version = RespVersion::Resp3;
    let raw2 = "ZADD p:z2 5 a\r\nZADD p:z2 NX INCR 1 a\r\nZADD p:z2 XX INCR 1 b\r\n\
      ZADD p:z2 GT INCR -1 a\r\nZADD p:z2 LT INCR 1 a\r\nZADD p:z2 INCR 1 a\r\n";
    assert_eq!(
      run(&store, &mut s2, raw2).await?,
      ":1\r\n$-1\r\n$-1\r\n$-1\r\n$-1\r\n$1\r\n6\r\n"
    );
    let raw3 = raw2.replace("p:z2", "p:z3");
    assert_eq!(
      run(&store, &mut s3, &raw3).await?,
      ":1\r\n_\r\n_\r\n_\r\n_\r\n,6\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn zadd_duplicate_members_apply_in_argument_order() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "ZADD p:nx NX 1 a 2 a\r\nZSCORE p:nx a\r\n\
       ZADD p:ch CH 1 a 2 a\r\nZSCORE p:ch a\r\n\
       ZADD p:gt 1 a\r\nZADD p:gt GT 5 a 2 a\r\nZSCORE p:gt a\r\n\
       ZADD p:lt 5 a\r\nZADD p:lt LT 1 a 9 a\r\nZSCORE p:lt a\r\n\
       ZADD p:xx XX 1 a 2 a\r\nEXISTS p:xx\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      ":1\r\n$1\r\n1\r\n:2\r\n$1\r\n2\r\n:1\r\n:0\r\n$1\r\n5\r\n\
       :1\r\n:0\r\n$1\r\n1\r\n:0\r\n:0\r\n"
    );
    let reply = run(
      &store,
      &mut s,
      "ZADD p:bad 1 a\r\nZADD p:bad CH 2 a nope b\r\nZSCORE p:bad a\r\n\
       ZADD p:new nope a\r\nEXISTS p:new\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      ":1\r\n-ERR value is not a valid float\r\n$1\r\n1\r\n\
       -ERR value is not a valid float\r\n:0\r\n"
    );
    let reply = run(
      &store,
      &mut s,
      "ZADD p:t 1 a\r\nPEXPIREAT p:t 4102444800000\r\nPTTL p:t\r\n\
       ZADD p:t GT 5 a 2 a\r\nPTTL p:t\r\n",
    )
    .await?;
    let lines = reply.split("\r\n").collect::<Vec<_>>();
    assert_eq!(lines.len(), 6);
    assert_eq!(lines[4], lines[2]);
    TestResult::Ok(())
  })
}

#[test]
fn zrange_reverse_and_negative_bounds() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "ZADD p:r 1 a 2 b 3 c\r\nZRANGE p:r 0 -1\r\nZRANGE p:r -2 -1\r\n\
       ZRANGE p:r 0 -1 REV\r\nZRANGE p:r 0 1 REV\r\nZRANGE p:r -1 -1\r\n\
       ZRANGE p:r 0 0 REV WITHSCORES\r\nZRANGE p:r 5 10\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      ":3\r\n*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n\
       *2\r\n$1\r\nb\r\n$1\r\nc\r\n\
       *3\r\n$1\r\nc\r\n$1\r\nb\r\n$1\r\na\r\n\
       *2\r\n$1\r\nc\r\n$1\r\nb\r\n\
       *1\r\n$1\r\nc\r\n\
       *2\r\n$1\r\nc\r\n$1\r\n3\r\n\
       *0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn get_returns_null_bulk_for_expired_hash_and_set() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);
    for (name, tag) in [("p:eh", 1_u8), ("p:es", 3_u8)] {
      let k = valkey_meta_key(
        head,
        fnv1a64(name.as_bytes()).to_be_bytes(),
        name.as_bytes(),
      );
      let fence = store.shard_fence(&k)?;
      let mut raw = Vec::new();
      raw.extend_from_slice(&1_u64.to_le_bytes());
      raw.push(tag);
      raw.extend_from_slice(b"x");
      let item = WriteItem {
        key: k,
        op: WriteOp::Put(raw),
        cond: WriteCond::None,
      };
      store.write_batch(&[fence], &[item], None).await?;
    }
    assert_eq!(
      run(&store, &mut s, "GET p:eh\r\nGET p:es\r\n").await?,
      "$-1\r\n$-1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn list_pop_with_count_returns_arrays_and_removes_empty_key() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "LPUSH p:l a b\r\nRPUSH p:l c d\r\nLPOP p:l 2\r\nLRANGE p:l 0 -1\r\n\
       RPOP p:l 1\r\nLRANGE p:l 0 -1\r\nLPOP p:l 0\r\nRPOP p:l 5\r\n\
       EXISTS p:l\r\nLPOP p:l\r\nLPOP p:l 2\r\nRPOP p:l 0\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      ":2\r\n:4\r\n*2\r\n$1\r\nb\r\n$1\r\na\r\n*2\r\n$1\r\nc\r\n$1\r\nd\r\n\
       *1\r\n$1\r\nd\r\n*1\r\n$1\r\nc\r\n*0\r\n*1\r\n$1\r\nc\r\n\
       :0\r\n$-1\r\n*-1\r\n*-1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn sismember_rejects_extra_arguments() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "SADD p:s a\r\nSISMEMBER p:s a extra\r\nSISMEMBER p:s a\r\n",
    )
    .await?;
    assert_eq!(reply, ":1\r\n-ERR syntax error\r\n:1\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn incr_and_decr_reject_collection_values() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "HSET p:h f v\r\nLPUSH p:l a\r\nSADD p:s a\r\nZADD p:z 1 a\r\n\
       INCR p:h\r\nDECR p:l\r\nINCR p:s\r\nDECR p:z\r\n",
    )
    .await?;
    let wrong = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
    assert_eq!(
      reply,
      format!(":1\r\n:1\r\n:1\r\n:1\r\n{wrong}{wrong}{wrong}{wrong}")
    );
    TestResult::Ok(())
  })
}

#[test]
fn mget_returns_null_bulk_for_collection_values() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "SET p:k v\r\nHSET p:h f v\r\nLPUSH p:l a\r\nSADD p:s a\r\n\
       ZADD p:z 1 a\r\nMGET p:k p:h p:l p:s p:z p:none\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      "+OK\r\n:1\r\n:1\r\n:1\r\n:1\r\n\
       *6\r\n$1\r\nv\r\n$-1\r\n$-1\r\n$-1\r\n$-1\r\n$-1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn corrupted_collection_bytes_return_storage_error() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);
    let raw_key = b"p:bad";
    let k = valkey_meta_key(head, fnv1a64(raw_key).to_be_bytes(), raw_key);
    let fence = store.shard_fence(&k)?;
    let mut corrupt = Vec::new();
    corrupt.extend_from_slice(&0_u64.to_le_bytes());
    corrupt.push(2);
    corrupt.extend_from_slice(&u32::MAX.to_le_bytes());
    corrupt.extend_from_slice(b"x");
    let item = WriteItem {
      key: k,
      op: WriteOp::Put(corrupt),
      cond: WriteCond::None,
    };
    store.write_batch(&[fence], &[item], None).await?;
    assert_eq!(
      run(&store, &mut s, "LRANGE p:bad 0 -1\r\n").await?,
      "-ERR storage error\r\n"
    );
    TestResult::Ok(())
  })
}

fn bulk_array(items: &[&str]) -> String {
  let mut out = format!("*{}\r\n", items.len());
  for item in items {
    out.push_str(&format!("${}\r\n{item}\r\n", item.len()));
  }
  out
}

fn resp_request<I, S>(items: I) -> String
where
  I: IntoIterator<Item = S>,
  S: AsRef<str>,
{
  let items = items.into_iter().collect::<Vec<_>>();
  let mut out = format!("*{}\r\n", items.len());
  for item in &items {
    let item = item.as_ref();
    out.push_str(&format!("${}\r\n{item}\r\n", item.len()));
  }
  out
}

fn pttl(reply: &str) -> u64 {
  reply
    .trim_end_matches("\r\n")
    .strip_prefix(':')
    .expect("pttl integer reply")
    .parse()
    .expect("pttl numeric value")
}

#[test]
fn list_pop_count_covers_bounds_ttl_and_empty_key() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    for pop in ["LPOP", "RPOP"] {
      let key = format!("p:{pop}");
      let (one, one_rest) = if pop == "LPOP" {
        (["a"], ["b", "c"])
      } else {
        (["c"], ["a", "b"])
      };
      let (two, two_rest) = if pop == "LPOP" {
        (["a", "b"], ["c", "d", "e"])
      } else {
        (["e", "d"], ["a", "b", "c"])
      };
      let all = if pop == "LPOP" {
        ["a", "b", "c"]
      } else {
        ["c", "b", "a"]
      };
      // count = 0 returns an empty array and leaves the list untouched.
      assert_eq!(
        run(&store, &mut s, &format!("RPUSH {key}:zero a b c\r\n")).await?,
        ":3\r\n"
      );
      assert_eq!(
        run(&store, &mut s, &format!("{pop} {key}:zero 0\r\n")).await?,
        "*0\r\n"
      );
      assert_eq!(
        run(&store, &mut s, &format!("LRANGE {key}:zero 0 -1\r\n")).await?,
        bulk_array(&["a", "b", "c"])
      );
      // count = 1 on a longer list keeps the remaining order.
      assert_eq!(
        run(&store, &mut s, &format!("RPUSH {key}:one a b c\r\n")).await?,
        ":3\r\n"
      );
      assert_eq!(
        run(&store, &mut s, &format!("{pop} {key}:one 1\r\n")).await?,
        bulk_array(&one)
      );
      assert_eq!(
        run(&store, &mut s, &format!("LRANGE {key}:one 0 -1\r\n")).await?,
        bulk_array(&one_rest)
      );
      // count < len pops one contiguous range and leaves the rest.
      assert_eq!(
        run(&store, &mut s, &format!("RPUSH {key}:some a b c d e\r\n")).await?,
        ":5\r\n"
      );
      assert_eq!(
        run(&store, &mut s, &format!("{pop} {key}:some 2\r\n")).await?,
        bulk_array(&two)
      );
      assert_eq!(
        run(&store, &mut s, &format!("LRANGE {key}:some 0 -1\r\n")).await?,
        bulk_array(&two_rest)
      );
      // count == len and count > len pop everything and delete the key.
      assert_eq!(
        run(&store, &mut s, &format!("RPUSH {key}:full a b c\r\n")).await?,
        ":3\r\n"
      );
      assert_eq!(
        run(&store, &mut s, &format!("{pop} {key}:full 3\r\n")).await?,
        bulk_array(&all)
      );
      assert_eq!(
        run(&store, &mut s, &format!("EXISTS {key}:full\r\n")).await?,
        ":0\r\n"
      );
      assert_eq!(
        run(&store, &mut s, &format!("RPUSH {key}:over a b c\r\n")).await?,
        ":3\r\n"
      );
      assert_eq!(
        run(&store, &mut s, &format!("{pop} {key}:over 5\r\n")).await?,
        bulk_array(&all)
      );
      assert_eq!(
        run(&store, &mut s, &format!("EXISTS {key}:over\r\n")).await?,
        ":0\r\n"
      );
      // count on a missing key returns a null array.
      assert_eq!(
        run(&store, &mut s, &format!("{pop} {key}:missing 0\r\n")).await?,
        "*-1\r\n"
      );
      assert_eq!(
        run(&store, &mut s, &format!("{pop} {key}:missing 1\r\n")).await?,
        "*-1\r\n"
      );
    }
    assert_eq!(
      run(
        &store,
        &mut s,
        "RPUSH p:ttl a b c\r\nPEXPIREAT p:ttl 4102444800000\r\n"
      )
      .await?,
      ":3\r\n:1\r\n"
    );
    let before = pttl(&run(&store, &mut s, "PTTL p:ttl\r\n").await?);
    assert_eq!(
      run(&store, &mut s, "LPOP p:ttl 1\r\n").await?,
      bulk_array(&["a"])
    );
    let after = pttl(&run(&store, &mut s, "PTTL p:ttl\r\n").await?);
    assert!(after > 0 && before >= after && before - after < 5000);
    assert_eq!(
      run(&store, &mut s, "LRANGE p:ttl 0 -1\r\n").await?,
      bulk_array(&["b", "c"])
    );
    assert_eq!(
      run(&store, &mut s, "RPOP p:ttl 1\r\n").await?,
      bulk_array(&["c"])
    );
    let after_rpop = pttl(&run(&store, &mut s, "PTTL p:ttl\r\n").await?);
    assert!(after_rpop > 0 && after >= after_rpop && after - after_rpop < 5000);
    assert_eq!(
      run(&store, &mut s, "LRANGE p:ttl 0 -1\r\n").await?,
      bulk_array(&["b"])
    );
    assert_eq!(
      run(&store, &mut s, "RPOP p:ttl 1\r\n").await?,
      bulk_array(&["b"])
    );
    assert_eq!(run(&store, &mut s, "EXISTS p:ttl\r\n").await?, ":0\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn list_pop_batch_removes_large_prefix_in_one_write() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    for size in [4096_usize, 8192, 16384] {
      let mut args = Vec::with_capacity(size + 2);
      args.push("RPUSH".to_owned());
      args.push("p:big".to_owned());
      args.extend((0..size).map(|idx| format!("v{idx:05}")));
      let push = resp_request(&args);
      assert_eq!(run(&store, &mut s, &push).await?, format!(":{size}\r\n"));
      let before = store.mutation_cnt();
      let start = Instant::now();
      let reply = run(&store, &mut s, &format!("LPOP p:big {size}\r\n")).await?;
      let elapsed = start.elapsed();
      let writes = store.mutation_cnt() - before;
      assert_eq!(writes, size.div_ceil(64) + 1);
      assert!(reply.starts_with(&format!("*{size}\r\n$6\r\nv00000\r\n")));
      assert!(reply.ends_with(&format!("$6\r\nv{:05}\r\n", size - 1)));
      assert_eq!(reply.matches("\r\n$6\r\n").count(), size);
      assert_eq!(run(&store, &mut s, "EXISTS p:big\r\n").await?, ":0\r\n");
      let _ = writeln!(
        io::stdout(),
        "list batch left pop {size}: {elapsed:?}, writes {writes}"
      );
    }
    TestResult::Ok(())
  })
}

#[test]
fn collection_replies_keep_resp2_shapes() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    let reply = run(
      &store,
      &mut s,
      "HGETALL p:h\r\nSMEMBERS p:s\r\nZSCORE p:z a\r\nZRANGE p:z 0 -1 WITHSCORES\r\n\
       HSET p:h f v\r\nSADD p:s a\r\nZADD p:z 5 a\r\n\
       HGETALL p:h\r\nSMEMBERS p:s\r\nZSCORE p:z a\r\nZRANGE p:z 0 -1 WITHSCORES\r\n\
       HSET p:h g w\r\nSADD p:s b\r\nZADD p:z 2 b\r\n\
       HGETALL p:h\r\nSMEMBERS p:s\r\nZSCORE p:z b\r\nZRANGE p:z 0 -1 WITHSCORES\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      "*0\r\n*0\r\n$-1\r\n*0\r\n\
       :1\r\n:1\r\n:1\r\n\
       *2\r\n$1\r\nf\r\n$1\r\nv\r\n\
       *1\r\n$1\r\na\r\n\
       $1\r\n5\r\n\
       *2\r\n$1\r\na\r\n$1\r\n5\r\n\
       :1\r\n:1\r\n:1\r\n\
       *4\r\n$1\r\nf\r\n$1\r\nv\r\n$1\r\ng\r\n$1\r\nw\r\n\
       *2\r\n$1\r\na\r\n$1\r\nb\r\n\
       $1\r\n2\r\n\
       *4\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\n5\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn collection_replies_keep_resp3_shapes() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session();
    s.version = RespVersion::Resp3;
    let reply = run(
      &store,
      &mut s,
      "HGETALL p:h\r\nSMEMBERS p:s\r\nZSCORE p:z a\r\nZRANGE p:z 0 -1 WITHSCORES\r\n\
       HSET p:h f v\r\nSADD p:s a\r\nZADD p:z 5 a\r\n\
       HGETALL p:h\r\nSMEMBERS p:s\r\nZSCORE p:z a\r\nZRANGE p:z 0 -1 WITHSCORES\r\n\
       HSET p:h g w\r\nSADD p:s b\r\nZADD p:z 2 b\r\n\
       HGETALL p:h\r\nSMEMBERS p:s\r\nZSCORE p:z b\r\nZRANGE p:z 0 -1 WITHSCORES\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      "%0\r\n~0\r\n_\r\n*0\r\n\
       :1\r\n:1\r\n:1\r\n\
       %1\r\n$1\r\nf\r\n$1\r\nv\r\n\
       ~1\r\n$1\r\na\r\n\
       ,5\r\n\
       *1\r\n*2\r\n$1\r\na\r\n,5\r\n\
       :1\r\n:1\r\n:1\r\n\
       %2\r\n$1\r\nf\r\n$1\r\nv\r\n$1\r\ng\r\n$1\r\nw\r\n\
       ~2\r\n$1\r\na\r\n$1\r\nb\r\n\
       ,2\r\n\
       *2\r\n*2\r\n$1\r\nb\r\n,2\r\n*2\r\n$1\r\na\r\n,5\r\n"
    );
    TestResult::Ok(())
  })
}

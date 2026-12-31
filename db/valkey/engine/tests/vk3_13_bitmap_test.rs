//! Integration tests for `VK3_13`: bitmap and bitfield commands.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_usage::channel_pair;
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
type Case<'a> = (&'a [&'a [u8]], &'a [u8]);

fn session(org: u64, resource: u64, access: Access, version: RespVersion) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(resource),
    user: UserId::new(1),
    generation: resource,
    db: 0,
    access,
    scripts: ScriptStore::new(),
    version,
  }
}

fn full_access(prefix: &[u8]) -> Access {
  Access {
    prefix: prefix.to_vec(),
    read: true,
    write: true,
    script: true,
    replica: false,
  }
}

async fn send(
  store: &MemKvStore,
  sess: &mut Session,
  part_li: &[&[u8]],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut raw = format!("*{}\r\n", part_li.len()).into_bytes();
  for part in part_li {
    raw.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
    raw.extend_from_slice(part);
    raw.extend_from_slice(b"\r\n");
  }
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let used = sess
    .pipeline(store, &meter, &raw, &mut out, &abort.token())
    .await?;
  if used != raw.len() {
    return Err("pipeline did not consume complete frame".into());
  }
  Ok(out.as_slice().to_vec())
}

async fn check_seq(store: &MemKvStore, sess: &mut Session, case_li: &[Case<'_>]) -> TestResult {
  for (parts, expected) in case_li {
    let reply = send(store, sess, parts).await?;
    assert_eq!(reply, *expected, "parts={parts:?}");
  }
  Ok(())
}

async fn check_prefix(
  store: &MemKvStore,
  sess: &mut Session,
  case_li: &[&[&[u8]]],
  prefix: &[u8],
) -> TestResult {
  for parts in case_li {
    let reply = send(store, sess, parts).await?;
    assert!(reply.starts_with(prefix), "parts={parts:?} reply={reply:?}");
  }
  Ok(())
}

fn write_action(offset: u64, arg_li: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: arg_li.iter().map(|part| part.to_vec()).collect(),
  })
}

#[test]
fn getbit_and_setbit_cover_msb_order_growth_ttl_and_bounds() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(1, 1, full_access(b""), RespVersion::Resp2);

    check_seq(
      &store,
      &mut sess,
      &[
        (&[b"GETBIT", b"missing", b"0"], b":0\r\n"),
        (&[b"SETBIT", b"b", b"7", b"1"], b":0\r\n"),
        (&[b"SETBIT", b"b", b"7", b"0"], b":1\r\n"),
        // Bit 0 is MSB of byte 0; bit 8 is MSB of byte 1.
        (&[b"SETBIT", b"b", b"0", b"1"], b":0\r\n"),
        (&[b"SETBIT", b"b", b"9", b"1"], b":0\r\n"),
        (&[b"GET", b"b"], b"$2\r\n\x80\x40\r\n"),
        (&[b"GETBIT", b"b", b"0"], b":1\r\n"),
        (&[b"GETBIT", b"b", b"9"], b":1\r\n"),
        (&[b"GETBIT", b"b", b"100"], b":0\r\n"),
        // Setting bit 0 past end zero-pads and extends the string.
        (&[b"SETBIT", b"z", b"15", b"0"], b":0\r\n"),
        (&[b"GET", b"z"], b"$2\r\n\x00\x00\r\n"),
        // Preserve expiry on SETBIT.
        (&[b"SET", b"ttl", b"\x00", b"PX", b"60000"], b"+OK\r\n"),
        (&[b"SETBIT", b"ttl", b"0", b"1"], b":0\r\n"),
      ],
    )
    .await?;
    let pttl = String::from_utf8(send(&store, &mut sess, &[b"PTTL", b"ttl"]).await?)?;
    assert!(pttl.starts_with(':') && !pttl.starts_with(":-"));

    check_prefix(
      &store,
      &mut sess,
      &[
        &[b"GETBIT", b"b", b"-1"],
        &[b"GETBIT", b"b", b"4294967296"],
        &[b"GETBIT", b"b", b"abc"],
        &[b"GETBIT", b"b", b"+1"],
        &[b"SETBIT", b"b", b"0", b"2"],
        &[b"SETBIT", b"b", b"0", b"-1"],
        &[b"SETBIT", b"b", b"-1", b"1"],
        &[b"SETBIT", b"b", b"4294967296", b"1"],
      ],
      b"-ERR ",
    )
    .await?;

    check_seq(
      &store,
      &mut sess,
      &[(&[b"HSET", b"h", b"f", b"v"], b":1\r\n")],
    )
    .await?;
    check_prefix(
      &store,
      &mut sess,
      &[&[b"GETBIT", b"h", b"0"], &[b"SETBIT", b"h", b"0", b"1"]],
      b"-WRONGTYPE ",
    )
    .await?;
    TestResult::Ok(())
  })
}

#[test]
fn bitcount_and_bitpos_cover_byte_bit_units_and_negative_ranges() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(1, 2, full_access(b""), RespVersion::Resp2);

    check_seq(
      &store,
      &mut sess,
      &[
        (&[b"BITCOUNT", b"missing"], b":0\r\n"),
        (&[b"BITPOS", b"missing", b"0"], b":0\r\n"),
        (&[b"BITPOS", b"missing", b"1"], b":-1\r\n"),
        // "foobar": 0x66 0x6f 0x6f 0x62 0x61 0x72 -> 26 set bits.
        (&[b"SET", b"s", b"foobar"], b"+OK\r\n"),
        (&[b"BITCOUNT", b"s"], b":26\r\n"),
        (&[b"BITCOUNT", b"s", b"0", b"0"], b":4\r\n"),
        (&[b"BITCOUNT", b"s", b"0", b"0", b"BYTE"], b":4\r\n"),
        (&[b"BITCOUNT", b"s", b"5", b"30", b"BIT"], b":17\r\n"),
        (&[b"BITCOUNT", b"s", b"-8", b"-1", b"bit"], b":4\r\n"),
        // Negative ordering check before clamping.
        (&[b"BITCOUNT", b"s", b"-100", b"-90"], b":4\r\n"),
        (&[b"BITCOUNT", b"s", b"-90", b"-100"], b":0\r\n"),
        // BITPOS with all-1s: omitted end returns bit length, explicit end returns -1.
        (&[b"SET", b"ones", b"\xff\xff"], b"+OK\r\n"),
        (&[b"BITPOS", b"ones", b"0"], b":16\r\n"),
        (&[b"BITPOS", b"ones", b"0", b"1"], b":16\r\n"),
        (&[b"BITPOS", b"ones", b"0", b"0", b"-1"], b":-1\r\n"),
        (&[b"BITPOS", b"ones", b"0", b"0", b"15", b"BIT"], b":-1\r\n"),
        (&[b"BITPOS", b"ones", b"0", b"2"], b":-1\r\n"),
        // Cross-byte BITPOS search and reversed negative out-of-range.
        (&[b"SET", b"mix", b"\x00\x0f\xf0"], b"+OK\r\n"),
        (&[b"BITPOS", b"mix", b"1"], b":12\r\n"),
        (&[b"BITPOS", b"mix", b"0", b"12", b"19", b"BIT"], b":-1\r\n"),
        (&[b"BITPOS", b"mix", b"0", b"12", b"20", b"BIT"], b":20\r\n"),
        (&[b"BITPOS", b"mix", b"1", b"-1"], b":16\r\n"),
        (&[b"BITPOS", b"mix", b"1", b"-90", b"-100"], b":-1\r\n"),
        (
          &[b"BITPOS", b"mix", b"1", b"-90", b"-100", b"BIT"],
          b":-1\r\n",
        ),
        (&[b"HSET", b"h", b"f", b"v"], b":1\r\n"),
      ],
    )
    .await?;

    check_prefix(
      &store,
      &mut sess,
      &[
        &[b"BITCOUNT", b"s", b"0"],
        &[b"BITCOUNT", b"s", b"0", b"1", b"WORD"],
        &[b"BITPOS", b"s", b"2"],
        &[b"BITPOS", b"s", b"0", b"0", b"1", b"WORD"],
      ],
      b"-ERR ",
    )
    .await?;
    check_prefix(
      &store,
      &mut sess,
      &[&[b"BITCOUNT", b"h"], &[b"BITPOS", b"h", b"1"]],
      b"-WRONGTYPE ",
    )
    .await?;
    TestResult::Ok(())
  })
}

#[test]
fn bitop_covers_all_ops_padding_overlap_delete_and_acl() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(1, 3, full_access(b"p:"), RespVersion::Resp2);

    check_seq(
      &store,
      &mut sess,
      &[
        (&[b"SET", b"p:a", b"\xf0\x0f\xaa"], b"+OK\r\n"),
        (&[b"SET", b"p:b", b"\x3c"], b"+OK\r\n"),
        (&[b"SET", b"p:c", b"\x0f\xf0"], b"+OK\r\n"),
        // Multi-source AND zero-pads shorter inputs while preserving max length.
        (&[b"BITOP", b"AND", b"p:d", b"p:a", b"p:b"], b":3\r\n"),
        (&[b"GET", b"p:d"], b"$3\r\n\x30\x00\x00\r\n"),
        // Multi-source OR and XOR.
        (
          &[b"BITOP", b"or", b"p:d", b"p:a", b"p:b", b"p:c"],
          b":3\r\n",
        ),
        (&[b"GET", b"p:d"], b"$3\r\n\xff\xff\xaa\r\n"),
        (&[b"BITOP", b"xor", b"p:d", b"p:a", b"p:c"], b":3\r\n"),
        (&[b"GET", b"p:d"], b"$3\r\n\xff\xff\xaa\r\n"),
        // Overlapping destkey/source for NOT and AND.
        (&[b"BITOP", b"NOT", b"p:b", b"p:b"], b":1\r\n"),
        (&[b"GET", b"p:b"], b"$1\r\n\xc3\r\n"),
        (&[b"BITOP", b"AND", b"p:a", b"p:a", b"p:missing"], b":3\r\n"),
        (&[b"GET", b"p:a"], b"$3\r\n\x00\x00\x00\r\n"),
        // Empty result deletes existing destkey.
        (&[b"BITOP", b"OR", b"p:d", b"p:m1", b"p:m2"], b":0\r\n"),
        (&[b"GET", b"p:d"], b"$-1\r\n"),
        (&[b"HSET", b"p:h", b"f", b"v"], b":1\r\n"),
      ],
    )
    .await?;

    check_prefix(
      &store,
      &mut sess,
      &[
        &[b"BITOP", b"NOT", b"p:d", b"p:b", b"p:c"],
        &[b"BITOP", b"NAND", b"p:d", b"p:b", b"p:c"],
      ],
      b"-ERR ",
    )
    .await?;
    check_prefix(
      &store,
      &mut sess,
      &[
        &[b"BITOP", b"OR", b"other:d", b"p:b"],
        &[b"BITOP", b"OR", b"p:d", b"p:b", b"other:c"],
      ],
      b"-NOPERM ",
    )
    .await?;
    check_prefix(
      &store,
      &mut sess,
      &[&[b"BITOP", b"OR", b"p:d", b"p:h"]],
      b"-WRONGTYPE ",
    )
    .await?;
    TestResult::Ok(())
  })
}

#[test]
fn bitfield_and_bitfield_ro_cover_overflow_width_limits_and_multi_ops() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(1, 4, full_access(b""), RespVersion::Resp2);

    check_seq(
      &store,
      &mut sess,
      &[
        (&[b"BITFIELD", b"bf"], b"*0\r\n"),
        // Sequential repeated groups with WRAP (default), SAT, and FAIL.
        (
          &[
            b"BITFIELD",
            b"bf",
            b"SET",
            b"i8",
            b"#0",
            b"120",
            b"INCRBY",
            b"i8",
            b"#0",
            b"10",
            b"OVERFLOW",
            b"SAT",
            b"SET",
            b"u8",
            b"#1",
            b"300",
            b"INCRBY",
            b"i8",
            b"#0",
            b"-10",
            b"OVERFLOW",
            b"FAIL",
            b"INCRBY",
            b"u8",
            b"#1",
            b"1",
            b"GET",
            b"i8",
            b"#0",
            b"GET",
            b"u8",
            b"#1",
          ],
          b"*7\r\n:0\r\n:-126\r\n:0\r\n:-128\r\n$-1\r\n:-128\r\n:255\r\n",
        ),
        // FAIL does not create an absent key.
        (
          &[
            b"BITFIELD",
            b"nf",
            b"OVERFLOW",
            b"FAIL",
            b"SET",
            b"u8",
            b"0",
            b"300",
          ],
          b"*1\r\n$-1\r\n",
        ),
        (&[b"GET", b"nf"], b"$-1\r\n"),
        // Boundary widths: i1, i64, u63.
        (
          &[
            b"BITFIELD",
            b"wide",
            b"SET",
            b"i1",
            b"0",
            b"-1",
            b"GET",
            b"i1",
            b"0",
            b"SET",
            b"i64",
            b"8",
            b"-9223372036854775808",
            b"OVERFLOW",
            b"SAT",
            b"INCRBY",
            b"i64",
            b"8",
            b"-1",
            b"SET",
            b"u63",
            b"72",
            b"9223372036854775807",
            b"INCRBY",
            b"u63",
            b"72",
            b"1",
          ],
          b"*6\r\n:0\r\n:-1\r\n:0\r\n:-9223372036854775808\r\n:0\r\n:9223372036854775807\r\n",
        ),
        (
          &[
            b"BITFIELD_RO",
            b"wide",
            b"GET",
            b"i1",
            b"0",
            b"GET",
            b"u63",
            b"72",
          ],
          b"*2\r\n:-1\r\n:9223372036854775807\r\n",
        ),
        // Preserve TTL on BITFIELD write.
        (&[b"SET", b"bfttl", b"\x00", b"PX", b"60000"], b"+OK\r\n"),
        (
          &[b"BITFIELD", b"bfttl", b"SET", b"u8", b"0", b"7"],
          b"*1\r\n:0\r\n",
        ),
        (&[b"HSET", b"bfh", b"f", b"v"], b":1\r\n"),
      ],
    )
    .await?;
    let pttl = String::from_utf8(send(&store, &mut sess, &[b"PTTL", b"bfttl"]).await?)?;
    assert!(pttl.starts_with(':') && !pttl.starts_with(":-"));

    check_prefix(
      &store,
      &mut sess,
      &[
        &[b"BITFIELD_RO", b"wide", b"SET", b"u8", b"0", b"1"],
        &[b"BITFIELD_RO", b"wide", b"INCRBY", b"u8", b"0", b"1"],
        &[
          b"BITFIELD_RO",
          b"wide",
          b"OVERFLOW",
          b"SAT",
          b"GET",
          b"u8",
          b"0",
        ],
        &[
          b"BITFIELD_RO",
          b"wide",
          b"GET",
          b"u8",
          b"0",
          b"SET",
          b"u8",
          b"0",
          b"1",
        ],
        &[
          b"BITFIELD_RO",
          b"wide",
          b"GET",
          b"u8",
          b"0",
          b"OVERFLOW",
          b"SAT",
          b"GET",
          b"u8",
          b"0",
        ],
        &[b"BITFIELD", b"wide", b"GET", b"u64", b"0"],
        &[b"BITFIELD", b"wide", b"GET", b"u8", b"#9223372036854775807"],
        &[b"BITFIELD", b"wide", b"SET", b"u8", b"4294967295", b"1"],
        &[b"BITFIELD", b"wide", b"SET", b"i64", b"4294967233", b"1"],
        &[b"BITFIELD", b"wide", b"GET", b"i0", b"0"],
        &[b"BITFIELD", b"wide", b"GET", b"i65", b"0"],
        &[b"BITFIELD", b"wide", b"GET", b"U8", b"0"],
        &[b"BITFIELD", b"wide", b"GET", b"u8", b"#"],
        &[b"BITFIELD", b"wide", b"OVERFLOW", b"BOGUS"],
      ],
      b"-ERR ",
    )
    .await?;
    check_prefix(
      &store,
      &mut sess,
      &[
        &[b"BITFIELD", b"bfh", b"GET", b"u8", b"0"],
        &[b"BITFIELD_RO", b"bfh", b"GET", b"u8", b"0"],
      ],
      b"-WRONGTYPE ",
    )
    .await?;

    // RESP3 encodes OVERFLOW FAIL as `_`.
    let mut sess3 = session(1, 4, full_access(b""), RespVersion::Resp3);
    check_seq(
      &store,
      &mut sess3,
      &[(
        &[
          b"BITFIELD",
          b"bf",
          b"OVERFLOW",
          b"FAIL",
          b"INCRBY",
          b"u8",
          b"#1",
          b"1",
        ],
        b"*1\r\n_\r\n",
      )],
    )
    .await?;
    TestResult::Ok(())
  })
}

#[test]
fn replica_replays_bitmap_writes_atomically_with_checkpoint() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(9);
    let pos = ReplPos::new([b'b'; 40], 10);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(vec![Action::FullResync(pos), Action::Streaming], 10)
      .await?;
    rx.apply(
      vec![
        write_action(20, &[b"SELECT", b"0"]),
        write_action(30, &[b"SETBIT", b"k1", b"0", b"1"]),
        write_action(40, &[b"SETBIT", b"k2", b"1", b"1"]),
        write_action(50, &[b"BITOP", b"OR", b"k3", b"k1", b"k2"]),
        write_action(
          60,
          &[
            b"BITFIELD",
            b"k4",
            b"OVERFLOW",
            b"SAT",
            b"SET",
            b"u8",
            b"0",
            b"300",
          ],
        ),
      ],
      60,
    )
    .await?;
    let cp = rx.checkpoint().ok_or("missing checkpoint")?;
    assert_eq!(Checkpoint::load(&store, org).await?, Some(cp));

    let ro = Access {
      replica: true,
      ..full_access(b"")
    };
    let mut reader = session(9, cp.generation, ro, RespVersion::Resp2);
    reader.db = cp.db;
    check_seq(
      &store,
      &mut reader,
      &[
        (&[b"GET", b"k1"], b"$1\r\n\x80\r\n"),
        (&[b"GET", b"k2"], b"$1\r\n\x40\r\n"),
        (&[b"GET", b"k3"], b"$1\r\n\xc0\r\n"),
        (&[b"GET", b"k4"], b"$1\r\n\xff\r\n"),
      ],
    )
    .await?;

    // Replaying an invalid write fails without advancing the checkpoint.
    let mut bad_rx = Receiver::open(&store, org).await?;
    let err = bad_rx
      .apply(
        vec![
          Action::Continue(None),
          write_action(70, &[b"SETBIT", b"k1", b"0", b"9"]),
        ],
        70,
      )
      .await;
    assert!(err.is_err());
    assert_eq!(Checkpoint::load(&store, org).await?, Some(cp));
    TestResult::Ok(())
  })
}

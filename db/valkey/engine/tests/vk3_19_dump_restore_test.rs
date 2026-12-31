//! Integration tests for `VK3_19`: `DUMP` and `RESTORE`.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_mock_kv::MemKvStore;
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{Checkpoint, Receiver},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{
  Crc64, DUMP_CHECKSUM_LEN, DUMP_VERSION, DUMP_VERSION_LEN, HashField, RDB_TYPE_HASH_2,
  RDB_TYPE_STRING, ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite, SnapshotEntry,
  SnapshotValue, StreamId, StreamRecord, decode_dump_value, encode_dump_value,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const OK_REPLY: &[u8] = b"+OK\r\n";
const NULL_BULK: &[u8] = b"$-1\r\n";
const BUSY_KEY_ERR: &[u8] = b"-BUSYKEY Target key name already exists.\r\n";
const BAD_PAYLOAD_ERR: &[u8] = b"-ERR DUMP payload version or checksum are wrong\r\n";
const SYNTAX_ERR: &[u8] = b"-ERR syntax error\r\n";
const INTEGER_ERR: &[u8] = b"-ERR value is not an integer or out of range\r\n";
const INVALID_TTL_ERR: &[u8] = b"-ERR Invalid TTL value, must be >= 0\r\n";
const INVALID_IDLETIME_ERR: &[u8] = b"-ERR Invalid IDLETIME value, must be >= 0\r\n";
const INVALID_FREQ_ERR: &[u8] = b"-ERR Invalid FREQ value, must be >= 0 and <= 255\r\n";
const UNSUPPORTED_IDLETIME_ERR: &[u8] = b"-ERR IDLETIME option is not supported\r\n";
const UNSUPPORTED_FREQ_ERR: &[u8] = b"-ERR FREQ option is not supported\r\n";
const UNSUPPORTED_TYPE_ERR: &[u8] = b"-ERR DUMP/RESTORE does not support this data type\r\n";
const UNSUPPORTED_FIELD_TTL_ERR: &[u8] = b"-ERR RESTORE does not support hash field expiration\r\n";
const DENIED_ERR: &[u8] = b"-NOPERM access denied\r\n";
const READ_ONLY_ERR: &[u8] = b"-READONLY You can't write against a read only replica.\r\n";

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

fn resp_cmd(args: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", args.len()).into_bytes();
  for arg in args {
    out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
    out.extend_from_slice(arg);
    out.extend_from_slice(b"\r\n");
  }
  out
}

async fn exec(
  store: &MemKvStore,
  s: &mut Session,
  args: &[&[u8]],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let raw = resp_cmd(args);
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    s.pipeline(store, &meter, &raw, &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(out.as_slice().to_vec())
}

async fn assert_cmd(
  store: &MemKvStore,
  s: &mut Session,
  args: &[&[u8]],
  want: &[u8],
) -> TestResult {
  assert_eq!(exec(store, s, args).await?, want);
  Ok(())
}

async fn assert_restore(
  store: &MemKvStore,
  s: &mut Session,
  ttl: &[u8],
  payload: &[u8],
  extra: &[&[u8]],
  want: &[u8],
) -> TestResult {
  let mut args: Vec<&[u8]> = vec![b"RESTORE", b"p:k", ttl, payload];
  args.extend_from_slice(extra);
  assert_cmd(store, s, &args, want).await
}

fn parse_bulk(reply: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
  let rest = reply.strip_prefix(b"$").ok_or("expected bulk reply")?;
  let pos = rest
    .windows(2)
    .position(|w| w == b"\r\n")
    .ok_or("missing bulk header CRLF")?;
  let len: usize = str::from_utf8(&rest[..pos])?.parse()?;
  let body = &rest[pos + 2..];
  if body.len() != len + 2 || &body[len..] != b"\r\n" {
    return Err("malformed bulk body".into());
  }
  Ok(body[..len].to_vec())
}

fn parse_int(reply: &[u8]) -> Result<i64, Box<dyn Error>> {
  let body = reply
    .strip_prefix(b":")
    .and_then(|raw| raw.strip_suffix(b"\r\n"))
    .ok_or("expected integer reply")?;
  Ok(str::from_utf8(body)?.parse()?)
}

fn seal_with_version(mut body: Vec<u8>, version: u16) -> Vec<u8> {
  body.extend_from_slice(&version.to_le_bytes());
  let mut crc = Crc64::new();
  crc.update(&body);
  body.extend_from_slice(&crc.digest().to_le_bytes());
  body
}

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|item| item.to_vec()).collect(),
  })
}

#[test]
fn dump_restore_roundtrip_all_supported_types() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1);

    assert_cmd(&store, &mut s, &[b"DUMP", b"p:missing"], NULL_BULK).await?;

    // String (binary and empty).
    assert_cmd(&store, &mut s, &[b"SET", b"p:s", b"\x00bin\xff"], OK_REPLY).await?;
    let ds = parse_bulk(&exec(&store, &mut s, &[b"DUMP", b"p:s"]).await?)?;
    assert_eq!(
      decode_dump_value(&ds).map_err(|_| "decode string")?,
      SnapshotValue::String(b"\x00bin\xff".to_vec())
    );
    assert_cmd(&store, &mut s, &[b"RESTORE", b"p:s2", b"0", &ds], OK_REPLY).await?;
    assert_eq!(
      parse_bulk(&exec(&store, &mut s, &[b"GET", b"p:s2"]).await?)?,
      b"\x00bin\xff"
    );

    assert_cmd(&store, &mut s, &[b"SET", b"p:e", b""], OK_REPLY).await?;
    let de = parse_bulk(&exec(&store, &mut s, &[b"DUMP", b"p:e"]).await?)?;
    assert_cmd(&store, &mut s, &[b"RESTORE", b"p:e2", b"0", &de], OK_REPLY).await?;
    assert_eq!(
      parse_bulk(&exec(&store, &mut s, &[b"GET", b"p:e2"]).await?)?,
      b""
    );

    // Hash with NUL-overlapping fields spanning multiple scan pages (> 1024 entries).
    let mut hargs: Vec<Vec<u8>> = vec![b"HSET".to_vec(), b"p:h".to_vec()];
    for i in 0..1030_usize {
      hargs.push(format!("f{i:04}").into_bytes());
      hargs.push(format!("v{i}").into_bytes());
    }
    hargs.extend([
      b"a".to_vec(),
      b"1".to_vec(),
      b"a\x00".to_vec(),
      b"2".to_vec(),
    ]);
    let hrefs: Vec<&[u8]> = hargs.iter().map(Vec::as_slice).collect();
    assert_cmd(&store, &mut s, &hrefs, b":1032\r\n").await?;
    let dh = parse_bulk(&exec(&store, &mut s, &[b"DUMP", b"p:h"]).await?)?;
    assert_cmd(&store, &mut s, &[b"RESTORE", b"p:h2", b"0", &dh], OK_REPLY).await?;
    assert_cmd(&store, &mut s, &[b"HLEN", b"p:h2"], b":1032\r\n").await?;
    assert_eq!(
      parse_bulk(&exec(&store, &mut s, &[b"HGET", b"p:h2", b"a"]).await?)?,
      b"1"
    );
    assert_eq!(
      parse_bulk(&exec(&store, &mut s, &[b"HGET", b"p:h2", b"a\x00"]).await?)?,
      b"2"
    );
    assert_eq!(
      parse_bulk(&exec(&store, &mut s, &[b"HGET", b"p:h2", b"f1029"]).await?)?,
      b"v1029"
    );

    // List preserving exact order and duplicates.
    assert_cmd(
      &store,
      &mut s,
      &[b"RPUSH", b"p:l", b"x", b"y", b"x", b"z"],
      b":4\r\n",
    )
    .await?;
    let dl = parse_bulk(&exec(&store, &mut s, &[b"DUMP", b"p:l"]).await?)?;
    assert_cmd(&store, &mut s, &[b"RESTORE", b"p:l2", b"0", &dl], OK_REPLY).await?;
    let want_l = b"*4\r\n$1\r\nx\r\n$1\r\ny\r\n$1\r\nx\r\n$1\r\nz\r\n";
    assert_cmd(&store, &mut s, &[b"LRANGE", b"p:l2", b"0", b"-1"], want_l).await?;

    // Set with NUL-overlapping members.
    assert_cmd(
      &store,
      &mut s,
      &[b"SADD", b"p:set", b"m", b"m\x00", b"m\x00n"],
      b":3\r\n",
    )
    .await?;
    let dset = parse_bulk(&exec(&store, &mut s, &[b"DUMP", b"p:set"]).await?)?;
    assert_cmd(
      &store,
      &mut s,
      &[b"RESTORE", b"p:set2", b"0", &dset],
      OK_REPLY,
    )
    .await?;
    assert_cmd(&store, &mut s, &[b"SCARD", b"p:set2"], b":3\r\n").await?;
    assert_cmd(
      &store,
      &mut s,
      &[b"SISMEMBER", b"p:set2", b"m\x00"],
      b":1\r\n",
    )
    .await?;

    // Sorted set preserving scores and member order.
    let zargs: &[&[u8]] = &[
      b"ZADD", b"p:z", b"-1.5", b"neg", b"0", b"zero", b"2.25", b"pos",
    ];
    assert_cmd(&store, &mut s, zargs, b":3\r\n").await?;
    let dz = parse_bulk(&exec(&store, &mut s, &[b"DUMP", b"p:z"]).await?)?;
    assert_cmd(&store, &mut s, &[b"RESTORE", b"p:z2", b"0", &dz], OK_REPLY).await?;
    let want_z =
      b"*6\r\n$3\r\nneg\r\n$4\r\n-1.5\r\n$4\r\nzero\r\n$1\r\n0\r\n$3\r\npos\r\n$4\r\n2.25\r\n";
    assert_cmd(
      &store,
      &mut s,
      &[b"ZRANGE", b"p:z2", b"0", b"-1", b"WITHSCORES"],
      want_z,
    )
    .await?;

    // PathHash has no upstream RDB type and must be rejected explicitly.
    let ph: &[&[u8]] = &[b"PHSET", b"p:ph", b"/a", b"FIELDS", b"1", b"f", b"v"];
    assert_cmd(&store, &mut s, ph, OK_REPLY).await?;
    assert_cmd(&store, &mut s, &[b"DUMP", b"p:ph"], UNSUPPORTED_TYPE_ERR).await
  })
}

#[test]
fn restore_ttl_absttl_replace_and_overwrite_isolation() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(2), 1);
    let payload =
      encode_dump_value(&SnapshotValue::String(b"new".to_vec())).map_err(|_| "encode")?;

    assert_cmd(&store, &mut s, &[b"SET", b"p:k", b"old"], OK_REPLY).await?;
    assert_restore(&store, &mut s, b"0", &payload, &[], BUSY_KEY_ERR).await?;
    assert_eq!(
      parse_bulk(&exec(&store, &mut s, &[b"GET", b"p:k"]).await?)?,
      b"old"
    );

    assert_restore(&store, &mut s, b"60000", &payload, &[b"REPLACE"], OK_REPLY).await?;
    assert_eq!(
      parse_bulk(&exec(&store, &mut s, &[b"GET", b"p:k"]).await?)?,
      b"new"
    );
    let pttl = parse_int(&exec(&store, &mut s, &[b"PTTL", b"p:k"]).await?)?;
    assert!((1..=60_000).contains(&pttl));

    // ABSTTL with ttl == 0 stays persistent.
    assert_restore(
      &store,
      &mut s,
      b"0",
      &payload,
      &[b"REPLACE", b"ABSTTL"],
      OK_REPLY,
    )
    .await?;
    assert_cmd(&store, &mut s, &[b"PTTL", b"p:k"], b":-1\r\n").await?;

    // ABSTTL with future timestamp preserves the exact millisecond deadline.
    let future_ms = now_ms() + 120_000;
    let future_s = future_ms.to_string();
    let opts: &[&[u8]] = &[b"REPLACE", b"ABSTTL"];
    assert_restore(
      &store,
      &mut s,
      future_s.as_bytes(),
      &payload,
      opts,
      OK_REPLY,
    )
    .await?;
    assert_eq!(
      parse_int(&exec(&store, &mut s, &[b"PEXPIRETIME", b"p:k"]).await?)? as u64,
      future_ms
    );

    // Replacing a hash with a fresh hash must not retain stale fields.
    assert_cmd(
      &store,
      &mut s,
      &[b"HSET", b"p:col", b"stale", b"1"],
      b":1\r\n",
    )
    .await?;
    let new_hash = encode_dump_value(&SnapshotValue::Hash(vec![HashField {
      field: b"fresh".to_vec(),
      value: b"2".to_vec(),
      expire_at_ms: None,
    }]))
    .map_err(|_| "encode hash")?;
    let args: &[&[u8]] = &[b"RESTORE", b"p:col", b"0", &new_hash, b"REPLACE"];
    assert_cmd(&store, &mut s, args, OK_REPLY).await?;
    assert_cmd(&store, &mut s, &[b"HLEN", b"p:col"], b":1\r\n").await?;
    assert_cmd(&store, &mut s, &[b"HGET", b"p:col", b"stale"], NULL_BULK).await?;
    assert_eq!(
      parse_bulk(&exec(&store, &mut s, &[b"HGET", b"p:col", b"fresh"]).await?)?,
      b"2"
    );

    // Past ABSTTL with bad payload keeps live key; with valid payload deletes it.
    assert_restore(&store, &mut s, b"1", b"bad", opts, BAD_PAYLOAD_ERR).await?;
    assert_eq!(
      parse_bulk(&exec(&store, &mut s, &[b"GET", b"p:k"]).await?)?,
      b"new"
    );
    assert_restore(&store, &mut s, b"1", &payload, opts, OK_REPLY).await?;
    assert_cmd(&store, &mut s, &[b"GET", b"p:k"], NULL_BULK).await?;

    // Replacing with an empty collection deletes the existing key.
    assert_cmd(&store, &mut s, &[b"SET", b"p:k", b"alive"], OK_REPLY).await?;
    let empty_hash = encode_dump_value(&SnapshotValue::Hash(Vec::new())).map_err(|_| "encode")?;
    assert_restore(&store, &mut s, b"0", &empty_hash, &[b"REPLACE"], OK_REPLY).await?;
    assert_cmd(&store, &mut s, &[b"GET", b"p:k"], NULL_BULK).await?;

    // Expired key returns null on DUMP and can be restored without REPLACE.
    let exp_ms = (now_ms() - 1).to_string();
    assert_cmd(
      &store,
      &mut s,
      &[b"SET", b"p:k", b"gone", b"PXAT", exp_ms.as_bytes()],
      OK_REPLY,
    )
    .await?;
    assert_cmd(&store, &mut s, &[b"DUMP", b"p:k"], NULL_BULK).await?;
    assert_restore(&store, &mut s, b"0", &payload, &[], OK_REPLY).await?;
    assert_eq!(
      parse_bulk(&exec(&store, &mut s, &[b"GET", b"p:k"]).await?)?,
      b"new"
    );
    Ok(())
  })
}

#[test]
fn restore_rejects_corrupt_version_crc_trailing_and_options_preserving_old_value() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(3), 1);

    assert_cmd(&store, &mut s, &[b"SET", b"p:k", b"keep"], OK_REPLY).await?;
    let valid = encode_dump_value(&SnapshotValue::String(b"val".to_vec())).map_err(|_| "encode")?;
    let body_end = valid.len() - (DUMP_VERSION_LEN + DUMP_CHECKSUM_LEN);
    let rep: &[&[u8]] = &[b"REPLACE"];

    assert_restore(&store, &mut s, b"0", &valid[..5], rep, BAD_PAYLOAD_ERR).await?;
    assert_restore(&store, &mut s, b"0", b"", rep, BAD_PAYLOAD_ERR).await?;

    let mut bad_crc = valid.clone();
    if let Some(last) = bad_crc.last_mut() {
      *last ^= 0xff;
    }
    assert_restore(&store, &mut s, b"0", &bad_crc, rep, BAD_PAYLOAD_ERR).await?;

    let newer_ver = seal_with_version(valid[..body_end].to_vec(), DUMP_VERSION + 1);
    assert_restore(&store, &mut s, b"0", &newer_ver, rep, BAD_PAYLOAD_ERR).await?;
    let zero_ver = seal_with_version(valid[..body_end].to_vec(), 0);
    assert_restore(&store, &mut s, b"0", &zero_ver, rep, BAD_PAYLOAD_ERR).await?;
    let hash2_old = seal_with_version(vec![RDB_TYPE_HASH_2, 0], 11);
    assert_restore(&store, &mut s, b"0", &hash2_old, rep, BAD_PAYLOAD_ERR).await?;

    let mut trailing = valid[..body_end].to_vec();
    trailing.push(0x00);
    let trailing = seal_with_version(trailing, DUMP_VERSION);
    assert_restore(&store, &mut s, b"0", &trailing, rep, BAD_PAYLOAD_ERR).await?;

    let mut bad_len = vec![RDB_TYPE_STRING, 0x80];
    bad_len.extend_from_slice(&u32::MAX.to_be_bytes());
    let bad_len = seal_with_version(bad_len, DUMP_VERSION);
    assert_restore(&store, &mut s, b"0", &bad_len, rep, BAD_PAYLOAD_ERR).await?;

    let stream_val = SnapshotValue::Stream(Box::new(StreamRecord {
      listpack_li: Vec::new(),
      length: 0,
      last_id: StreamId::new(0, 0),
      first_id: StreamId::new(0, 0),
      max_deleted_id: StreamId::new(0, 0),
      entries_added: 0,
      group_li: Vec::new(),
    }));
    let stream_payload = encode_dump_value(&stream_val).map_err(|_| "encode stream")?;
    assert_restore(
      &store,
      &mut s,
      b"0",
      &stream_payload,
      rep,
      UNSUPPORTED_TYPE_ERR,
    )
    .await?;

    let hash_ttl = encode_dump_value(&SnapshotValue::Hash(vec![HashField {
      field: b"f".to_vec(),
      value: b"v".to_vec(),
      expire_at_ms: Some(now_ms() + 10_000),
    }]))
    .map_err(|_| "encode hash ttl")?;
    assert_restore(
      &store,
      &mut s,
      b"0",
      &hash_ttl,
      rep,
      UNSUPPORTED_FIELD_TTL_ERR,
    )
    .await?;

    assert_restore(&store, &mut s, b"-1", &valid, rep, INVALID_TTL_ERR).await?;
    assert_restore(&store, &mut s, b"abc", &valid, rep, INTEGER_ERR).await?;
    assert_restore(&store, &mut s, b"0", &valid, &[b"BOGUS"], SYNTAX_ERR).await?;
    assert_restore(&store, &mut s, b"0", &valid, &[b"IDLETIME"], SYNTAX_ERR).await?;
    assert_restore(
      &store,
      &mut s,
      b"0",
      &valid,
      &[b"IDLETIME", b"-1"],
      INVALID_IDLETIME_ERR,
    )
    .await?;
    assert_restore(
      &store,
      &mut s,
      b"0",
      &valid,
      &[b"IDLETIME", b"10"],
      UNSUPPORTED_IDLETIME_ERR,
    )
    .await?;
    assert_restore(
      &store,
      &mut s,
      b"0",
      &valid,
      &[b"FREQ", b"256"],
      INVALID_FREQ_ERR,
    )
    .await?;
    assert_restore(
      &store,
      &mut s,
      b"0",
      &valid,
      &[b"FREQ", b"5"],
      UNSUPPORTED_FREQ_ERR,
    )
    .await?;
    let both: &[&[u8]] = &[b"IDLETIME", b"1", b"FREQ", b"2"];
    assert_restore(&store, &mut s, b"0", &valid, both, SYNTAX_ERR).await?;

    assert_eq!(
      parse_bulk(&exec(&store, &mut s, &[b"GET", b"p:k"]).await?)?,
      b"keep"
    );
    Ok(())
  })
}

#[test]
fn dump_restore_access_checks_and_replica_replay() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(4);
    let mut s = session(org, 1);
    let payload =
      encode_dump_value(&SnapshotValue::String(b"rep".to_vec())).map_err(|_| "encode")?;

    assert_cmd(&store, &mut s, &[b"DUMP", b"other:k"], DENIED_ERR).await?;
    assert_cmd(
      &store,
      &mut s,
      &[b"RESTORE", b"other:k", b"0", &payload],
      DENIED_ERR,
    )
    .await?;

    let pos = ReplPos::new([b'e'; 40], 10);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(pos),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"k".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::String(b"orig".to_vec()),
        }),
        Action::Streaming,
      ],
      10,
    )
    .await?;
    rx.apply(
      vec![write_act(
        40,
        &[
          b"RESTORE",
          b"k",
          b"4102444800500",
          &payload,
          b"REPLACE",
          b"ABSTTL",
        ],
      )],
      40,
    )
    .await?;
    let ckpt = Checkpoint::load(&store, org)
      .await?
      .ok_or("missing checkpoint")?;
    assert_eq!(ckpt.pos.offset, 40);
    let mut reader = replica_session(org, ckpt.generation);
    assert_eq!(
      parse_bulk(&exec(&store, &mut reader, &[b"GET", b"k"]).await?)?,
      b"rep"
    );
    let ro_args: &[&[u8]] = &[b"RESTORE", b"k", b"0", &payload, b"REPLACE"];
    assert_cmd(&store, &mut reader, ro_args, READ_ONLY_ERR).await?;

    let mut rx2 = Receiver::open(&store, org).await?;
    assert!(
      rx2
        .apply(
          vec![
            Action::Continue(None),
            write_act(60, &[b"SET", b"k", b"partial"]),
            write_act(80, &[b"RESTORE", b"k", b"0", b"bad", b"REPLACE"]),
          ],
          80,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(ckpt));
    assert_eq!(
      parse_bulk(&exec(&store, &mut reader, &[b"GET", b"k"]).await?)?,
      b"rep"
    );
    Ok(())
  })
}

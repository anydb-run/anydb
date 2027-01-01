//! Integration tests for `VK3_42`: tenant-scoped `INFO`, `ROLE`, and `TIME`.

use std::{
  error::Error,
  process::id as process_id,
  rc::Rc,
  str::from_utf8,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{ApiTokenIssueReq, CapMask, TenantPlaneSpi, VALKEY_ALL, ValkeyOp};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::Receiver,
  wire::{ServeCfg, serve},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{
  ReplPos, ReplicaAction, ReplicaApply, ReplicaWrite, SnapshotEntry, SnapshotValue,
};
use hio::{
  Either, MockRuntime, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  join, select,
  tcp::{TcpStream, connect, listen},
  time::sleep,
};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const SYNTAX_ERR: &[u8] = b"-ERR syntax error\r\n";

fn session(org: u64, resource: u64, generation: u64, db: u64, access: Access) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(resource),
    user: UserId::new(1),
    generation,
    db,
    access,
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
}

fn master_access(prefix: &[u8], read: bool) -> Access {
  Access {
    prefix: prefix.to_vec(),
    read,
    write: true,
    script: false,
    replica: false,
  }
}

fn replica_access(prefix: &[u8]) -> Access {
  Access {
    prefix: prefix.to_vec(),
    read: true,
    write: false,
    script: false,
    replica: true,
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

fn decode_bulk(raw: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut at = 0;
  let head = take_crlf(raw, &mut at)?;
  let len_raw = head.strip_prefix(b"$").ok_or("expected bulk string")?;
  let len: usize = from_utf8(len_raw)?.parse()?;
  let end = at.checked_add(len).ok_or("bulk length overflow")?;
  let body = raw.get(at..end).ok_or("truncated bulk payload")?;
  if raw.get(end..end + 2) != Some(b"\r\n") {
    return Err("missing trailing CRLF after bulk payload".into());
  }
  if end + 2 != raw.len() {
    return Err("unexpected trailing bytes after bulk string".into());
  }
  Ok(body.to_vec())
}

fn decode_bulk_str(raw: &[u8]) -> Result<String, Box<dyn Error>> {
  Ok(String::from_utf8(decode_bulk(raw)?)?)
}

#[derive(Debug, PartialEq, Eq)]
enum SimpleFrame {
  Bulk(Vec<u8>),
  Int(i64),
  Array(Vec<SimpleFrame>),
}

fn decode_frame(raw: &[u8], at: &mut usize) -> Result<SimpleFrame, Box<dyn Error>> {
  let head = take_crlf(raw, at)?;
  let (&tag, rest) = head.split_first().ok_or("empty RESP line")?;
  match tag {
    b'$' => {
      let len: usize = from_utf8(rest)?.parse()?;
      let end = (*at).checked_add(len).ok_or("bulk length overflow")?;
      let body = raw.get(*at..end).ok_or("truncated bulk body")?.to_vec();
      if raw.get(end..end + 2) != Some(b"\r\n") {
        return Err("missing trailing CRLF".into());
      }
      *at = end + 2;
      Ok(SimpleFrame::Bulk(body))
    }
    b':' => Ok(SimpleFrame::Int(from_utf8(rest)?.parse()?)),
    b'*' => {
      let count: usize = from_utf8(rest)?.parse()?;
      let mut items = Vec::with_capacity(count);
      for _ in 0..count {
        items.push(decode_frame(raw, at)?);
      }
      Ok(SimpleFrame::Array(items))
    }
    _ => Err("unexpected RESP frame type".into()),
  }
}

fn parse_frame(raw: &[u8]) -> Result<SimpleFrame, Box<dyn Error>> {
  let mut at = 0;
  let frame = decode_frame(raw, &mut at)?;
  if at != raw.len() {
    return Err("unexpected trailing bytes".into());
  }
  Ok(frame)
}

fn section_titles(info: &str) -> Vec<&str> {
  info
    .lines()
    .filter_map(|line| line.strip_prefix("# "))
    .collect()
}

fn info_field<'a>(info: &'a str, key: &str) -> Result<&'a str, Box<dyn Error>> {
  for line in info.split("\r\n") {
    if let Some(rest) = line.strip_prefix(key).and_then(|s| s.strip_prefix(':')) {
      return Ok(rest);
    }
  }
  Err(format!("missing INFO field {key} in:\n{info}").into())
}

fn assert_no_host_or_secret_leaks(text: &str, forbidden: &[&str]) {
  let lower = text.to_ascii_lowercase();
  for key in [
    "run_id:",
    "executable:",
    "config_file:",
    "gcc_version:",
    "master_host:",
    "master_port:",
    "tcp_port:",
  ] {
    assert!(!lower.contains(key), "leaked host field {key} in: {text}");
  }
  for secret in forbidden {
    assert!(
      !text.contains(secret),
      "leaked forbidden value {secret} in: {text}"
    );
  }
}

#[test]
fn vk3_42_info_sections_defaults_dedup_and_unknown() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(42, 4201, 4201, 3, master_access(b"p:", true));
    sess.version = RespVersion::Resp3;

    // Default (no section args) matches default, all, and everything.
    let expected = decode_bulk_str(&run(&store, &mut sess, &resp_cmd(&[b"INFO"])).await?)?;
    assert_eq!(
      section_titles(&expected),
      vec![
        "Server",
        "Clients",
        "Memory",
        "Stats",
        "Replication",
        "CPU",
        "Keyspace"
      ]
    );
    assert!(expected.contains("server:anydb\r\n"));
    assert!(expected.contains("valkey_version:9.2.2\r\n"));
    assert!(expected.contains("redis_version:9.2.2\r\n"));
    assert!(expected.contains("redis_mode:standalone\r\n"));
    assert!(!info_field(&expected, "os")?.is_empty());
    assert_eq!(info_field(&expected, "arch_bits")?, usize::BITS.to_string());
    assert_eq!(
      info_field(&expected, "process_id")?,
      process_id().to_string()
    );
    let _uptime: u64 = info_field(&expected, "uptime_in_seconds")?.parse()?;
    assert!(expected.contains("selected_db:3\r\n"));
    assert!(expected.contains("resp_version:3\r\n"));
    let connected: u64 = info_field(&expected, "connected_clients")?.parse()?;
    assert!(connected >= 1);
    assert!(expected.contains("blocked_clients:0\r\n"));
    let used_memory: u64 = info_field(&expected, "used_memory")?.parse()?;
    let used_rss: u64 = info_field(&expected, "used_memory_rss")?.parse()?;
    let used_peak: u64 = info_field(&expected, "used_memory_peak")?.parse()?;
    if cfg!(target_os = "linux") {
      assert!(used_memory > 0 && used_rss > 0 && used_peak >= used_rss);
    }
    assert!(expected.contains("maxmemory:0\r\n"));
    assert!(expected.contains("maxmemory_policy:noeviction\r\n"));
    let cmds_before: u64 = info_field(&expected, "total_commands_processed")?.parse()?;
    assert!(cmds_before > 0);
    assert!(expected.contains("role:master\r\n"));
    assert!(expected.contains("connected_slaves:0\r\n"));
    assert!(expected.contains("master_repl_offset:0\r\n"));
    for cpu_key in ["used_cpu_sys", "used_cpu_user"] {
      let raw = info_field(&expected, cpu_key)?;
      let (whole, frac) = raw.split_once('.').ok_or("missing decimal in CPU metric")?;
      assert!(!whole.is_empty() && whole.bytes().all(|b| b.is_ascii_digit()));
      assert_eq!(frac.len(), 6);
      assert!(frac.bytes().all(|b| b.is_ascii_digit()));
      let val: f64 = raw.parse()?;
      assert!(val.is_finite() && val >= 0.0);
    }
    assert_no_host_or_secret_leaks(&expected, &["4201", "4202", "secret"]);

    for meta in [b"default".as_slice(), b"ALL", b"Everything"] {
      let body = decode_bulk_str(&run(&store, &mut sess, &resp_cmd(&[b"INFO", meta])).await?)?;
      assert_eq!(section_titles(&body), section_titles(&expected));
      assert_eq!(
        info_field(&body, "valkey_version")?,
        info_field(&expected, "valkey_version")?
      );
      assert_eq!(
        info_field(&body, "redis_version")?,
        info_field(&expected, "redis_version")?
      );
      if cfg!(target_os = "linux") {
        assert!(info_field(&body, "used_memory")?.parse::<u64>()? > 0);
      }
    }

    // Individual sections contain only their own heading and expected fields.
    for (arg, title) in [
      (b"server".as_slice(), "Server"),
      (b"CLIENTS", "Clients"),
      (b"MeMoRy", "Memory"),
      (b"stats", "Stats"),
      (b"Replication", "Replication"),
      (b"cpu", "CPU"),
      (b"keyspace", "Keyspace"),
    ] {
      let body = decode_bulk_str(&run(&store, &mut sess, &resp_cmd(&[b"INFO", arg])).await?)?;
      assert_eq!(section_titles(&body), vec![title]);
      if title == "Memory" {
        let mem: u64 = info_field(&body, "used_memory")?.parse()?;
        if cfg!(target_os = "linux") {
          assert!(mem > 0);
        }
        assert_eq!(info_field(&body, "maxmemory")?, "0");
        assert_eq!(info_field(&body, "maxmemory_policy")?, "noeviction");
      } else if title == "Stats" {
        let cmds_after: u64 = info_field(&body, "total_commands_processed")?.parse()?;
        assert!(cmds_after > cmds_before);
      } else if title == "CPU" {
        assert!(info_field(&body, "used_cpu_sys")?.parse::<f64>()? >= 0.0);
        assert!(info_field(&body, "used_cpu_user")?.parse::<f64>()? >= 0.0);
      }
    }

    // Repeated section groups are deduplicated in canonical order.
    let group_a = decode_bulk_str(
      &run(
        &store,
        &mut sess,
        &resp_cmd(&[b"INFO", b"replication", b"server", b"SERVER"]),
      )
      .await?,
    )?;
    assert_eq!(section_titles(&group_a), vec!["Server", "Replication"]);

    let group_b = decode_bulk_str(
      &run(
        &store,
        &mut sess,
        &resp_cmd(&[b"INFO", b"keyspace", b"clients", b"CLIENTS"]),
      )
      .await?,
    )?;
    assert_eq!(section_titles(&group_b), vec!["Clients", "Keyspace"]);

    let group_c = decode_bulk_str(
      &run(
        &store,
        &mut sess,
        &resp_cmd(&[b"INFO", b"cpu", b"stats", b"memory", b"MEMORY"]),
      )
      .await?,
    )?;
    assert_eq!(section_titles(&group_c), vec!["Memory", "Stats", "CPU"]);

    // Unknown and node-level sections return empty bulk string without errors.
    for unknown in [
      &[b"INFO".as_slice(), b"unknown".as_slice()][..],
      &[b"INFO".as_slice(), b"os".as_slice(), b"cluster".as_slice()][..],
    ] {
      let body = decode_bulk_str(&run(&store, &mut sess, &resp_cmd(unknown)).await?)?;
      assert!(body.is_empty());
    }

    let mixed = decode_bulk_str(
      &run(
        &store,
        &mut sess,
        &resp_cmd(&[b"INFO", b"server", b"nonexistent"]),
      )
      .await?,
    )?;
    assert_eq!(section_titles(&mixed), vec!["Server"]);
    TestResult::Ok(())
  })
}

#[test]
fn vk3_42_role_and_info_replication_master_and_replica_states() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(42);
    let resource = 4210;
    let secret_source = "secret-upstream.internal:6379";
    let other_resource = "other-tenant-db";

    // Master role and INFO replication.
    let mut master = session(42, 4211, 4211, 0, master_access(b"", true));
    assert_eq!(
      parse_frame(&run(&store, &mut master, &resp_cmd(&[b"ROLE"])).await?)?,
      SimpleFrame::Array(vec![
        SimpleFrame::Bulk(b"master".to_vec()),
        SimpleFrame::Int(0),
        SimpleFrame::Array(Vec::new()),
      ])
    );
    assert_eq!(
      run(&store, &mut master, &resp_cmd(&[b"ROLE", b"extra"])).await?,
      SYNTAX_ERR
    );

    // Unsynced replica: no checkpoint and no staging marker.
    let mut replica = session(42, resource, 1, 0, replica_access(b""));
    assert_eq!(
      parse_frame(&run(&store, &mut replica, &resp_cmd(&[b"ROLE"])).await?)?,
      SimpleFrame::Array(vec![
        SimpleFrame::Bulk(b"slave".to_vec()),
        SimpleFrame::Bulk(Vec::new()),
        SimpleFrame::Int(0),
        SimpleFrame::Bulk(b"connect".to_vec()),
        SimpleFrame::Int(0),
      ])
    );
    let unsynced =
      decode_bulk_str(&run(&store, &mut replica, &resp_cmd(&[b"INFO", b"replication"])).await?)?;
    assert!(unsynced.contains("role:slave\r\n"));
    assert!(unsynced.contains("master_link_status:down\r\n"));
    assert!(unsynced.contains("master_sync_in_progress:0\r\n"));
    assert!(unsynced.contains(&format!("master_replid:{}\r\n", "0".repeat(40))));
    assert!(unsynced.contains("slave_repl_offset:0\r\n"));

    // Syncing replica: full resync snapshot started, not yet published.
    let repl_id = [b'a'; 40];
    let mut rx = Receiver::open_for(&store, org, resource, secret_source).await?;
    assert_eq!(
      rx.apply(
        vec![
          ReplicaAction::FullResync(ReplPos::new(repl_id, 10)),
          ReplicaAction::Snapshot(SnapshotEntry {
            db_id: 0,
            key: b"k".to_vec(),
            value: SnapshotValue::String(b"v".to_vec()),
            expire_at_ms: None,
          }),
        ],
        10,
      )
      .await?,
      None
    );
    assert_eq!(
      parse_frame(&run(&store, &mut replica, &resp_cmd(&[b"ROLE"])).await?)?,
      SimpleFrame::Array(vec![
        SimpleFrame::Bulk(b"slave".to_vec()),
        SimpleFrame::Bulk(Vec::new()),
        SimpleFrame::Int(0),
        SimpleFrame::Bulk(b"sync".to_vec()),
        SimpleFrame::Int(0),
      ])
    );
    let syncing =
      decode_bulk_str(&run(&store, &mut replica, &resp_cmd(&[b"INFO", b"replication"])).await?)?;
    assert!(syncing.contains("master_link_status:down\r\n"));
    assert!(syncing.contains("master_sync_in_progress:1\r\n"));
    assert_no_host_or_secret_leaks(&syncing, &[secret_source, "6379", other_resource]);

    // Caught-up replica: snapshot published and incremental write applied.
    assert_eq!(
      rx.apply(vec![ReplicaAction::Streaming], 10).await?,
      Some(10)
    );
    assert_eq!(
      rx.apply(
        vec![ReplicaAction::Write(ReplicaWrite {
          offset: Some(42),
          arg_li: vec![b"SET".to_vec(), b"k2".to_vec(), b"v2".to_vec()],
        })],
        42,
      )
      .await?,
      Some(42)
    );
    let role_raw = run(&store, &mut replica, &resp_cmd(&[b"ROLE"])).await?;
    assert_eq!(
      parse_frame(&role_raw)?,
      SimpleFrame::Array(vec![
        SimpleFrame::Bulk(b"slave".to_vec()),
        SimpleFrame::Bulk(Vec::new()),
        SimpleFrame::Int(0),
        SimpleFrame::Bulk(b"connected".to_vec()),
        SimpleFrame::Int(42),
      ])
    );
    assert_no_host_or_secret_leaks(
      from_utf8(&role_raw)?,
      &[secret_source, "6379", other_resource],
    );
    let caught_up =
      decode_bulk_str(&run(&store, &mut replica, &resp_cmd(&[b"INFO", b"replication"])).await?)?;
    assert!(caught_up.contains("role:slave\r\n"));
    assert!(caught_up.contains("master_link_status:up\r\n"));
    assert!(caught_up.contains("master_sync_in_progress:0\r\n"));
    assert!(caught_up.contains(&format!("master_replid:{}\r\n", "a".repeat(40))));
    assert!(caught_up.contains("slave_repl_offset:42\r\n"));
    assert_no_host_or_secret_leaks(&caught_up, &[secret_source, "6379", other_resource]);
    TestResult::Ok(())
  })
}

#[test]
fn vk3_42_info_keyspace_prefix_expiry_and_isolation() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut writer = session(42, 4221, 4221, 2, master_access(b"", true));
    let mut scoped = session(42, 4221, 4221, 2, master_access(b"app:", true));
    let mut blind = session(42, 4221, 4221, 2, master_access(b"app:", false));
    let mut other = session(42, 4222, 4222, 2, master_access(b"app:", true));

    // Empty database omits the db line.
    let empty =
      decode_bulk_str(&run(&store, &mut scoped, &resp_cmd(&[b"INFO", b"keyspace"])).await?)?;
    assert_eq!(empty, "# Keyspace\r\n");

    let future_ms = (now_ms() + 60_000).to_string();
    let past_ms = "1".to_owned();
    assert_eq!(
      run(&store, &mut writer, &resp_cmd(&[b"SET", b"app:live", b"1"])).await?,
      b"+OK\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut writer,
        &resp_cmd(&[b"SET", b"app:ttl", b"2", b"PXAT", future_ms.as_bytes()]),
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut writer,
        &resp_cmd(&[b"SET", b"app:expired", b"3", b"PXAT", past_ms.as_bytes()]),
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut writer,
        &resp_cmd(&[b"SET", b"secret:other", b"4"]),
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(
      run(&store, &mut other, &resp_cmd(&[b"SET", b"app:peer", b"5"])).await?,
      b"+OK\r\n"
    );

    let keyspace =
      decode_bulk_str(&run(&store, &mut scoped, &resp_cmd(&[b"INFO", b"keyspace"])).await?)?;
    let avg_ttl: u64 = keyspace
      .strip_prefix("# Keyspace\r\ndb2:keys=2,expires=1,avg_ttl=")
      .and_then(|rest| rest.strip_suffix("\r\n"))
      .ok_or("unexpected keyspace format")?
      .parse()?;
    assert!(avg_ttl > 0 && avg_ttl <= 60_000);
    assert!(!keyspace.contains("secret:other"));
    assert!(!keyspace.contains("4222"));

    // Read-denied session must not disclose key counts.
    let denied =
      decode_bulk_str(&run(&store, &mut blind, &resp_cmd(&[b"INFO", b"keyspace"])).await?)?;
    assert_eq!(denied, "# Keyspace\r\n");

    let other_ks =
      decode_bulk_str(&run(&store, &mut other, &resp_cmd(&[b"INFO", b"keyspace"])).await?)?;
    assert_eq!(other_ks, "# Keyspace\r\ndb2:keys=1,expires=0,avg_ttl=0\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn vk3_42_time_units_precision_and_arity() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = session(42, 4231, 4231, 0, master_access(b"", true));

    assert_eq!(
      run(&store, &mut sess, &resp_cmd(&[b"TIME", b"extra"])).await?,
      SYNTAX_ERR
    );

    let before = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let mut saw_sub_ms = false;
    for _ in 0..512 {
      let raw = run(&store, &mut sess, &resp_cmd(&[b"TIME"])).await?;
      let SimpleFrame::Array(items) = parse_frame(&raw)? else {
        return Err("TIME must return an array".into());
      };
      let [SimpleFrame::Bulk(sec_raw), SimpleFrame::Bulk(usec_raw)] = items.as_slice() else {
        return Err("TIME must return [secs, micros] bulk array".into());
      };
      assert!(sec_raw.iter().all(u8::is_ascii_digit));
      assert!(usec_raw.iter().all(u8::is_ascii_digit));
      let secs: u64 = from_utf8(sec_raw)?.parse()?;
      let micros: u32 = from_utf8(usec_raw)?.parse()?;
      assert!(secs >= before);
      assert!(secs <= before + 5);
      assert!(micros < 1_000_000);
      if micros % 1_000 != 0 {
        saw_sub_ms = true;
        break;
      }
    }
    assert!(
      saw_sub_ms,
      "TIME microseconds must not be quantized to whole milliseconds"
    );
    TestResult::Ok(())
  })
}

async fn read_one_reply(stream: &mut TcpStream) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut buf = Vec::new();
  loop {
    let (n, chunk) = stream.read(vec![0; 4096]).await;
    let n = n?;
    if n == 0 {
      return Err("stream closed before reply completed".into());
    }
    buf.extend_from_slice(&chunk[..n]);
    if parse_frame(&buf).is_ok() {
      return Ok(buf);
    }
    if buf.starts_with(b"+") && buf.ends_with(b"\r\n") {
      return Ok(buf);
    }
  }
}

#[test]
fn vk3_42_wire_info_counts_connected_clients_and_commands() -> TestResult {
  Runtime::new()?.block_on(async {
    let store = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(store.clone())?);
    plane.bootstrap_root(EngineMask::ALL).await?;
    let tenant = TenantId::ROOT;
    let admin = PrincipalId::new(1).ok_or("root")?;
    let id = plane
      .valkey_control(tenant, admin, ValkeyOp::Enable)
      .await?;
    plane
      .valkey_control(
        tenant,
        admin,
        ValkeyOp::AclSet {
          principal: admin,
          db: 0,
          prefix: b"p:".to_vec(),
          mask: VALKEY_ALL,
        },
      )
      .await?;
    let issued = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: tenant,
        caller_principal_id: admin,
        principal_id: None,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        label: "vk3-42-wire",
        engine_mask: EngineMask::one(EngineId::VALKEY).ok_or("mask")?,
        cap_mask: CapMask::from_raw(VALKEY_ALL),
        resource_id: Some(id),
        expires_ms: None,
      })
      .await?;

    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = serve(
      listener,
      Rc::clone(&plane),
      store.clone(),
      store.clone(),
      ServeCfg::new(1, 1000),
      stop.token(),
    );

    let client = async {
      let auth = format!("AUTH {} {}\r\n", id.get(), issued.token).into_bytes();
      let mut c1 = connect(addr).await?;
      let mut c2 = connect(addr).await?;
      c1.write_all(auth.clone()).await.0?;
      assert_eq!(read_one_reply(&mut c1).await?, b"+OK\r\n");
      c2.write_all(auth).await.0?;
      assert_eq!(read_one_reply(&mut c2).await?, b"+OK\r\n");

      c2.write_all(b"PING\r\n".to_vec()).await.0?;
      assert_eq!(read_one_reply(&mut c2).await?, b"+PONG\r\n");

      c1.write_all(b"INFO\r\n".to_vec()).await.0?;
      let info_one = decode_bulk_str(&read_one_reply(&mut c1).await?)?;
      assert_eq!(info_field(&info_one, "connected_clients")?, "2");
      let cmds_one: u64 = info_field(&info_one, "total_commands_processed")?.parse()?;
      assert!(cmds_one >= 4);

      c2.write_all(b"QUIT\r\n".to_vec()).await.0?;
      assert_eq!(read_one_reply(&mut c2).await?, b"+OK\r\n");
      let (eof, _) = c2.read(vec![0; 16]).await;
      assert_eq!(eof?, 0);

      c1.write_all(b"INFO clients stats\r\n".to_vec()).await.0?;
      let info_two = decode_bulk_str(&read_one_reply(&mut c1).await?)?;
      assert_eq!(info_field(&info_two, "connected_clients")?, "1");
      let cmds_two: u64 = info_field(&info_two, "total_commands_processed")?.parse()?;
      assert!(cmds_two >= cmds_one + 2);

      stop.abort();
      TestResult::Ok(())
    };

    let (srv_res, cli_res) = match select(join(server, client), sleep(Duration::from_secs(5))).await
    {
      Either::Left(pair) => pair,
      Either::Right(()) => return Err("vk3_42 wire test timed out".into()),
    };
    cli_res?;
    srv_res?;
    TestResult::Ok(())
  })
}

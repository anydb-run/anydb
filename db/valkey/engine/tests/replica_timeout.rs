//! Replica link progress timeout release, checkpoint resume and lease handoff.

use core::str::from_utf8;
use std::{
  error::Error,
  net::Ipv4Addr,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_mock_kv::MemKvStore;
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{LeaseToken, Receiver, renew_lease, try_acquire_lease},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{
  ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaCfg, SnapshotEntry, SnapshotValue,
  replica_connect, replicaof_run,
};
use hio::{
  Either, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  select,
  tcp::{TcpStream, listen},
  time::sleep,
};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

fn session(org: OrgId, resource: u64, generation: u64, db: u64) -> Session {
  Session {
    org,
    resource: DatabaseId::new(resource),
    user: UserId::new(2),
    generation,
    db,
    access: Access {
      read: true,
      write: true,
      script: true,
      replica: true,
      ..Default::default()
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

fn snapshot(db_id: u64, value: &[u8]) -> Action {
  Action::Snapshot(SnapshotEntry {
    db_id,
    key: b"x".to_vec(),
    value: SnapshotValue::String(value.to_vec()),
    expire_at_ms: None,
  })
}

async fn read_wire_command(
  stream: &mut TcpStream,
  pending: &mut Vec<u8>,
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  use anydb_valkey_proto::{Error as ProtoError, RespDecoder, RespFrame};
  loop {
    let parsed = {
      let mut decoder = RespDecoder::new(pending.as_slice());
      match decoder.next_frame() {
        Ok(Some(RespFrame::Array(Some(item_li)))) => {
          let used = decoder.position();
          let mut arg_li = Vec::with_capacity(item_li.len());
          for item in item_li {
            match item {
              RespFrame::Bulk(Some(raw)) | RespFrame::Simple(raw) => arg_li.push(raw.to_vec()),
              _ => return Err("unexpected replica command argument".into()),
            }
          }
          Some((used, arg_li))
        }
        Ok(Some(_)) => return Err("unexpected replica command frame".into()),
        Ok(None) | Err(ProtoError::Incomplete) => None,
        Err(err) => return Err(err.into()),
      }
    };
    if let Some((used, arg_li)) = parsed {
      pending.drain(..used);
      return Ok(arg_li);
    }
    let (result, buf) = stream.read(vec![0_u8; 4096]).await;
    let cnt = result?;
    if cnt == 0 {
      return Err("replica closed before sending a command".into());
    }
    pending.extend_from_slice(&buf[..cnt]);
  }
}

async fn write_wire(stream: &mut TcpStream, bytes: Vec<u8>) -> TestResult {
  let (result, _buf) = stream.write_all(bytes).await;
  result?;
  stream.flush().await?;
  Ok(())
}

async fn wire_handshake(
  stream: &mut TcpStream,
  pending: &mut Vec<u8>,
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  let ping = read_wire_command(stream, pending).await?;
  assert!(ping[0].eq_ignore_ascii_case(b"PING"));
  write_wire(stream, b"+PONG\r\n".to_vec()).await?;
  for _ in 0..3 {
    let replconf = read_wire_command(stream, pending).await?;
    assert!(replconf[0].eq_ignore_ascii_case(b"REPLCONF"));
    write_wire(stream, b"+OK\r\n".to_vec()).await?;
  }
  read_wire_command(stream, pending).await
}

async fn wait_wire_close(stream: &mut TcpStream) -> TestResult {
  let deadline = Instant::now() + Duration::from_secs(5);
  loop {
    let remain = deadline.saturating_duration_since(Instant::now());
    if remain.is_zero() {
      return Err("timed out waiting for the replica to close".into());
    }
    match select(stream.read(vec![0_u8; 128]), sleep(remain)).await {
      Either::Left((result, _buf)) => {
        if result? == 0 {
          return Ok(());
        }
      }
      Either::Right(()) => return Err("timed out waiting for the replica to close".into()),
    }
  }
}

async fn renew_until_dropped(
  store: &MemKvStore,
  org: OrgId,
  resource: u64,
  token: LeaseToken,
  ttl_ms: u64,
) -> TestResult {
  loop {
    sleep(Duration::from_millis(40)).await;
    if !renew_lease(store, org, resource, token, ttl_ms, now_ms()).await? {
      return Err("lease renewal lost".into());
    }
  }
}

#[test]
fn timeout_releases_the_link_and_resumes_from_the_durable_checkpoint() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let repl_id = [b'c'; 40];
    let base = 400_u64;
    let seed = ReplPos::new(repl_id, base);
    let mut initial = Receiver::open(&store, org).await?;
    initial
      .apply(
        vec![
          Action::FullResync(seed),
          snapshot(0, b"seed"),
          Action::Streaming,
        ],
        base,
      )
      .await?;
    let saved = initial.checkpoint().ok_or("missing seed checkpoint")?;
    drop(initial);

    let set1 = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\nv1\r\n".to_vec();
    let set2 = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\nv2\r\n".to_vec();
    let first_end = base + set1.len() as u64;
    let second_end = first_end + set2.len() as u64;
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let server = hio::spawn_local(async move {
      let (mut stream, _peer) = listener.accept().await?;
      let mut pending = Vec::new();
      let psync = wire_handshake(&mut stream, &mut pending).await?;
      assert_eq!(
        psync,
        vec![
          b"PSYNC".to_vec(),
          repl_id.to_vec(),
          (base + 1).to_string().into_bytes()
        ]
      );
      write_wire(&mut stream, b"+CONTINUE\r\n".to_vec()).await?;
      write_wire(&mut stream, set1).await?;
      wait_wire_close(&mut stream).await?;

      let (mut stream, _peer) = listener.accept().await?;
      let mut pending = Vec::new();
      let psync = wire_handshake(&mut stream, &mut pending).await?;
      assert_eq!(
        psync,
        vec![
          b"PSYNC".to_vec(),
          repl_id.to_vec(),
          (first_end + 1).to_string().into_bytes()
        ]
      );
      write_wire(&mut stream, b"+CONTINUE\r\n".to_vec()).await?;
      write_wire(&mut stream, set2).await?;
      loop {
        let ack = read_wire_command(&mut stream, &mut pending).await?;
        assert!(ack[0].eq_ignore_ascii_case(b"REPLCONF"));
        assert!(ack[1].eq_ignore_ascii_case(b"ACK"));
        let offset = from_utf8(&ack[2])?.parse::<u64>()?;
        if offset == second_end {
          break;
        }
        assert_eq!(offset, first_end);
      }
      drop(stream);
      TestResult::Ok(())
    });

    let abort = AbortSource::new();
    let token = abort.token();
    let timeout = Duration::from_millis(150);
    let mut cfg = ReplicaCfg::new("127.0.0.1", addr.port(), 6379).with_progress_timeout(timeout);
    cfg.checkpoint = Some(saved.pos);
    let stream = replica_connect(&cfg, &token).await?;
    let receiver = Receiver::open(&store, org).await?;
    let started = Instant::now();
    let err = replicaof_run(cfg, stream, receiver, &token)
      .await
      .err()
      .ok_or("stalled link did not time out")?;
    let elapsed = started.elapsed();
    assert!(
      format!("{err}").contains("made no progress"),
      "unexpected timeout error: {err}"
    );
    assert!(
      elapsed >= timeout && elapsed < timeout + Duration::from_millis(200),
      "timeout took {elapsed:?}"
    );

    let resumed = Receiver::open(&store, org)
      .await?
      .checkpoint()
      .ok_or("missing resumed checkpoint")?;
    assert_eq!(resumed.generation, saved.generation);
    assert_eq!(resumed.pos, ReplPos::new(repl_id, first_end));

    let mut cfg =
      ReplicaCfg::new("127.0.0.1", addr.port(), 6379).with_progress_timeout(Duration::from_secs(2));
    cfg.checkpoint = Some(resumed.pos);
    let stream = replica_connect(&cfg, &token).await?;
    let receiver = Receiver::open(&store, org).await?;
    let result = replicaof_run(cfg, stream, receiver, &token).await;
    assert!(result.is_err(), "closing the primary ends the link");
    server.await??;

    let mut reader = session(org, 1, resumed.generation, 0);
    assert_eq!(run(&store, &mut reader, "GET k\r\n").await?, "$2\r\nv2\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn stalled_stream_timeout_stops_old_lease_renewal() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let resource = 7_u64;
    let source = "a:6379";
    let repl_id = [b'd'; 40];
    let base = 400_u64;
    let seed = ReplPos::new(repl_id, base);
    let ttl_ms = 160_u64;
    let token = try_acquire_lease(&store, org, resource, 11, ttl_ms, now_ms())
      .await?
      .ok_or("lease not acquired")?;
    let mut initial = Receiver::open_for(&store, org, resource, source)
      .await?
      .with_lease(token);
    initial
      .apply(
        vec![
          Action::FullResync(seed),
          snapshot(0, b"seed"),
          Action::Streaming,
        ],
        base,
      )
      .await?;
    let saved = initial.checkpoint().ok_or("missing seed checkpoint")?;
    drop(initial);

    let set = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\nv1\r\n".to_vec();
    let first_end = base + set.len() as u64;
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let server = hio::spawn_local(async move {
      let (mut stream, _peer) = listener.accept().await?;
      let mut pending = Vec::new();
      let _psync = wire_handshake(&mut stream, &mut pending).await?;
      write_wire(&mut stream, b"+CONTINUE\r\n".to_vec()).await?;
      write_wire(&mut stream, set).await?;
      wait_wire_close(&mut stream).await?;
      TestResult::Ok(())
    });

    let abort = AbortSource::new();
    let token_abort = abort.token();
    let timeout = Duration::from_millis(120);
    let mut cfg = ReplicaCfg::new("127.0.0.1", addr.port(), 6379).with_progress_timeout(timeout);
    cfg.checkpoint = Some(saved.pos);
    let stream = replica_connect(&cfg, &token_abort).await?;
    let receiver = Receiver::open_for(&store, org, resource, source)
      .await?
      .with_lease(token);
    let started = Instant::now();
    let connected = replicaof_run(cfg, stream, receiver, &token_abort);
    let maintain = renew_until_dropped(&store, org, resource, token, ttl_ms);
    let err = match select(connected, maintain).await {
      Either::Left(result) => result.err().ok_or("stalled link did not time out")?,
      Either::Right(result) => {
        result?;
        return Err("lease renewal ended before the link".into());
      }
    };
    let elapsed = started.elapsed();
    assert!(
      format!("{err}").contains("made no progress"),
      "unexpected timeout error: {err}"
    );
    assert!(
      elapsed >= timeout && elapsed < timeout + Duration::from_millis(200),
      "timeout took {elapsed:?}"
    );

    // Dropping the losing renewal branch must stop extending the old lease.
    sleep(Duration::from_millis(ttl_ms + 100)).await;
    assert!(
      !renew_lease(&store, org, resource, token, ttl_ms, now_ms()).await?,
      "old lease was still renewed after the link timed out"
    );
    let next = try_acquire_lease(&store, org, resource, 12, ttl_ms, now_ms())
      .await?
      .ok_or("lease takeover failed")?;
    assert!(next.epoch > token.epoch);
    server.await??;

    let resumed = Receiver::open_for(&store, org, resource, source)
      .await?
      .checkpoint()
      .ok_or("missing checkpoint")?;
    assert_eq!(resumed.pos, ReplPos::new(repl_id, first_end));
    TestResult::Ok(())
  })
}

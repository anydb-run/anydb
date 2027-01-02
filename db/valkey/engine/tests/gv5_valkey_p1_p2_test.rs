//! Regression tests for Wave B3 Valkey P1-P2 fixes (`GV5_48`..`GV5_51`, `GV5_54`, `GV5_77`).

use core::{future::Future, time::Duration};
use std::{error::Error, net::SocketAddr, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::{
  ApiTokenIssueReq, ApiTokenRevokeReq, CapMask, TenantPlaneSpi, VALKEY_ALL, ValkeyOp,
};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use anydb_usage::{
  KvUsageStore, SUBJECT_DB, UsageTarget, all_colocated_range, channel_pair, decode_usage_delta_row,
};
use anydb_valkey_engine::{
  Access, METERING_ENABLED, Meter, PipelineOutcome, ReplySink, Session,
  replica::Receiver,
  wire::{Listeners, PlainAccept, ServeCfg, serve_listeners},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{ReplPos, ReplicaAction, ReplicaApply};
use hio::{
  Either, MockRuntime, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  select,
  tcp::{TcpStream, connect, listen},
  time::sleep,
  try_spawn_local,
};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const NOAUTH: &str = "-NOAUTH Authentication required.\r\n";
const NOPERM: &str = "-NOPERM access denied\r\n";
const READONLY_ERR: &str = "-READONLY You can't write against a read only replica.\r\n";
const REFRESH: Duration = Duration::from_millis(50);

fn make_session(org: u64, resource: u64, write: bool, replica: bool) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(resource),
    user: UserId::new(1),
    generation: resource,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write,
      script: true,
      replica,
    },
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
}

async fn run_session(
  store: &MemKvStore,
  session: &mut Session,
  req: &[u8],
) -> Result<String, Box<dyn Error>> {
  let (tx, _rx) = channel_pair(64);
  let meter = Meter::new(tx.sink());
  let abort = AbortSource::new();
  let mut out = LocalBufMut::new();
  let used = session
    .pipeline(store, &meter, req, &mut out, &abort.token())
    .await?;
  assert_eq!(used, req.len());
  Ok(String::from_utf8(out.as_slice().to_vec())?)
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

#[derive(Clone)]
struct WireFixture {
  store: MemKvStore,
  plane: Rc<TenantPlane<MemKvStore>>,
  resource: u64,
  admin: PrincipalId,
  token: String,
  credential_id: u64,
}

async fn wire_fixture() -> Result<WireFixture, Box<dyn Error>> {
  let store = MemKvStore::new();
  let plane = Rc::new(TenantPlane::new(store.clone())?);
  plane.bootstrap_root(EngineMask::ALL).await?;
  let admin = PrincipalId::new(1).ok_or("missing root admin")?;
  let resource = plane
    .valkey_control(TenantId::ROOT, admin, ValkeyOp::Enable)
    .await?;
  plane
    .valkey_control(
      TenantId::ROOT,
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
      tenant_id: TenantId::ROOT,
      caller_principal_id: admin,
      principal_id: None,
      caller_scope: None,
      caller_engine_mask: None,
      caller_resource_id: None,
      label: "gv5",
      engine_mask: EngineMask::one(EngineId::VALKEY).ok_or("mask")?,
      cap_mask: CapMask::from_raw(VALKEY_ALL),
      resource_id: Some(resource),
      expires_ms: None,
    })
    .await?;
  Ok(WireFixture {
    store,
    plane,
    resource: resource.get(),
    admin,
    token: issued.token,
    credential_id: issued.credential_id,
  })
}

async fn serve_cfg<F, Fut>(fixture: WireFixture, cfg: ServeCfg, run: F) -> TestResult
where
  F: FnOnce(SocketAddr) -> Fut,
  Fut: Future<Output = TestResult>,
{
  let listener = listen("127.0.0.1:0")?;
  let addr = listener.local_addr()?;
  let stop = AbortSource::new();
  let server = serve_listeners::<_, _, PlainAccept, TcpStream>(
    Listeners::new(listener, None, false, PlainAccept),
    Rc::clone(&fixture.plane),
    fixture.store.clone(),
    fixture.store.clone(),
    cfg,
    stop.token(),
  );
  let client = async move {
    let result = run(addr).await;
    stop.abort();
    result
  };
  let both = async move {
    let (server, client) = hio::join(server, client).await;
    client?;
    server?;
    TestResult::Ok(())
  };
  match select(both, sleep(Duration::from_secs(10))).await {
    Either::Left(result) => result,
    Either::Right(()) => Err("wire test timed out".into()),
  }
}

async fn serve_with<F, Fut>(fixture: WireFixture, refresh: Duration, run: F) -> TestResult
where
  F: FnOnce(SocketAddr) -> Fut,
  Fut: Future<Output = TestResult>,
{
  serve_cfg(fixture, ServeCfg::new(1, 1000).with_refresh(refresh), run).await
}

async fn read_until_match(stream: &mut TcpStream, until: &[u8]) -> Result<String, Box<dyn Error>> {
  let mut replies = Vec::new();
  loop {
    if replies.windows(until.len()).any(|w| w == until) {
      return Ok(String::from_utf8(replies)?);
    }
    let (read, buf) = match select(stream.read(vec![0; 4096]), sleep(Duration::from_secs(2))).await
    {
      Either::Left(pair) => pair,
      Either::Right(()) => return Err("timed out waiting for Valkey reply".into()),
    };
    let n = read?;
    if n == 0 {
      return Err(
        format!(
          "stream closed before expected reply, got: {:?}",
          String::from_utf8_lossy(&replies)
        )
        .into(),
      );
    }
    replies.extend_from_slice(&buf[..n]);
  }
}

async fn send_expect(stream: &mut TcpStream, req: &[u8], expected: &str) -> TestResult {
  stream.write_all(req.to_vec()).await.0?;
  let got = read_until_match(stream, expected.as_bytes()).await?;
  assert_eq!(got, expected);
  Ok(())
}

async fn usage_totals(store: &MemKvStore) -> Result<(u64, u64), Box<dyn Error>> {
  let usage = KvUsageStore::new(store.clone()).with_engine(EngineId::VALKEY, store.clone());
  let abort = AbortSource::new();
  let mut total = (0_u64, 0_u64);
  usage
    .scan_stream(
      UsageTarget::Engine(EngineId::VALKEY),
      &all_colocated_range(),
      TimeoutBudget::empty(),
      &abort.token(),
      |row| {
        if let Ok(decoded) = decode_usage_delta_row(row.key.as_slice(), row.value.as_slice())
          && decoded.subject_kind == SUBJECT_DB
        {
          total.0 = total.0.saturating_add(decoded.in_byte);
          total.1 = total.1.saturating_add(decoded.out_byte);
        }
        Ok(())
      },
    )
    .await?;
  Ok(total)
}

#[test]
fn gv5_48_script_load_and_flush_enforce_write_and_replica() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let req = b"SCRIPT LOAD \"return 1\"\r\nSCRIPT FLUSH SYNC\r\nSCRIPT EXISTS 0000000000000000000000000000000000000000\r\n";

    let mut ro = make_session(1, 1, false, false);
    assert_eq!(
      run_session(&store, &mut ro, req).await?,
      "-NOPERM write access denied\r\n-NOPERM write access denied\r\n*1\r\n:0\r\n"
    );

    let mut replica = make_session(1, 1, true, true);
    replica.access.prefix.clear();
    assert_eq!(
      run_session(&store, &mut replica, req).await?,
      format!("{READONLY_ERR}{READONLY_ERR}*1\r\n:0\r\n")
    );
    TestResult::Ok(())
  })
}

#[test]
fn gv5_49_auth_and_hello_honor_reply_gate_and_meter_bytes() -> TestResult {
  Runtime::new()?.block_on(async {
    let fixture = wire_fixture().await?;
    let client_fix = fixture.clone();
    let auth_req = format!("AUTH {} {}\r\n", client_fix.resource, client_fix.token);
    let auth_req_len = auth_req.len();
    let skip_batch = b"CLIENT REPLY SKIP\r\nHELLO 3\r\nPING\r\n";
    let hset = b"HSET p:h f v\r\n";
    let hgetall = b"HGETALL p:h\r\n";
    let off_batch = b"CLIENT REPLY OFF\r\nHELLO 2\r\nPING\r\nCLIENT REPLY ON\r\nPING\r\n";
    let hgetall_v2 = b"HGETALL p:h\r\n";

    serve_with(
      fixture.clone(),
      Duration::from_secs(60),
      move |addr| async move {
        let mut stream = connect(addr).await?;
        send_expect(&mut stream, auth_req.as_bytes(), "+OK\r\n").await?;
        send_expect(&mut stream, skip_batch, "+PONG\r\n").await?;
        send_expect(&mut stream, hset, ":1\r\n").await?;
        send_expect(&mut stream, hgetall, "%1\r\n$1\r\nf\r\n$1\r\nv\r\n").await?;
        send_expect(&mut stream, off_batch, "+OK\r\n+PONG\r\n").await?;
        send_expect(&mut stream, hgetall_v2, "*2\r\n$1\r\nf\r\n$1\r\nv\r\n").await?;
        TestResult::Ok(())
      },
    )
    .await?;

    let expected_in = (auth_req_len
      + skip_batch.len()
      + hset.len()
      + hgetall.len()
      + off_batch.len()
      + hgetall_v2.len()) as u64;
    let expected_out = (b"+OK\r\n".len()
      + b"+PONG\r\n".len()
      + b":1\r\n".len()
      + b"%1\r\n$1\r\nf\r\n$1\r\nv\r\n".len()
      + b"+OK\r\n+PONG\r\n".len()
      + b"*2\r\n$1\r\nf\r\n$1\r\nv\r\n".len()) as u64;
    let totals = usage_totals(&fixture.store).await?;
    assert_eq!(
      totals,
      if METERING_ENABLED {
        (expected_in, expected_out)
      } else {
        (0, 0)
      }
    );
    TestResult::Ok(())
  })
}

#[test]
fn gv5_49_oversize_hello_meters_error_bytes_not_discarded_reply() -> TestResult {
  Runtime::new()?.block_on(async {
    let fixture = wire_fixture().await?;
    let auth_req = format!("AUTH {} {}\r\n", fixture.resource, fixture.token);
    let hello_req = b"HELLO 3\r\n";
    let oversize_err = "-ERR response exceeds output limit\r\n";

    let auth_wire = auth_req.clone();
    serve_cfg(
      fixture.clone(),
      ServeCfg::new(1, 1000).with_output_limit(16),
      move |addr| async move {
        let mut stream = connect(addr).await?;
        send_expect(&mut stream, auth_wire.as_bytes(), "+OK\r\n").await?;
        send_expect(&mut stream, hello_req, oversize_err).await?;
        TestResult::Ok(())
      },
    )
    .await?;

    let expected_in = (auth_req.len() + hello_req.len()) as u64;
    let expected_out = (b"+OK\r\n".len() + oversize_err.len()) as u64;
    let totals = usage_totals(&fixture.store).await?;
    assert_eq!(
      totals,
      if METERING_ENABLED {
        (expected_in, expected_out)
      } else {
        (0, 0)
      }
    );
    TestResult::Ok(())
  })
}

#[test]
fn gv5_50_eval_fcall_rename_and_copy_wake_blocked_xread() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let (tx, _rx) = channel_pair(64);
    let meter = Meter::new(tx.sink());
    let mut writer = make_session(1, 1, true, false);
    writer.access.prefix.clear();
    run_session(
      &store,
      &mut writer,
      b"FUNCTION LOAD \"#!lua name=wake\\nserver.register_function('wake_xadd', function(k, a) return server.call('XADD', k[1], '*', 'f', a[1]) end)\"\r\n",
    )
    .await?;

    let steps: Vec<(&str, Vec<u8>)> = vec![
      (
        "EVAL",
        resp_cmd(&[
          b"EVAL",
          b"return redis.call('XADD', KEYS[1], '*', 'f', 'v1')",
          b"1",
          b"p:dst",
        ]),
      ),
      (
        "FCALL",
        resp_cmd(&[b"FCALL", b"wake_xadd", b"1", b"p:dst", b"v2"]),
      ),
      (
        "RENAME",
        [
          resp_cmd(&[b"XADD", b"p:src", b"*", b"f", b"v3"]),
          resp_cmd(&[b"RENAME", b"p:src", b"p:dst"]),
        ]
        .concat(),
      ),
      (
        "COPY",
        [
          resp_cmd(&[b"XADD", b"p:src2", b"*", b"f", b"v4"]),
          resp_cmd(&[b"COPY", b"p:src2", b"p:dst", b"REPLACE"]),
        ]
        .concat(),
      ),
      (
        "MULTI_EVAL",
        [
          b"MULTI\r\n".to_vec(),
          resp_cmd(&[
            b"EVAL",
            b"return redis.call('XADD', KEYS[1], '*', 'f', 'v5')",
            b"1",
            b"p:dst",
          ]),
          b"EXEC\r\n".to_vec(),
        ]
        .concat(),
      ),
    ];

    for (label, wake_cmd) in steps {
      let mut reader = make_session(1, 1, false, false);
      let s_read = store.clone();
      let m_read = Meter::new(tx.sink());
      let abort = AbortSource::new();
      let tok = abort.token();
      let task = try_spawn_local(async move {
        let mut out = LocalBufMut::new();
        let req = b"XREAD BLOCK 5000 STREAMS p:dst $\r\n";
        let used = reader
          .pipeline(&s_read, &m_read, req, &mut out, &tok)
          .await?;
        assert_eq!(used, req.len());
        Ok::<String, Box<dyn Error>>(String::from_utf8(out.as_slice().to_vec())?)
      })?;
      sleep(Duration::from_millis(20)).await;
      let mut w_out = LocalBufMut::new();
      let used = writer
        .pipeline(&store, &meter, &wake_cmd, &mut w_out, &abort.token())
        .await?;
      assert_eq!(used, wake_cmd.len());
      let reply = match select(task, sleep(Duration::from_secs(2))).await {
        Either::Left(res) => res??,
        Either::Right(()) => return Err(format!("{label} failed to wake blocked XREAD").into()),
      };
      assert!(
        reply.starts_with("*1\r\n*2\r\n$5\r\np:dst\r\n*1\r\n"),
        "{label}: {reply}"
      );
    }
    TestResult::Ok(())
  })
}

#[test]
fn gv5_51_oversize_reply_rolls_back_write_batch() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let (tx, _rx) = channel_pair(64);
    let meter = Meter::new(tx.sink());
    let abort = AbortSource::new();
    let mut session = make_session(1, 1, true, false);
    let mut out = LocalBufMut::new();
    out.put_slice(b"+KEEP\r\n");
    let mut sink = ReplySink {
      out: &mut out,
      max_output: 12,
    };
    let req =
      b"EVAL \"redis.call('SET', KEYS[1], 'committed'); return '0123456789abcdef'\" 1 p:k\r\n";
    let outcome = session
      .pipeline_limited(&store, &meter, req, &mut sink, &abort.token())
      .await?;
    assert!(matches!(outcome, PipelineOutcome::Oversize));
    assert_eq!(sink.out.as_slice(), b"+KEEP\r\n");
    assert_eq!(
      run_session(&store, &mut session, b"GET p:k\r\n").await?,
      "$-1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn gv5_54_blocking_wait_refreshes_and_kicks_revoked_clients() -> TestResult {
  Runtime::new()?.block_on(async {
    // 1. BLPOP infinite wait wakes on token revocation with -NOAUTH.
    let fix1 = wire_fixture().await?;
    let f1 = fix1.clone();
    serve_with(fix1, REFRESH, move |addr| async move {
      let mut stream = connect(addr).await?;
      let auth = format!("AUTH {} {}\r\n", f1.resource, f1.token);
      send_expect(&mut stream, auth.as_bytes(), "+OK\r\n").await?;
      stream.write_all(b"BLPOP p:list 0\r\n".to_vec()).await.0?;
      sleep(Duration::from_millis(20)).await;
      assert!(
        f1.plane
          .revoke_api_token(ApiTokenRevokeReq {
            tenant_id: TenantId::ROOT,
            caller_principal_id: f1.admin,
            caller_scope: None,
            caller_engine_mask: None,
            caller_resource_id: None,
            credential_id: f1.credential_id,
          })
          .await?
      );
      let reply = read_until_match(&mut stream, NOAUTH.as_bytes()).await?;
      assert_eq!(reply, NOAUTH);
      TestResult::Ok(())
    })
    .await?;

    // 2. BLPOP infinite wait wakes on replica switch with -READONLY.
    let fix2 = wire_fixture().await?;
    let org = OrgId::new(TenantId::ROOT.get());
    let mut rx = Receiver::open_for(&fix2.store, org, fix2.resource, "127.0.0.1:6380").await?;
    rx.apply(
      vec![
        ReplicaAction::FullResync(ReplPos::new([b'a'; 40], 10)),
        ReplicaAction::Streaming,
      ],
      10,
    )
    .await?;
    let f2 = fix2.clone();
    serve_with(fix2, REFRESH, move |addr| async move {
      let mut stream = connect(addr).await?;
      let auth = format!("AUTH {} {}\r\n", f2.resource, f2.token);
      send_expect(&mut stream, auth.as_bytes(), "+OK\r\n").await?;
      stream.write_all(b"BLPOP p:list 0\r\n".to_vec()).await.0?;
      sleep(Duration::from_millis(20)).await;
      f2.plane
        .valkey_control(
          TenantId::ROOT,
          f2.admin,
          ValkeyOp::ReplicaSet {
            host: String::from("127.0.0.1"),
            port: 6380,
            credential_id: None,
          },
        )
        .await?;
      let reply = read_until_match(&mut stream, READONLY_ERR.as_bytes()).await?;
      assert_eq!(reply, READONLY_ERR);
      TestResult::Ok(())
    })
    .await?;

    // 3. XREAD BLOCK 0 wakes on token revocation with -NOAUTH and on prefix narrow with -NOPERM.
    let fix3 = wire_fixture().await?;
    let f3 = fix3.clone();
    serve_with(fix3, REFRESH, move |addr| async move {
      let mut stream = connect(addr).await?;
      let auth = format!("AUTH {} {}\r\n", f3.resource, f3.token);
      send_expect(&mut stream, auth.as_bytes(), "+OK\r\n").await?;
      stream
        .write_all(b"XREAD BLOCK 0 STREAMS p:stream $\r\n".to_vec())
        .await
        .0?;
      sleep(Duration::from_millis(20)).await;
      f3.plane
        .valkey_control(
          TenantId::ROOT,
          f3.admin,
          ValkeyOp::AclSet {
            principal: f3.admin,
            db: 0,
            prefix: b"p:other:".to_vec(),
            mask: VALKEY_ALL,
          },
        )
        .await?;
      let noperm = read_until_match(&mut stream, NOPERM.as_bytes()).await?;
      assert_eq!(noperm, NOPERM);

      stream
        .write_all(b"XREAD BLOCK 0 STREAMS p:other:s $\r\n".to_vec())
        .await
        .0?;
      sleep(Duration::from_millis(20)).await;
      assert!(
        f3.plane
          .revoke_api_token(ApiTokenRevokeReq {
            tenant_id: TenantId::ROOT,
            caller_principal_id: f3.admin,
            caller_scope: None,
            caller_engine_mask: None,
            caller_resource_id: None,
            credential_id: f3.credential_id,
          })
          .await?
      );
      let noauth = read_until_match(&mut stream, NOAUTH.as_bytes()).await?;
      assert_eq!(noauth, NOAUTH);
      TestResult::Ok(())
    })
    .await
  })
}

#[test]
fn gv5_77_command_info_and_docs_match_indexed_lookup() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut session = make_session(1, 1, true, false);
    let info = run_session(
      &store,
      &mut session,
      b"COMMAND INFO GET UNKNOWN COMMAND\r\n",
    )
    .await?;
    assert!(info.starts_with("*3\r\n*10\r\n$3\r\nget\r\n"), "{info}");
    assert!(
      info.contains("\r\n$-1\r\n*10\r\n$7\r\ncommand\r\n"),
      "{info}"
    );

    let docs = run_session(&store, &mut session, b"COMMAND DOCS GET GET COMMAND\r\n").await?;
    assert!(docs.starts_with("*4\r\n$3\r\nget\r\n"), "{docs}");
    assert_eq!(docs.matches("$3\r\nget\r\n").count(), 1, "{docs}");
    assert!(docs.contains("$11\r\nsubcommands\r\n"), "{docs}");
    TestResult::Ok(())
  })
}

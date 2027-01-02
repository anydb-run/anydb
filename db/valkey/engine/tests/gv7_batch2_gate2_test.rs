//! Gate-2 regression tests for `GV7_61` (`WaiterHub` id isolation), `GV6_91` (Pub/Sub prefix
//! narrowing), oversized `ECHO`, and `ReplyGate` reset on credential revocation.

use core::time::Duration;
use std::{error::Error, rc::Rc};

use anydb_base::OrgId;
use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::{
  ApiTokenIssueReq, AuthSession, CapMask, TenantPlaneSpi, TriggerCtx, VALKEY_ALL, ValkeyOp,
};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use anydb_valkey_engine::{
  Access,
  blocking::{WaiterHub, WaiterLimits},
  cmd::client::next_client_id,
  pubsub::{PubSubFrame, PubSubHub, PubSubLimits, PubSubScope},
  wire::{ServeCfg, serve},
};
use hio::{
  Either, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  join, select,
  tcp::{TcpStream, connect, listen},
  time::sleep,
};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

async fn read_until_contains(
  stream: &mut TcpStream,
  needle: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut acc = Vec::new();
  loop {
    if acc.windows(needle.len()).any(|w| w == needle) {
      return Ok(acc);
    }
    let (res, chunk) =
      match select(stream.read(vec![0_u8; 1024]), sleep(Duration::from_secs(3))).await {
        Either::Left(pair) => pair,
        Either::Right(()) => {
          return Err(
            format!(
              "timed out waiting for {:?}, got {:?}",
              String::from_utf8_lossy(needle),
              String::from_utf8_lossy(&acc)
            )
            .into(),
          );
        }
      };
    let n = res?;
    if n == 0 {
      return Err(
        format!(
          "unexpected EOF before {:?}, got {:?}",
          String::from_utf8_lossy(needle),
          String::from_utf8_lossy(&acc)
        )
        .into(),
      );
    }
    acc.extend_from_slice(&chunk[..n]);
  }
}

fn parse_integer_reply(raw: &[u8]) -> Result<i64, Box<dyn Error>> {
  let text = str::from_utf8(raw)?;
  let body = text
    .strip_prefix(':')
    .and_then(|s| s.strip_suffix("\r\n"))
    .ok_or("expected integer reply")?;
  Ok(body.parse()?)
}

fn rw_access(prefix: &[u8]) -> Access {
  Access {
    prefix: prefix.to_vec(),
    read: true,
    write: true,
    script: false,
    replica: false,
  }
}

#[test]
fn gv7_61_concurrent_blpop_xread_block_and_client_unblock() -> TestResult {
  let hub = WaiterHub::new(WaiterLimits::default());
  let internal_id = hub.next_client_id();
  let wire_id = next_client_id();
  assert!(internal_id >= 1 && internal_id <= i64::MAX as u64);
  assert_ne!(internal_id, wire_id);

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
        label: "gv7-61",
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
      let auth = format!("AUTH {} {}\r\n", id.get(), issued.token);
      let mut c_list = connect(addr).await?;
      let mut c_stream = connect(addr).await?;
      let mut c_ctrl = connect(addr).await?;
      for conn in [&mut c_list, &mut c_stream, &mut c_ctrl] {
        conn.write_all(auth.clone().into_bytes()).await.0?;
        read_until_contains(conn, b"+OK\r\n").await?;
      }

      c_list.write_all(b"CLIENT ID\r\n".to_vec()).await.0?;
      let id1 = parse_integer_reply(&read_until_contains(&mut c_list, b"\r\n").await?)?;
      c_stream.write_all(b"CLIENT ID\r\n".to_vec()).await.0?;
      let id2 = parse_integer_reply(&read_until_contains(&mut c_stream, b"\r\n").await?)?;
      assert_ne!(id1, id2);

      // Block both BLPOP and XREAD BLOCK concurrently across connections.
      c_list.write_all(b"BLPOP p:list 10\r\n".to_vec()).await.0?;
      c_stream
        .write_all(b"XREAD BLOCK 10000 STREAMS p:st 0-0\r\n".to_vec())
        .await
        .0?;
      sleep(Duration::from_millis(40)).await;

      let unblock = format!("CLIENT UNBLOCK {id1} ERROR\r\nCLIENT UNBLOCK {id2} ERROR\r\n");
      c_ctrl.write_all(unblock.into_bytes()).await.0?;
      read_until_contains(&mut c_ctrl, b":1\r\n:1\r\n").await?;

      let r_list = read_until_contains(&mut c_list, b"\r\n").await?;
      let r_stream = read_until_contains(&mut c_stream, b"\r\n").await?;
      assert!(r_list.starts_with(b"-UNBLOCKED "));
      assert!(r_stream.starts_with(b"-UNBLOCKED "));

      stop.abort();
      TestResult::Ok(())
    };

    let (srv_res, cli_res) = join(server, client).await;
    cli_res?;
    srv_res?;
    Ok(())
  })
}

#[test]
fn gv6_91_update_access_narrowing_prunes_patterns_and_queued_messages() {
  let hub = PubSubHub::new(PubSubLimits::default());
  let scope = PubSubScope::new(OrgId::new(1).get(), 42);
  let sub = hub.register(scope, &rw_access(b"app:")).unwrap();

  let _ = sub
    .subscribe(&rw_access(b"app:"), &[b"app:v1:ch", b"app:v2:ch"])
    .unwrap();
  let _ = sub
    .psubscribe(&rw_access(b"app:"), &[b"app:v1:*", b"app:v2:*"])
    .unwrap();

  assert_eq!(hub.publish(&scope, b"app:v1:ev", b"secret").receivers, 1);
  assert_eq!(hub.publish(&scope, b"app:v2:ev", b"keep").receivers, 1);
  assert_eq!(hub.publish(&scope, b"app:v1:ch", b"secret-ch").receivers, 2);
  assert_eq!(hub.publish(&scope, b"app:v2:ch", b"keep-ch").receivers, 2);
  assert_eq!(hub.stats().patterns, 2);
  assert_eq!(sub.queue_len(), 6);

  // Narrow access prefix from `app:` to `app:v2:` with `read = true`.
  sub.update_access(&rw_access(b"app:v2:"));

  assert_eq!(sub.subscription_count(), 2);
  assert_eq!(hub.stats().patterns, 1);
  let mut drained = Vec::new();
  while let Some(frame) = sub.try_recv() {
    drained.push(frame);
  }
  assert_eq!(drained.len(), 3);
  assert!(drained.iter().all(|frame| match frame {
    PubSubFrame::Message { channel, .. } => channel.starts_with(b"app:v2:"),
    PubSubFrame::Pmessage {
      pattern, channel, ..
    } => pattern.starts_with(b"app:v2:") && channel.starts_with(b"app:v2:"),
    _ => false,
  }));
  assert_eq!(hub.publish(&scope, b"app:v1:ev", b"after").receivers, 0);
}

#[test]
fn echo_enforces_max_output_and_reply_gate_resets_on_revoked() -> TestResult {
  Runtime::new()?.block_on(async {
    let store = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(store.clone())?);
    plane.bootstrap_root(EngineMask::ALL).await?;
    let tenant = TenantId::ROOT;
    let admin = PrincipalId::new(1).ok_or("root")?;
    let auth_admin = AuthSession {
      tenant_id: tenant,
      principal_id: admin,
      engine_id: EngineId::PG,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let record = plane
      .create_principal(&auth_admin, "revokable", CapMask::from_raw(VALKEY_ALL))
      .await?;
    let client_principal = PrincipalId::new(record.principal_id).ok_or("bad principal")?;
    let id = plane
      .valkey_control(tenant, admin, ValkeyOp::Enable)
      .await?;
    plane
      .valkey_control(
        tenant,
        admin,
        ValkeyOp::AclSet {
          principal: client_principal,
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
        principal_id: Some(client_principal),
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        label: "gate2-rev",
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
      ServeCfg::new(1, 1000)
        .with_output_limit(64)
        .with_refresh(Duration::from_millis(20)),
      stop.token(),
    );

    let client = async {
      let auth = format!("AUTH {} {}\r\n", id.get(), issued.token);

      // Oversized ECHO fails closed with -ERR instead of buffering > max_output.
      let mut c_echo = connect(addr).await?;
      c_echo.write_all(auth.clone().into_bytes()).await.0?;
      read_until_contains(&mut c_echo, b"+OK\r\n").await?;
      let big = vec![b'x'; 200];
      let echo_req = format!(
        "*2\r\n$4\r\nECHO\r\n${}\r\n{}\r\n",
        big.len(),
        str::from_utf8(&big)?
      );
      c_echo.write_all(echo_req.into_bytes()).await.0?;
      let err_reply = read_until_contains(&mut c_echo, b"\r\n").await?;
      assert!(err_reply.starts_with(b"-ERR "));

      // Revoking credentials resets CLIENT REPLY OFF so -NOAUTH is not swallowed.
      let mut c_rev = connect(addr).await?;
      c_rev.write_all(auth.into_bytes()).await.0?;
      read_until_contains(&mut c_rev, b"+OK\r\n").await?;
      c_rev
        .write_all(b"CLIENT REPLY OFF\r\nPING\r\n".to_vec())
        .await
        .0?;
      sleep(Duration::from_millis(30)).await;
      plane
        .disable_principal(&auth_admin, client_principal.get())
        .await?;
      sleep(Duration::from_millis(40)).await;
      c_rev.write_all(b"PING\r\n".to_vec()).await.0?;
      read_until_contains(&mut c_rev, b"-NOAUTH Authentication required.\r\n").await?;

      stop.abort();
      TestResult::Ok(())
    };

    let (srv_res, cli_res) = join(server, client).await;
    cli_res?;
    srv_res?;
    Ok(())
  })
}

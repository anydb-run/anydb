//! Integration tests for Wave-3 item 11: `wire.rs` pipelined batching,
//! single-flush batching, and buffer / `READ_POOL` high-watermark shrink.

use core::future::Future;
use std::{error::Error, rc::Rc, time::Duration};

use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::{ApiTokenIssueReq, CapMask, TenantPlaneSpi, VALKEY_ALL, ValkeyOp};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use anydb_valkey_engine::wire::{ServeCfg, serve};
use hio::{
  Either, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  select,
  tcp::{TcpStream, connect, listen},
  time::sleep,
};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const OK: &[u8] = b"+OK\r\n";

async fn bounded(future: impl Future<Output = TestResult>) -> TestResult {
  match select(future, sleep(Duration::from_secs(10))).await {
    Either::Left(result) => result,
    Either::Right(()) => Err("wave3_wire_pipeline test timed out".into()),
  }
}

async fn read_exact(
  stream: &mut TcpStream,
  expected_len: usize,
) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut got = Vec::with_capacity(expected_len);
  while got.len() < expected_len {
    let (read, buf) = stream.read(vec![0; 16384]).await;
    let n = read?;
    if n == 0 {
      break;
    }
    got.extend_from_slice(&buf[..n]);
  }
  Ok(got)
}

#[test]
fn wire_pipeline_batch_cap_large_frames_and_pool_reclaim_work_cleanly() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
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
        label: "wave3-wire",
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
      let mut stream = connect(addr).await?;
      let auth = format!("AUTH {} {}\r\n", id.get(), issued.token);
      stream.write_all(auth.into_bytes()).await.0?;
      assert_eq!(read_exact(&mut stream, 5).await?, OK);

      // 300 pipelined commands (> MAX_PIPELINE_BATCH=128) must drain completely without stalling.
      let mut batch = Vec::new();
      let mut expected = Vec::new();
      batch.extend_from_slice(b"MSET p:a 1 p:b 2\r\n");
      expected.extend_from_slice(OK);
      for _ in 0..300 {
        batch.extend_from_slice(b"PING\r\n");
        expected.extend_from_slice(b"+PONG\r\n");
      }
      batch.extend_from_slice(b"MGET p:a p:b\r\n");
      expected.extend_from_slice(b"*2\r\n$1\r\n1\r\n$1\r\n2\r\n");
      stream.write_all(batch).await.0?;
      assert_eq!(read_exact(&mut stream, expected.len()).await?, expected);

      // Large frame (> 64 KiB) followed by small commands shrinks pending/out buffers cleanly.
      let big_val = vec![b'x'; 128 * 1024];
      let mut big_req =
        format!("*3\r\n$3\r\nSET\r\n$5\r\np:big\r\n${}\r\n", big_val.len()).into_bytes();
      big_req.extend_from_slice(&big_val);
      big_req.extend_from_slice(b"\r\nGET p:big\r\nPING\r\n");
      let split_at = big_req.len() / 2;
      stream.write_all(big_req[..split_at].to_vec()).await.0?;
      sleep(Duration::from_millis(5)).await;
      stream.write_all(big_req[split_at..].to_vec()).await.0?;
      let mut big_expected = OK.to_vec();
      big_expected.extend_from_slice(format!("${}\r\n", big_val.len()).as_bytes());
      big_expected.extend_from_slice(&big_val);
      big_expected.extend_from_slice(b"\r\n+PONG\r\n");
      assert_eq!(
        read_exact(&mut stream, big_expected.len()).await?,
        big_expected
      );

      // Pipeline >128 frames ending with QUIT closes cleanly after flushing all 150 replies.
      let mut quit_batch = b"PING\r\n".repeat(149);
      quit_batch.extend_from_slice(b"QUIT\r\nPING\r\n");
      let mut quit_expected = b"+PONG\r\n".repeat(149);
      quit_expected.extend_from_slice(OK);
      stream.write_all(quit_batch).await.0?;
      let mut got = Vec::new();
      loop {
        let (read, buf) = stream.read(vec![0; 4096]).await;
        let n = read?;
        if n == 0 {
          break;
        }
        got.extend_from_slice(&buf[..n]);
      }
      assert_eq!(got, quit_expected);

      // Burst open/close connections to exercise READ_POOL allocation + reclaim hook.
      for _ in 0..8 {
        let mut s = connect(addr).await?;
        s.write_all(b"QUIT\r\n".as_slice()).await.0?;
        let _ = read_exact(&mut s, 5).await?;
      }
      stop.abort();
      TestResult::Ok(())
    };

    let (srv_res, cli_res) = hio::join(server, client).await;
    cli_res?;
    srv_res?;
    TestResult::Ok(())
  }))
}

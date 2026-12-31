//! End-to-end tests for binary `icode` UDS framing rejection, clean reconnect, and no JSON fallback (`DF1_48`).

use core::{error, str::from_utf8, time::Duration};
use std::{
  fs::{self, Permissions},
  os::unix::fs::PermissionsExt,
  path::{Path, PathBuf},
  rc::Rc,
  time::Instant,
};

use anydb_admin_proto::{
  MAX_UDS_FRAME_BYTE, UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload,
  encode_uds_frame, sign_recover_request,
};
use anydb_net::Shutdown;
use anydb_pg_proto::ServerSecret;
use anydb_rel_sys::{CredentialRow, CredentialRowKey};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_srv::{
  config::{self, FileCfg},
  server::admin_uds::{
    AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, BootGate, ensure_startup_bootstrap,
    spawn_admin_uds_task,
  },
};
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, uds::UnixStream};
use hio_buf::ReadRentExt;
use hio_exec::{sleep, timeout};
use hio_trait::{AsyncReadRent, AsyncWriteRent, ErrorKind, Shutdown as IoShutdown};

use super::{
  READY_DEADLINE, TestResult, free_addr, is_0600_unix_socket, read_uds_frame, send_uds_req_async,
  socket_dir::unique_dir,
  support::{self, MockEngine},
  write_all_uds,
};

const FRAME_REJECT_DEADLINE: Duration = Duration::from_secs(2);
const NODE_KEY_BYTES: &[u8] = b"node-secret-material-for-df1-48-frame-reject-test";

#[derive(Clone, Copy)]
enum AbortKind {
  ShortHeader,
  TruncatedPayload,
  ZeroLength,
  OversizedLength,
}

impl AbortKind {
  const ALL: [Self; 4] = [
    Self::ShortHeader,
    Self::TruncatedPayload,
    Self::ZeroLength,
    Self::OversizedLength,
  ];

  const fn label(self) -> &'static str {
    match self {
      Self::ShortHeader => "short_header",
      Self::TruncatedPayload => "truncated_payload",
      Self::ZeroLength => "zero_length",
      Self::OversizedLength => "oversized_length",
    }
  }

  const fn needs_write_eof(self) -> bool {
    matches!(self, Self::ShortHeader | Self::TruncatedPayload)
  }

  fn wire_bytes(self) -> Result<Vec<u8>, Box<dyn error::Error>> {
    match self {
      Self::ShortHeader => Ok(vec![0x10, 0x00]),
      Self::TruncatedPayload => {
        let mut buf = 16u32.to_le_bytes().to_vec();
        buf.extend_from_slice(&[0xAB; 5]);
        Ok(buf)
      }
      Self::ZeroLength => Ok(0u32.to_le_bytes().to_vec()),
      Self::OversizedLength => {
        let oversized = u32::try_from(MAX_UDS_FRAME_BYTE + 1)?;
        let mut buf = oversized.to_le_bytes().to_vec();
        // Append trailing bytes to ensure unread tail data never leaks across connections.
        buf.extend_from_slice(b"oversized-tail");
        Ok(buf)
      }
    }
  }
}

struct UdsFixture {
  uds_path: PathBuf,
  engine: Rc<MockEngine>,
  gate: BootGate,
  stop: Shutdown,
}

async fn start_uds_fixture(tag: &str) -> Result<(PathBuf, UdsFixture), Box<dyn error::Error>> {
  let dir = unique_dir(tag);
  let uds_path = dir.join("admin.sock");
  let key_path = dir.join("node.key");
  fs::write(&key_path, NODE_KEY_BYTES)?;
  fs::set_permissions(&key_path, Permissions::from_mode(0o600))?;

  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--pg-plain-listen",
    &free_addr()?,
    "--admin-listen",
    &free_addr()?,
    "--admin-uds",
    uds_path.to_str().ok_or("utf8 sock")?,
    "--node-key",
    key_path.to_str().ok_or("utf8 key")?,
  ])?;
  let cfg = config::build_cfg(&matches, FileCfg::default())?;
  let (engine, _cluster) = support::engine_parts(&cfg.engine)?;
  let engine = Rc::new(engine);
  let boot_ready = ensure_startup_bootstrap(engine.tenant_plane()).await?;
  assert!(!boot_ready, "fresh cluster must start uninitialized");

  let stop = Shutdown::new();
  let gate = BootGate::new(boot_ready);
  spawn_admin_uds_task(
    Rc::clone(engine.tenant_plane()),
    uds_path.clone(),
    cfg.node_key.clone(),
    gate.clone(),
    &stop,
  )
  .await?;
  assert!(
    is_0600_unix_socket(&uds_path),
    "0600 admin UDS listener did not bind"
  );

  Ok((
    dir,
    UdsFixture {
      uds_path,
      engine,
      gate,
      stop,
    },
  ))
}

async fn stop_uds_fixture(fixture: &UdsFixture) -> TestResult {
  fixture.stop.trigger();
  let cleanup_deadline = Instant::now() + READY_DEADLINE;
  while Instant::now() < cleanup_deadline {
    if !fixture.uds_path.exists() {
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }
  if fixture.uds_path.exists() {
    return Err(Box::from(format!(
      "admin UDS socket `{}` still exists after shutdown",
      fixture.uds_path.display()
    )));
  }
  Ok(())
}

async fn connect_and_read_challenge(
  sock: &Path,
) -> Result<(UnixStream, AdminUdsChallenge), Box<dyn error::Error>> {
  let mut stream = UnixStream::connect(current_net_core(), sock)
    .await
    .map_err(|err| err.to_string())?;
  let (hdr_res, hdr_buf) = timeout(
    FRAME_REJECT_DEADLINE,
    stream.read_exact(vec![0u8; UDS_FRAME_LEN_PREFIX_BYTE]),
  )
  .await
  .map_err(|_| "timed out reading AdminUdsChallenge header")?;
  hdr_res.map_err(|err| err.to_string())?;
  let hdr: [u8; UDS_FRAME_LEN_PREFIX_BYTE] = hdr_buf
    .try_into()
    .map_err(|_| "AdminUdsChallenge header length mismatch")?;
  let payload_len = decode_uds_frame_len(hdr)?;
  // The binary challenge must stay length-prefixed and compact instead of
  // regressing to a legacy JSON text line.
  assert!(
    payload_len <= 32,
    "AdminUdsChallenge payload must stay compact (~26B), got {payload_len}"
  );
  let (body_res, ch_buf) = timeout(
    FRAME_REJECT_DEADLINE,
    stream.read_exact(vec![0u8; payload_len]),
  )
  .await
  .map_err(|_| "timed out reading AdminUdsChallenge payload")?;
  body_res.map_err(|err| err.to_string())?;
  let challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf)?;
  Ok((stream, challenge))
}

async fn assert_rejected_and_closed(stream: &mut UnixStream, label: &str) -> TestResult {
  let buf = vec![0u8; 64];
  let (res, returned) = timeout(FRAME_REJECT_DEADLINE, stream.read(buf))
    .await
    .map_err(|_| format!("{label}: server stalled instead of closing invalid UDS connection"))?;
  match res {
    Ok(0) => Ok(()),
    Ok(n) => Err(Box::from(format!(
      "{label}: expected immediate close with 0 bytes, got {n} bytes: {:?}",
      &returned[..n]
    ))),
    Err(err)
      if matches!(
        err.kind(),
        ErrorKind::ConnectionReset
          | ErrorKind::ConnectionAborted
          | ErrorKind::BrokenPipe
          | ErrorKind::UnexpectedEof
      ) =>
    {
      Ok(())
    }
    Err(err) => Err(Box::from(format!(
      "{label}: unexpected read error after rejection: {err}"
    ))),
  }
}

async fn send_aborted_frame(
  sock: &Path,
  kind: AbortKind,
) -> Result<AdminUdsChallenge, Box<dyn error::Error>> {
  let (mut stream, challenge) = connect_and_read_challenge(sock).await?;
  write_all_uds(&mut stream, kind.wire_bytes()?).await?;
  stream.flush().await.map_err(|err| err.to_string())?;
  if kind.needs_write_eof() {
    let _ = stream.shutdown(IoShutdown::Write).await;
  }
  assert_rejected_and_closed(&mut stream, kind.label()).await?;
  let _ = stream.close().await;
  Ok(challenge)
}

async fn assert_root_verifier(engine: &MockEngine, expected_pass: &[u8]) -> TestResult {
  let txn = engine
    .tenant_plane()
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      CredentialRow::TABLE,
    )
    .await?;
  let cred = CredentialRow::get(
    &txn,
    &CredentialRowKey {
      tenant_id: TenantId::ROOT.get(),
      credential_id: 1,
    },
  )
  .await?
  .ok_or("root credential missing")?;
  txn.rollback().await?;
  assert_eq!(cred.cred_key, "root");
  assert!(!cred.disabled);
  assert_ne!(cred.verifier, expected_pass);
  let verifier = from_utf8(&cred.verifier)?;
  assert!(verifier.starts_with("SCRAM-SHA-256$"));
  assert_eq!(ServerSecret::parse(verifier)?.encode(), verifier);
  Ok(())
}

#[test]
fn truncated_and_invalid_length_frames_rejected_without_stalling() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (fixture_dir, fixture) = start_uds_fixture("df148-rej").await?;
    let run_res = async {
      for kind in AbortKind::ALL {
        send_aborted_frame(&fixture.uds_path, kind).await?;
      }
      assert!(!fixture.gate.is_ready());
      assert!(
        !fixture
          .engine
          .tenant_plane()
          .is_bootstrap_completed()
          .await?
      );

      // Server remains unpolluted and responsive for a valid binary Init afterward.
      let init_resp = timeout(
        FRAME_REJECT_DEADLINE,
        send_uds_req_async(&fixture.uds_path, |_| {
          Ok(AdminUdsRequest::Init {
            admin_user: String::from("root"),
            password: String::from("valid-pass-after-reject"),
            engine_mask: u64::MAX,
          })
        }),
      )
      .await
      .map_err(|_| "server stalled on valid Init after malformed frames")??;
      assert!(init_resp.ok, "init failed: {}", init_resp.message);
      assert!(fixture.gate.is_ready());
      assert_root_verifier(&fixture.engine, b"valid-pass-after-reject").await?;
      Ok::<(), Box<dyn error::Error>>(())
    }
    .await;
    let stop_res = stop_uds_fixture(&fixture).await;
    let _ = fs::remove_dir_all(&fixture_dir);
    run_res?;
    stop_res
  }))
}

#[test]
fn reconnect_after_aborted_frames_has_no_stale_bytes_and_completes_handshake() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (fixture_dir, fixture) = start_uds_fixture("df148-reconn").await?;
    let run_res = async {
      for kind in AbortKind::ALL {
        let aborted_ch = send_aborted_frame(&fixture.uds_path, kind).await?;
        let (mut reconn, fresh_ch) = connect_and_read_challenge(&fixture.uds_path).await?;
        assert_ne!(
          fresh_ch.nonce,
          aborted_ch.nonce,
          "{}: reconnected challenge reused prior nonce",
          kind.label()
        );
        if matches!(kind, AbortKind::OversizedLength) {
          // Complete Init directly on the freshly reconnected stream.
          let frame = encode_uds_frame(&AdminUdsRequest::Init {
            admin_user: String::from("root"),
            password: String::from("init-on-reconnect"),
            engine_mask: u64::MAX,
          })?;
          write_all_uds(&mut reconn, frame).await?;
          reconn.flush().await.map_err(|err| err.to_string())?;
          let resp_buf = timeout(FRAME_REJECT_DEADLINE, read_uds_frame(&mut reconn))
            .await
            .map_err(|_| "timed out reading Init response on reconnect")??;
          let resp: AdminUdsResponse = decode_uds_payload(&resp_buf)?;
          assert!(resp.ok, "reconnect Init failed: {}", resp.message);
        }
        let _ = reconn.close().await;
      }
      assert!(fixture.gate.is_ready());

      // Repeat truncated/oversized aborts after Init, then complete RecoverRoot on reconnect.
      for kind in [AbortKind::TruncatedPayload, AbortKind::OversizedLength] {
        let aborted_ch = send_aborted_frame(&fixture.uds_path, kind).await?;
        let (mut reconn, fresh_ch) = connect_and_read_challenge(&fixture.uds_path).await?;
        assert_ne!(fresh_ch.nonce, aborted_ch.nonce);
        if matches!(kind, AbortKind::OversizedLength) {
          let signature = sign_recover_request(
            NODE_KEY_BYTES,
            &fresh_ch.nonce,
            fresh_ch.ts_ms,
            "root",
            "recovered-on-reconnect",
          )?;
          let frame = encode_uds_frame(&AdminUdsRequest::RecoverRoot {
            nonce: fresh_ch.nonce,
            ts_ms: fresh_ch.ts_ms,
            admin_user: String::from("root"),
            new_password: String::from("recovered-on-reconnect"),
            signature,
          })?;
          write_all_uds(&mut reconn, frame).await?;
          reconn.flush().await.map_err(|err| err.to_string())?;
          let resp_buf = timeout(FRAME_REJECT_DEADLINE, read_uds_frame(&mut reconn))
            .await
            .map_err(|_| "timed out reading RecoverRoot response on reconnect")??;
          let resp: AdminUdsResponse = decode_uds_payload(&resp_buf)?;
          assert!(resp.ok, "reconnect RecoverRoot failed: {}", resp.message);
        }
        let _ = reconn.close().await;
      }
      assert_root_verifier(&fixture.engine, b"recovered-on-reconnect").await?;
      Ok::<(), Box<dyn error::Error>>(())
    }
    .await;
    let stop_res = stop_uds_fixture(&fixture).await;
    let _ = fs::remove_dir_all(&fixture_dir);
    run_res?;
    stop_res
  }))
}

#[test]
fn legacy_line_json_rejected_without_fallback_then_icode_succeeds() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (fixture_dir, fixture) = start_uds_fixture("df148-json").await?;
    let run_res = async {
      let legacy_samples: [(&str, &[u8]); 2] = [
        (
          "legacy_json_init",
          b"{\"op\":\"init\",\"root_pass\":\"p\"}\n",
        ),
        (
          "legacy_json_current_fields",
          b"{\"op\":\"init\",\"admin_user\":\"root\",\"password\":\"p\",\"engine_mask\":1}\n",
        ),
      ];
      for (label, raw_json) in legacy_samples {
        let (mut stream, _challenge) = connect_and_read_challenge(&fixture.uds_path).await?;
        write_all_uds(&mut stream, raw_json.to_vec()).await?;
        stream.flush().await.map_err(|err| err.to_string())?;
        assert_rejected_and_closed(&mut stream, label).await?;
        let _ = stream.close().await;
      }

      // Length-prefixed JSON payload must fail `icode` decoding without JSON fallback.
      let (mut stream, _challenge) = connect_and_read_challenge(&fixture.uds_path).await?;
      let json_payload = b"{\"op\":\"init\",\"root_pass\":\"p\"}\n";
      let mut framed_json = u32::try_from(json_payload.len())?.to_le_bytes().to_vec();
      framed_json.extend_from_slice(json_payload);
      write_all_uds(&mut stream, framed_json).await?;
      stream.flush().await.map_err(|err| err.to_string())?;
      let resp_buf = timeout(FRAME_REJECT_DEADLINE, read_uds_frame(&mut stream))
        .await
        .map_err(|_| "timed out reading rejection for length-prefixed JSON")??;
      let resp: AdminUdsResponse = decode_uds_payload(&resp_buf)?;
      assert!(!resp.ok, "length-prefixed JSON unexpectedly succeeded");
      assert!(
        resp.message.contains("invalid admin request"),
        "unexpected rejection message: {}",
        resp.message
      );
      assert_rejected_and_closed(&mut stream, "length_prefixed_json_close").await?;
      let _ = stream.close().await;

      // A valid binary payload with trailing bytes inside the length prefix must
      // be rejected instead of silently accepting the trailing garbage.
      let (mut stream, _challenge) = connect_and_read_challenge(&fixture.uds_path).await?;
      let valid_frame = encode_uds_frame(&AdminUdsRequest::Init {
        admin_user: String::from("root"),
        password: String::from("trailing-bytes-pass"),
        engine_mask: u64::MAX,
      })?;
      let valid_body = &valid_frame[UDS_FRAME_LEN_PREFIX_BYTE..];
      let trailing_len = u32::try_from(valid_body.len() + 1)?;
      let mut framed_trailing = trailing_len.to_le_bytes().to_vec();
      framed_trailing.extend_from_slice(valid_body);
      framed_trailing.push(0x00);
      write_all_uds(&mut stream, framed_trailing).await?;
      stream.flush().await.map_err(|err| err.to_string())?;
      let resp_buf = timeout(FRAME_REJECT_DEADLINE, read_uds_frame(&mut stream))
        .await
        .map_err(|_| "timed out reading rejection for trailing bytes")??;
      let resp: AdminUdsResponse = decode_uds_payload(&resp_buf)?;
      assert!(
        !resp.ok,
        "valid payload with trailing bytes unexpectedly succeeded"
      );
      assert!(
        resp.message.contains("invalid admin request"),
        "unexpected trailing-byte rejection message: {}",
        resp.message
      );
      assert_rejected_and_closed(&mut stream, "trailing_bytes_close").await?;
      let _ = stream.close().await;

      assert!(!fixture.gate.is_ready());
      assert!(
        !fixture
          .engine
          .tenant_plane()
          .is_bootstrap_completed()
          .await?
      );

      // Reconnect using binary `icode` protocol and complete Init + RecoverRoot.
      let init_resp = timeout(
        FRAME_REJECT_DEADLINE,
        send_uds_req_async(&fixture.uds_path, |_| {
          Ok(AdminUdsRequest::Init {
            admin_user: String::from("root"),
            password: String::from("icode-init-pass"),
            engine_mask: u64::MAX,
          })
        }),
      )
      .await
      .map_err(|_| "timed out on binary Init after JSON rejection")??;
      assert!(init_resp.ok, "binary Init failed: {}", init_resp.message);
      assert!(fixture.gate.is_ready());

      let recover_resp = timeout(
        FRAME_REJECT_DEADLINE,
        send_uds_req_async(&fixture.uds_path, |ch| {
          let signature = sign_recover_request(
            NODE_KEY_BYTES,
            &ch.nonce,
            ch.ts_ms,
            "root",
            "icode-recovered-pass",
          )?;
          Ok(AdminUdsRequest::RecoverRoot {
            nonce: ch.nonce,
            ts_ms: ch.ts_ms,
            admin_user: String::from("root"),
            new_password: String::from("icode-recovered-pass"),
            signature,
          })
        }),
      )
      .await
      .map_err(|_| "timed out on binary RecoverRoot after JSON rejection")??;
      assert!(
        recover_resp.ok,
        "binary RecoverRoot failed: {}",
        recover_resp.message
      );
      assert_root_verifier(&fixture.engine, b"icode-recovered-pass").await?;
      Ok::<(), Box<dyn error::Error>>(())
    }
    .await;
    let stop_res = stop_uds_fixture(&fixture).await;
    let _ = fs::remove_dir_all(&fixture_dir);
    run_res?;
    stop_res
  }))
}

#[test]
fn three_round_restart_with_disconnect_truncation_and_json_rejection_converges() -> TestResult {
  for round in 0..3_usize {
    let tag = format!("df148-r{round}");
    let init_pass = format!("df148-round-{round}-init");
    let rec_pass = format!("df148-round-{round}-recover");
    Runtime::new()?.block_on(Box::pin(async {
      let (fixture_dir, fixture) = start_uds_fixture(&tag).await?;
      let run_res = async {
        // 1. Abrupt client disconnect right after reading challenge must not stall server.
        let (dc_stream, dc_ch) = connect_and_read_challenge(&fixture.uds_path).await?;
        let _ = dc_stream.close().await;

        // 2. Truncated header, oversized frame, and legacy line JSON must all be rejected cleanly.
        for kind in AbortKind::ALL {
          let aborted_ch = send_aborted_frame(&fixture.uds_path, kind).await?;
          assert_ne!(aborted_ch.nonce, dc_ch.nonce);
        }
        let (mut legacy_stream, legacy_ch) = connect_and_read_challenge(&fixture.uds_path).await?;
        write_all_uds(
          &mut legacy_stream,
          b"{\"op\":\"init\",\"root_pass\":\"p\"}\n".to_vec(),
        )
        .await?;
        legacy_stream.flush().await.map_err(|err| err.to_string())?;
        assert_rejected_and_closed(&mut legacy_stream, "round_legacy_json").await?;
        let _ = legacy_stream.close().await;

        assert!(!fixture.gate.is_ready());
        assert!(
          !fixture
            .engine
            .tenant_plane()
            .is_bootstrap_completed()
            .await?
        );

        // 3. Reconnect with zero stale frame bytes, verify fresh challenge, and complete Init.
        let init_resp = timeout(
          FRAME_REJECT_DEADLINE,
          send_uds_req_async(&fixture.uds_path, |ch| {
            assert_ne!(ch.nonce, legacy_ch.nonce);
            Ok(AdminUdsRequest::Init {
              admin_user: String::from("root"),
              password: init_pass.clone(),
              engine_mask: u64::MAX,
            })
          }),
        )
        .await
        .map_err(|_| "round Init timed out")??;
        assert!(
          init_resp.ok,
          "round {round} Init failed: {}",
          init_resp.message
        );
        assert!(fixture.gate.is_ready());
        assert_root_verifier(&fixture.engine, init_pass.as_bytes()).await?;

        // 4. Abrupt disconnect + truncated payload after Init, then RecoverRoot on clean reconnect.
        let (dc2, _) = connect_and_read_challenge(&fixture.uds_path).await?;
        let _ = dc2.close().await;
        let trunc_ch = send_aborted_frame(&fixture.uds_path, AbortKind::TruncatedPayload).await?;
        let rec_resp = timeout(
          FRAME_REJECT_DEADLINE,
          send_uds_req_async(&fixture.uds_path, |ch| {
            assert_ne!(ch.nonce, trunc_ch.nonce);
            let signature =
              sign_recover_request(NODE_KEY_BYTES, &ch.nonce, ch.ts_ms, "root", &rec_pass)?;
            Ok(AdminUdsRequest::RecoverRoot {
              nonce: ch.nonce,
              ts_ms: ch.ts_ms,
              admin_user: String::from("root"),
              new_password: rec_pass.clone(),
              signature,
            })
          }),
        )
        .await
        .map_err(|_| "round RecoverRoot timed out")??;
        assert!(
          rec_resp.ok,
          "round {round} RecoverRoot failed: {}",
          rec_resp.message
        );
        assert_root_verifier(&fixture.engine, rec_pass.as_bytes()).await?;
        Ok::<(), Box<dyn error::Error>>(())
      }
      .await;
      let stop_res = stop_uds_fixture(&fixture).await;
      let _ = fs::remove_dir_all(&fixture_dir);
      run_res?;
      stop_res
    }))?;
  }
  Ok(())
}

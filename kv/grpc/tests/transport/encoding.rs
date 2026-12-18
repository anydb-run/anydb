//! HTTP/2 and gRPC behaviour against an in-memory mock transport.

use std::{error, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_grpc::{BatchCmdMux, GrpcChannel, GrpcCompression, GrpcCompressionCfg, GrpcError, H2Cfg};
use anydb_kv_proto::{
  kvrpcpb::{GetRequest, GetResponse},
  path,
  tikvpb::{
    BatchCommandsEmptyResponse, BatchCommandsRequest, BatchCommandsResponse, BatchReq, BatchResp,
    batch_req::Cmd as BatchCmd, batch_resp,
  },
};
use hio::{IoError, MockRuntime, chan::oneshot};
use hio_compress::{
  OneShotEncoder,
  deflate::{DeflateCfg, DeflateOneShot},
};
use hio_trait::ErrorKind;
use prost::Message;

use super::{
  gzip::{gzip_decode, gzip_encode},
  mock_io::mock_pair,
  support::*,
};

/// Compresses one payload as RFC 1950 zlib.
fn zlib_encode(raw: &[u8]) -> Result<Vec<u8>, hio::IoError> {
  let cfg = DeflateCfg::new()
    .with_level(2)
    .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  let mut out = Vec::new();
  DeflateOneShot::new(cfg)
    .compress_into(raw, &mut out)
    .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  Ok(out)
}

#[test]
fn compressed_frame_follows_declared_encoding() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;

      // RFC 1950 deflate is accepted for TiKV clusters configured that way.
      let (id, _) = s.next_head().await?;
      let _req: GetRequest = s.read_msg().await?;
      let resp = GetResponse {
        value: b"deflate".to_vec(),
        ..GetResponse::default()
      };
      s.send_head(
        id,
        &[(":status", "200"), ("grpc-encoding", "deflate")],
        false,
      )
      .await?;
      s.send_data(
        id,
        &grpc_frame(1, &zlib_encode(&resp.encode_to_vec())?),
        false,
      )
      .await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;

      // A compressed frame under `identity` is a protocol violation.
      let (id, _) = s.next_head().await?;
      let _req: GetRequest = s.read_msg().await?;
      s.send_head(
        id,
        &[(":status", "200"), ("grpc-encoding", "identity")],
        false,
      )
      .await?;
      s.send_data(id, &grpc_frame(1, &gzip_encode(b"bad", 2)?), false)
        .await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;

      // Unknown encodings are rejected, not guessed.
      let (id, _) = s.next_head().await?;
      let _req: GetRequest = s.read_msg().await?;
      s.send_head(
        id,
        &[(":status", "200"), ("grpc-encoding", "snappy")],
        false,
      )
      .await?;
      s.send_data(id, &grpc_frame(1, &gzip_encode(b"bad", 2)?), false)
        .await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;

      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let req = GetRequest {
      key: b"k".to_vec(),
      ..GetRequest::default()
    };
    let resp: GetResponse = channel
      .unary(
        path::tikv::KV_GET,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    assert_eq!(resp.value, b"deflate");

    let err = match channel
      .unary::<_, GetResponse>(
        path::tikv::KV_GET,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await
    {
      Ok(_) => return Err("identity-encoded compressed frame must fail".into()),
      Err(err) => err,
    };
    match err {
      GrpcError::Protocol(msg) => assert_eq!(msg, "compressed frame with identity encoding"),
      other => return Err(format!("unexpected error: {other}").into()),
    }

    let err = match channel
      .unary::<_, GetResponse>(
        path::tikv::KV_GET,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await
    {
      Ok(_) => return Err("unknown encoding must fail".into()),
      Err(err) => err,
    };
    match err {
      GrpcError::Protocol(msg) => assert_eq!(msg, "unsupported grpc-encoding"),
      other => return Err(format!("unexpected error: {other}").into()),
    }

    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn decompression_bomb_is_rejected_at_the_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, _) = s.next_head().await?;
      let _req: GetRequest = s.read_msg().await?;
      let bomb = vec![0u8; 1024];
      s.send_head(id, &[(":status", "200"), ("grpc-encoding", "gzip")], false)
        .await?;
      s.send_data(id, &grpc_frame(1, &gzip_encode(&bomb, 9)?), false)
        .await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let cfg = H2Cfg {
      compression: GrpcCompressionCfg {
        max_decode_byte_cnt: 256,
        ..GrpcCompressionCfg::default()
      },
      ..H2Cfg::default()
    };
    let channel = GrpcChannel::from_split("test", client.clone(), client, cfg)?;
    let req = GetRequest {
      key: b"k".to_vec(),
      ..GetRequest::default()
    };
    let err = match channel
      .unary::<_, GetResponse>(
        path::tikv::KV_GET,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await
    {
      Ok(_) => return Err("a decompression bomb must be rejected".into()),
      Err(err) => err,
    };
    match err {
      GrpcError::Protocol(msg) => assert!(msg.contains("max_decode_byte_cnt"), "{msg}"),
      other => return Err(format!("unexpected error: {other}").into()),
    }
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_mux_roundtrips_mixed_compressed_frame() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
      assert_eq!(header(&field_li, "grpc-encoding"), Some("gzip"));
      s.send_head(id, &[(":status", "200"), ("grpc-encoding", "gzip")], false)
        .await?;
      for expected_flag in [0u8, 1u8] {
        let (flag, body) = s.read_grpc_frame().await?;
        assert_eq!(flag, expected_flag);
        let raw = if flag == 0 { body } else { gzip_decode(&body)? };
        let req = BatchCommandsRequest::decode(raw.as_slice())
          .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
        let cmd = match req.request_li.into_iter().next() {
          Some(BatchReq { cmd: Some(cmd) }) => cmd,
          _ => return Err(IoError::new(ErrorKind::InvalidData)),
        };
        let response = match cmd {
          BatchCmd::Empty(empty) => batch_resp::Cmd::Empty(BatchCommandsEmptyResponse {
            test_id: empty.test_id,
          }),
          BatchCmd::Get(_) => batch_resp::Cmd::Get(GetResponse {
            value: vec![b'r'; 4096],
            ..GetResponse::default()
          }),
          _ => return Err(IoError::new(ErrorKind::InvalidData)),
        };
        let resp = BatchCommandsResponse {
          response_li: vec![BatchResp {
            cmd: Some(response),
          }],
          request_id_li: req.request_id_li.clone(),
          transport_layer_load: 0,
          health_feedback: None,
        };
        let payload = if expected_flag == 0 {
          grpc_payload(&resp)
        } else {
          grpc_frame(1, &gzip_encode(&resp.encode_to_vec(), 2)?)
        };
        s.send_data(id, &payload, false).await?;
      }
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let cfg = H2Cfg {
      compression: GrpcCompressionCfg {
        outbound: GrpcCompression::gzip(2, 1024),
        ..GrpcCompressionCfg::default()
      },
      ..H2Cfg::default()
    };
    let channel = GrpcChannel::from_split("test", client.clone(), client, cfg)?;
    let mux = BatchCmdMux::open(&channel)?;
    let small = empty_req(7);
    let resp = mux
      .submit(small, TimeoutBudget::empty(), Instant::now())
      .await?;
    match resp.cmd {
      Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, 7),
      _ => return Err("unexpected small batch response".into()),
    }
    let large = BatchReq {
      cmd: Some(BatchCmd::Get(GetRequest {
        key: vec![b'k'; 4096],
        ..GetRequest::default()
      })),
    };
    let resp = mux
      .submit(large, TimeoutBudget::empty(), Instant::now())
      .await?;
    match resp.cmd {
      Some(batch_resp::Cmd::Get(get)) => assert_eq!(get.value, vec![b'r'; 4096]),
      _ => return Err("unexpected large batch response".into()),
    }
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

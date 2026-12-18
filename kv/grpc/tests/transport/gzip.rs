//! HTTP/2 and gRPC behaviour against an in-memory mock transport.

use std::{error, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_grpc::{GrpcChannel, GrpcCompression, GrpcCompressionCfg, H2Cfg};
use anydb_kv_proto::{
  kvrpcpb::{GetRequest, GetResponse},
  path,
};
use hio::{IoError, MockRuntime, chan::oneshot};
use hio_compress::{
  DecodeLimit, OneShotEncoder, StreamDecoder,
  gzip::{GzipCfg, GzipDecoder, GzipOneShot},
};
use hio_trait::ErrorKind;
use prost::Message;

use super::{mock_io::mock_pair, support::*};

/// Compresses one payload as RFC 1952 gzip.
pub(super) fn gzip_encode(raw: &[u8], level: u32) -> Result<Vec<u8>, hio::IoError> {
  let cfg = GzipCfg::new()
    .with_level(level)
    .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  let mut out = Vec::new();
  GzipOneShot::new(cfg)
    .compress_into(raw, &mut out)
    .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  Ok(out)
}

/// Inflates one gzip payload.
pub(super) fn gzip_decode(raw: &[u8]) -> Result<Vec<u8>, hio::IoError> {
  let mut out = Vec::new();
  let mut dec = GzipDecoder::new(DecodeLimit::new());
  dec
    .push(raw, &mut out)
    .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  dec
    .finish(&mut out)
    .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  Ok(out)
}

/// Deterministic high-entropy bytes that gzip cannot shrink.
fn high_entropy(len: usize) -> Vec<u8> {
  let mut state = 0x9e37_79b9_7f4a_7c15u64;
  let mut out = Vec::with_capacity(len);
  for _ in 0..len {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    out.push((state >> 24) as u8);
  }
  out
}

#[test]
fn gzip_small_message_keeps_identity_frame_and_negotiates_header() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, "grpc-encoding"), Some("gzip"));
      assert_eq!(
        header(&field_li, "grpc-accept-encoding"),
        Some("identity,gzip")
      );
      let (flag, body) = s.read_grpc_frame().await?;
      assert_eq!(flag, 0);
      let req =
        GetRequest::decode(body.as_slice()).map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      assert_eq!(req.key, b"k");
      let resp = GetResponse {
        value: b"v".to_vec(),
        ..GetResponse::default()
      };
      s.send_head(
        id,
        &[(":status", "200"), ("content-type", "application/grpc")],
        false,
      )
      .await?;
      s.send_data(id, &grpc_payload(&resp), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let cfg = H2Cfg {
      compression: GrpcCompressionCfg {
        outbound: GrpcCompression::gzip(2, 4096),
        ..GrpcCompressionCfg::default()
      },
      ..H2Cfg::default()
    };
    let channel = GrpcChannel::from_split("test", client.clone(), client, cfg)?;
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
    assert_eq!(resp.value, b"v");
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn gzip_large_compressible_message_roundtrips() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let key = vec![b'a'; 4096];
    let expected_key = key.clone();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, "grpc-encoding"), Some("gzip"));
      let (flag, body) = s.read_grpc_frame().await?;
      assert_eq!(flag, 1);
      let raw = gzip_decode(&body)?;
      let req =
        GetRequest::decode(raw.as_slice()).map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      assert_eq!(req.key, expected_key);
      let resp = GetResponse {
        value: vec![b'z'; 4096],
        ..GetResponse::default()
      };
      let compressed = gzip_encode(&resp.encode_to_vec(), 2)?;
      s.send_head(
        id,
        &[
          (":status", "200"),
          ("content-type", "application/grpc"),
          ("grpc-encoding", "gzip"),
        ],
        false,
      )
      .await?;
      s.send_data(id, &grpc_frame(1, &compressed), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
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
    let req = GetRequest {
      key,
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
    assert_eq!(resp.value, vec![b'z'; 4096]);
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn incompressible_payload_falls_back_to_identity() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let key = high_entropy(8192);
    let expected_key = key.clone();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, "grpc-encoding"), Some("gzip"));
      let (flag, body) = s.read_grpc_frame().await?;
      assert_eq!(flag, 0);
      let req =
        GetRequest::decode(body.as_slice()).map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      assert_eq!(req.key, expected_key);
      let resp = GetResponse {
        value: b"ok".to_vec(),
        ..GetResponse::default()
      };
      s.send_head(id, &[(":status", "200")], false).await?;
      s.send_data(id, &grpc_payload(&resp), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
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
    let req = GetRequest {
      key,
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
    assert_eq!(resp.value, b"ok");
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

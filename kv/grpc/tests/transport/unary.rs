//! HTTP/2 and gRPC behaviour against an in-memory mock transport.

use std::{
  error,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{GrpcChannel, GrpcError, H2Cfg};
use anydb_kv_proto::{
  kvrpcpb::{GetRequest, GetResponse},
  path,
};
use hio::{
  MockRuntime,
  buf::LocalBufMut,
  chan::oneshot,
  time::{sleep, timeout_at},
};
use hio_trait::IoResult;

use super::{mock_io::mock_pair, support::*};

const FRAME_GOAWAY: u8 = 0x7;

impl Server {
  /// Reads frames until a `WINDOW_UPDATE` for `stream_id` and the connection.
  async fn read_window_update_pair(&mut self, stream_id: u32) -> IoResult<(bool, bool)> {
    let mut conn = false;
    let mut stream = false;
    while !(conn && stream) {
      let frame = self.read_frame().await?;
      if frame.kind == FRAME_WINDOW_UPDATE {
        if frame.id == 0 {
          conn = true;
        } else if frame.id == stream_id {
          stream = true;
        }
      }
      if frame.kind == FRAME_RST_STREAM {
        break;
      }
    }
    Ok((conn, stream))
  }
}

#[test]
fn unary_response_trailer_and_trailer_only_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      let seen = s.handshake().await?;

      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::KV_GET));
      let req: GetRequest = s.read_msg().await?;
      assert_eq!(req.key, b"key");
      s.send_head(
        id,
        &[(":status", "200"), ("content-type", "application/grpc")],
        false,
      )
      .await?;
      let resp = GetResponse {
        value: b"value".to_vec(),
        ..GetResponse::default()
      };
      s.send_data(id, &grpc_payload(&resp), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;

      let (id2, field_li2) = s.next_head().await?;
      assert_eq!(header(&field_li2, ":path"), Some(path::tikv::KV_GET));
      let _req2: GetRequest = s.read_msg().await?;
      s.send_head(
        id2,
        &[
          (":status", "200"),
          ("content-type", "application/grpc"),
          ("grpc-status", "3"),
          ("grpc-message", "bad%20request"),
        ],
        true,
      )
      .await?;
      let _ = release_rx.await;
      Ok::<SettingSeen, hio::IoError>(seen)
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let req = GetRequest {
      key: b"key".to_vec(),
      version: 1,
      ..GetRequest::default()
    };
    let budget = TimeoutBudget::empty();
    let resp: GetResponse = channel
      .unary(path::tikv::KV_GET, &req, budget, Instant::now())
      .await?;
    assert_eq!(resp.value, b"value");

    let err = match channel
      .unary::<_, GetResponse>(path::tikv::KV_GET, &req, budget, Instant::now())
      .await
    {
      Ok(_) => return Err("expected a status error".into()),
      Err(err) => err,
    };
    match err {
      GrpcError::Status(status) => {
        assert_eq!(status.code, 3);
        assert_eq!(status.message, "bad request");
      }
      other => return Err(format!("unexpected error: {other}").into()),
    }

    let _ = release_tx.send(());
    let seen = srv.await??;
    assert_eq!(seen.header_table, Some(0));
    assert_eq!(seen.enable_push, Some(0));
    assert_eq!(seen.initial_window, Some(4 * 1024 * 1024));
    assert_eq!(seen.max_frame_size, Some(256 * 1024));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn fragmented_and_coalesced_frame_plus_window_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;

      let (id, _) = s.next_head().await?;
      let _req: GetRequest = s.read_msg().await?;
      let resp = GetResponse {
        value: vec![1u8; 700],
        ..GetResponse::default()
      };
      let mut all = Vec::new();
      let mut block = LocalBufMut::with_shared_cap(64);
      s.enc.encode_header(&mut block, ":status", "200");
      s.enc
        .encode_header(&mut block, "content-type", "application/grpc");
      all.extend_from_slice(&Server::frame(
        FRAME_HEADERS,
        FLAG_END_HEADERS,
        id,
        block.as_slice(),
      ));
      all.extend_from_slice(&Server::frame(FRAME_DATA, 0, id, &grpc_payload(&resp)));
      let mut tail = LocalBufMut::with_shared_cap(32);
      s.enc.encode_header(&mut tail, "grpc-status", "0");
      all.extend_from_slice(&Server::frame(
        FRAME_HEADERS,
        FLAG_END_HEADERS | FLAG_END_STREAM,
        id,
        tail.as_slice(),
      ));
      // One byte per write exercises the split-read path.
      for byte in &all {
        s.write_raw(&[*byte]).await?;
      }
      let (conn_ack, stream_ack) = s.read_window_update_pair(id).await?;
      assert!(conn_ack);
      assert!(stream_ack);

      // The second response arrives as one coalesced buffer.
      let (id2, _) = s.next_head().await?;
      let _req2: GetRequest = s.read_msg().await?;
      let resp2 = GetResponse {
        value: vec![2u8; 700],
        ..GetResponse::default()
      };
      let mut merged = Vec::new();
      let mut block = LocalBufMut::with_shared_cap(64);
      s.enc.encode_header(&mut block, ":status", "200");
      merged.extend_from_slice(&Server::frame(
        FRAME_HEADERS,
        FLAG_END_HEADERS,
        id2,
        block.as_slice(),
      ));
      merged.extend_from_slice(&Server::frame(FRAME_DATA, 0, id2, &grpc_payload(&resp2)));
      let mut tail = LocalBufMut::with_shared_cap(32);
      s.enc.encode_header(&mut tail, "grpc-status", "0");
      merged.extend_from_slice(&Server::frame(
        FRAME_HEADERS,
        FLAG_END_HEADERS | FLAG_END_STREAM,
        id2,
        tail.as_slice(),
      ));
      s.write_raw(&merged).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let cfg = H2Cfg {
      initial_window: 1024,
      max_header_block: 64 * 1024,
      ..H2Cfg::default()
    };
    let channel = GrpcChannel::from_split("test", client.clone(), client, cfg)?;
    let req = GetRequest {
      key: b"k".to_vec(),
      ..GetRequest::default()
    };
    let budget = TimeoutBudget::empty();
    let first: GetResponse = channel
      .unary(path::tikv::KV_GET, &req, budget, Instant::now())
      .await?;
    assert_eq!(first.value, vec![1u8; 700]);
    let second: GetResponse = channel
      .unary(path::tikv::KV_GET, &req, budget, Instant::now())
      .await?;
    assert_eq!(second.value, vec![2u8; 700]);
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn ping_ack_and_goaway_marks_connection_unusable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let ping = Server::frame(FRAME_PING, 0, 0, b"12345678");
      s.write_raw(&ping).await?;
      loop {
        let frame = s.read_frame().await?;
        if frame.kind == FRAME_PING && frame.flag & FLAG_ACK != 0 {
          assert_eq!(frame.payload, b"12345678");
          break;
        }
      }
      let goaway = Server::frame(FRAME_GOAWAY, 0, 0, &[0, 0, 0, 0, 0, 0, 0, 0]);
      s.write_raw(&goaway).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    for _ in 0..200 {
      if !channel.is_usable() {
        break;
      }
      sleep(Duration::from_millis(1)).await;
    }
    assert!(!channel.is_usable());
    let err = match channel.bidi_stream(path::tikv::KV_GET, &[]) {
      Ok(_) => return Err("new stream after GOAWAY must fail".into()),
      Err(err) => err,
    };
    assert!(matches!(err, GrpcError::Closed));
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn out_of_range_max_frame_setting_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      // SETTINGS_MAX_FRAME_SIZE below the protocol minimum.
      let mut payload = Vec::new();
      payload.extend_from_slice(&5u16.to_be_bytes());
      payload.extend_from_slice(&16_000u32.to_be_bytes());
      let frame = Server::frame(FRAME_SETTINGS, 0, 0, &payload);
      s.write_raw(&frame).await?;
      let deadline = Instant::now() + Duration::from_millis(20);
      let mut kind_li = Vec::new();
      loop {
        let frame = match timeout_at(deadline, s.read_frame()).await {
          Ok(Ok(frame)) => frame,
          _ => break,
        };
        kind_li.push(frame.kind);
        if frame.kind == FRAME_GOAWAY {
          let code = u32::from_be_bytes([
            frame.payload[4],
            frame.payload[5],
            frame.payload[6],
            frame.payload[7],
          ]);
          assert_eq!(code, 1);
          break;
        }
      }
      assert!(kind_li.contains(&FRAME_GOAWAY), "client kinds: {kind_li:?}");
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    srv.await??;
    assert!(!channel.is_usable());
    let err = match channel.bidi_stream(path::tikv::KV_GET, &[]) {
      Ok(_) => return Err("connection must reject new streams".into()),
      Err(err) => err,
    };
    assert!(matches!(err, GrpcError::Closed));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn default_256k_max_frame_size_handles_single_large_data_frame() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let payload_len = 200 * 1024;
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      let seen = s.handshake().await?;
      assert_eq!(seen.max_frame_size, Some(256 * 1024));

      let (id, _) = s.next_head().await?;
      let _req: GetRequest = s.read_msg().await?;
      let resp = GetResponse {
        value: vec![b'L'; payload_len],
        ..GetResponse::default()
      };
      s.send_head(
        id,
        &[(":status", "200"), ("content-type", "application/grpc")],
        false,
      )
      .await?;
      // Exceeds the RFC 16 KiB default, delivered as one frame inside 256 KiB.
      s.send_data(id, &grpc_payload(&resp), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    assert_eq!(channel.cfg().max_frame_size, 256 * 1024);
    let req = GetRequest {
      key: b"large".to_vec(),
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
    assert_eq!(resp.value.len(), payload_len);
    assert!(resp.value.iter().all(|&b| b == b'L'));
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn invalid_configured_max_frame_size_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, _server_io) = mock_pair(&rt)?;
    let cfg = H2Cfg {
      max_frame_size: 8192,
      ..H2Cfg::default()
    };
    let err = match GrpcChannel::from_split("test", client.clone(), client, cfg) {
      Ok(_) => return Err("out-of-range max_frame_size must fail".into()),
      Err(err) => err,
    };
    assert!(matches!(err, GrpcError::Protocol(_)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn inbound_frame_above_configured_max_frame_size_triggers_goaway() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      let seen = s.handshake().await?;
      assert_eq!(seen.max_frame_size, Some(32 * 1024));
      // Send a DATA frame exceeding the client's 32 KiB limit.
      s.send_data(1, &vec![b'X'; 33 * 1024], false).await?;
      let deadline = Instant::now() + Duration::from_millis(50);
      let mut saw_frame_size_goaway = false;
      loop {
        let frame = match timeout_at(deadline, s.read_frame()).await {
          Ok(Ok(frame)) => frame,
          _ => break,
        };
        if frame.kind == FRAME_GOAWAY {
          let code = u32::from_be_bytes([
            frame.payload[4],
            frame.payload[5],
            frame.payload[6],
            frame.payload[7],
          ]);
          saw_frame_size_goaway = code == 0x6;
          break;
        }
      }
      assert!(saw_frame_size_goaway);
      Ok::<(), hio::IoError>(())
    })?;

    let cfg = H2Cfg {
      max_frame_size: 32 * 1024,
      ..H2Cfg::default()
    };
    let channel = GrpcChannel::from_split("test", client.clone(), client, cfg)?;
    srv.await??;
    assert!(!channel.is_usable());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn outbound_data_respects_peer_negotiated_max_frame_size() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = mock_pair(&rt)?;
    let (ready_tx, ready_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let payload_len = 80 * 1024;
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      // Advertise 64 KiB SETTINGS_MAX_FRAME_SIZE to the client and wait for its ACK.
      let mut setting = Vec::new();
      setting.extend_from_slice(&5u16.to_be_bytes());
      setting.extend_from_slice(&(64u32 * 1024).to_be_bytes());
      s.write_raw(&Server::frame(FRAME_SETTINGS, 0, 0, &setting))
        .await?;
      let mut ack_cnt = 0;
      while ack_cnt < 2 {
        let frame = s.read_frame().await?;
        if frame.kind == FRAME_SETTINGS && frame.flag & FLAG_ACK != 0 {
          ack_cnt += 1;
        }
      }
      let _ = ready_tx.send(());
      let (id, _) = s.next_head().await?;
      // Read raw DATA frames until END_STREAM and confirm the client coalesced above 16 KiB.
      let mut data_len_li = Vec::new();
      loop {
        let frame = s.read_frame().await?;
        if frame.kind == FRAME_DATA {
          data_len_li.push(frame.payload.len());
          if !frame.payload.is_empty() {
            s.send_window(id, frame.payload.len() as u32).await?;
            s.send_window(0, frame.payload.len() as u32).await?;
          }
          if frame.flag & FLAG_END_STREAM != 0 {
            break;
          }
        }
      }
      assert!(
        data_len_li.iter().any(|&len| len > 16_384 && len <= 65_536),
        "expected coalesced frame above 16 KiB, got {data_len_li:?}"
      );
      s.send_head(
        id,
        &[(":status", "200"), ("content-type", "application/grpc")],
        false,
      )
      .await?;
      let resp = GetResponse::default();
      s.send_data(id, &grpc_payload(&resp), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    // Wait until the peer SETTINGS_MAX_FRAME_SIZE has been acknowledged.
    let _ = ready_rx.await;
    let req = GetRequest {
      key: vec![b'K'; payload_len],
      ..GetRequest::default()
    };
    let _resp: GetResponse = channel
      .unary(
        path::tikv::KV_GET,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

//! Regression tests for SETTINGS entry cap and incremental `read_vec` (`HG1_28`).
#![cfg(any(target_os = "linux", target_os = "macos"))]

mod common;

use core::time::Duration;

use common::{Rig, Runtime};
use hio_exec::timeout;
use hio_h3::{H3ConnCfg, H3ServerConn, HEADERS, SETTINGS, code};
use hio_quic::{Error as QuicError, varint};

fn put_frame_head(out: &mut Vec<u8>, ty: u64, len: u64) {
  varint::put(out, ty);
  varint::put(out, len);
}

#[test]
fn settings_rejects_excessive_parameter_count_with_excessive_load() {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let rig = Rig::with_cfg(None, None, None);
    let (server_conn, client_conn) = rig.connect().await;

    let mut server = H3ServerConn::accept(server_conn, H3ConnCfg::default())
      .await
      .expect("h3 accept");

    let ctrl = client_conn.open_uni().await.expect("ctrl uni");
    let mut settings = Vec::new();
    // 65 distinct GREASE setting identifiers exceeds the 64-entry cap while
    // staying well below the byte payload cap.
    for idx in 0..65u64 {
      varint::put(&mut settings, 0x1f * (idx + 1) + 0x21);
      varint::put(&mut settings, idx);
    }
    let mut frame = Vec::new();
    varint::put(&mut frame, 0x00); // STREAM_CONTROL
    put_frame_head(&mut frame, SETTINGS, settings.len() as u64);
    frame.extend_from_slice(&settings);
    ctrl.send(&frame).await.expect("send settings");

    let err = timeout(Duration::from_secs(2), server.accept_request())
      .await
      .expect("accept timeout")
      .err()
      .expect("over-entry SETTINGS must fail");
    assert_eq!(err.code(), Some(code::H3_EXCESSIVE_LOAD));
    rig.stop();
  }));
}

#[test]
fn settings_rejects_oversize_payload_with_excessive_load() {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let rig = Rig::with_cfg(None, None, None);
    let (server_conn, client_conn) = rig.connect().await;

    let mut server = H3ServerConn::accept(server_conn, H3ConnCfg::default())
      .await
      .expect("h3 accept");

    let ctrl = client_conn.open_uni().await.expect("ctrl uni");
    let mut frame = Vec::new();
    varint::put(&mut frame, 0x00); // STREAM_CONTROL
    put_frame_head(&mut frame, SETTINGS, 4 * 1024 + 1);
    frame.push(0x06);
    ctrl
      .send(&frame)
      .await
      .expect("send oversize settings header");

    let err = timeout(Duration::from_secs(2), server.accept_request())
      .await
      .expect("accept timeout")
      .err()
      .expect("oversize SETTINGS must fail");
    assert_eq!(err.code(), Some(code::H3_EXCESSIVE_LOAD));
    rig.stop();
  }));
}

#[test]
fn settings_rejects_duplicate_parameter_with_settings_error() {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let rig = Rig::with_cfg(None, None, None);
    let (server_conn, client_conn) = rig.connect().await;

    let mut server = H3ServerConn::accept(server_conn, H3ConnCfg::default())
      .await
      .expect("h3 accept");

    let ctrl = client_conn.open_uni().await.expect("ctrl uni");
    let mut settings = Vec::new();
    varint::put(&mut settings, 0x06);
    varint::put(&mut settings, 1);
    varint::put(&mut settings, 0x06);
    varint::put(&mut settings, 2);
    let mut frame = Vec::new();
    varint::put(&mut frame, 0x00); // STREAM_CONTROL
    put_frame_head(&mut frame, SETTINGS, settings.len() as u64);
    frame.extend_from_slice(&settings);
    ctrl.send(&frame).await.expect("send duplicate settings");

    let err = timeout(Duration::from_secs(2), server.accept_request())
      .await
      .expect("accept timeout")
      .err()
      .expect("duplicate SETTINGS must fail");
    assert_eq!(err.code(), Some(code::H3_SETTINGS_ERROR));
    rig.stop();
  }));
}

#[test]
fn headers_above_frame_limit_fails_before_payload_arrival() {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let rig = Rig::with_cfg(None, None, None);
    let (server_conn, client_conn) = rig.connect().await;

    let cfg = H3ConnCfg {
      max_head_len: 32 * 1024 * 1024,
      head_timeout: Duration::from_secs(2),
      ..H3ConnCfg::default()
    };
    let mut server = H3ServerConn::accept(server_conn, cfg)
      .await
      .expect("h3 accept");

    let ctrl = client_conn.open_uni().await.expect("ctrl uni");
    let mut ctrl_frame = Vec::new();
    varint::put(&mut ctrl_frame, 0x00);
    put_frame_head(&mut ctrl_frame, SETTINGS, 0);
    ctrl.send(&ctrl_frame).await.expect("send settings");

    // Announce a HEADERS payload above the frame reader ceiling and send no
    // payload bytes at all.
    let req = client_conn.open_bidi().await.expect("open bidi");
    let mut head_bytes = Vec::new();
    put_frame_head(&mut head_bytes, HEADERS, 16 * 1024 * 1024 + 1);
    req
      .send(&head_bytes)
      .await
      .expect("send oversized headers header");

    let srv_err = timeout(Duration::from_secs(2), server.accept_request())
      .await
      .expect("accept timeout")
      .err()
      .expect("oversized headers must fail server connection");
    assert_eq!(srv_err.code(), Some(code::H3_EXCESSIVE_LOAD));
    rig.stop();
  }));
}

#[test]
fn truncated_large_headers_frame_fails_without_full_preallocation() {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let rig = Rig::with_cfg(None, None, None);
    let (server_conn, client_conn) = rig.connect().await;

    let cfg = H3ConnCfg {
      max_head_len: 128 * 1024,
      head_timeout: Duration::from_secs(2),
      ..H3ConnCfg::default()
    };
    let mut server = H3ServerConn::accept(server_conn, cfg)
      .await
      .expect("h3 accept");

    let ctrl = client_conn.open_uni().await.expect("ctrl uni");
    let mut ctrl_frame = Vec::new();
    varint::put(&mut ctrl_frame, 0x00);
    put_frame_head(&mut ctrl_frame, SETTINGS, 0);
    ctrl.send(&ctrl_frame).await.expect("send settings");

    // Announce a 64 KiB HEADERS frame, send only 1 payload byte, then FIN.
    let req = client_conn.open_bidi().await.expect("open bidi");
    let mut head_bytes = Vec::new();
    put_frame_head(&mut head_bytes, HEADERS, 64 * 1024);
    head_bytes.push(0x00);
    req.send(&head_bytes).await.expect("send truncated headers");
    req.finish().expect("finish truncated headers");

    let mut sink = [0u8; 16];
    let recv_err = timeout(Duration::from_secs(2), req.recv(&mut sink))
      .await
      .expect("close timeout")
      .expect_err("truncated headers must close peer connection");
    assert!(matches!(
      recv_err,
      QuicError::Closed | QuicError::StreamReset(_)
    ));

    let srv_err = timeout(Duration::from_secs(2), server.accept_request())
      .await
      .expect("accept timeout")
      .err()
      .expect("truncated headers must fail server connection");
    assert_eq!(srv_err.code(), Some(code::H3_FRAME_ERROR));
    rig.stop();
  }));
}

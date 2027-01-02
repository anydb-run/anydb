//! Regression tests for stream-scoped HTTP/3 head and trailer timeouts (`GV6_13`).
#![cfg(any(target_os = "linux", target_os = "macos"))]

mod common;

use core::time::Duration;

use common::{Rig, Runtime, SERVER_NAME};
use hio_buf::LocalBuf;
use hio_exec::{join, timeout};
use hio_h3::{
  DATA, Error as H3Error, H3ClientConn, H3ConnCfg, H3ServerConn, HEADERS, HeaderField,
  QpackEncoder, RequestHead, ResponseHead, code,
};
use hio_quic::varint;

/// Appends one HTTP/3 frame to `out`.
fn put_frame(out: &mut Vec<u8>, ty: u64, payload: &[u8]) {
  varint::put(out, ty);
  varint::put(out, payload.len() as u64);
  out.extend_from_slice(payload);
}

/// Builds a GET request head.
fn get_head(path: &str) -> RequestHead {
  RequestHead {
    method: LocalBuf::from_static(b"GET"),
    scheme: Some(LocalBuf::from_static(b"https")),
    authority: Some(LocalBuf::from_static(SERVER_NAME.as_bytes())),
    path: Some(LocalBuf::copy_from_slice(path.as_bytes())),
    field_li: Vec::new(),
    content_length: None,
  }
}

#[test]
fn server_head_timeout_is_stream_scoped_and_keeps_connection_alive() {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let rig = Rig::with_cfg(None, None, None);
    let (server_conn, client_conn) = rig.connect().await;
    let raw_client = client_conn.clone();
    let server_cfg = H3ConnCfg {
      read_timeout: Some(Duration::from_millis(60)),
      head_timeout: Duration::from_millis(120),
      ..H3ConnCfg::default()
    };
    let (server_res, client_res) = join(
      H3ServerConn::accept(server_conn, server_cfg),
      H3ClientConn::connect(client_conn, H3ConnCfg::default()),
    )
    .await;
    let mut server = server_res.expect("server accept");
    let client = client_res.expect("client connect");

    // Open a stream that sends one empty GREASE frame and then stalls silently
    // past `head_timeout`.
    let stalled = raw_client.open_bidi().await.expect("open stalled stream");
    let mut grease = Vec::new();
    put_frame(&mut grease, 0x21, &[]);
    stalled.send(&grease).await.expect("send grease frame");

    let stop_code = timeout(Duration::from_secs(3), stalled.stopped())
      .await
      .expect("stalled stream stop timeout")
      .expect("stalled stream stop code");
    assert_eq!(stop_code, code::H3_REQUEST_INCOMPLETE);
    assert!(
      raw_client.close_reason().is_none(),
      "head timeout must not close the QUIC connection"
    );

    // Another stream on the same connection still completes normally.
    let srv_task = async {
      let req = timeout(Duration::from_secs(3), server.accept_request())
        .await
        .expect("accept timeout")
        .expect("accept ok")
        .expect("request");
      req
        .send
        .write_head(
          ResponseHead {
            status: 200,
            field_li: Vec::new(),
            content_length: Some(2),
          },
          false,
        )
        .await
        .expect("write head");
      req.send.write_chunk(b"ok", true).await.expect("write body");
    };
    let ((), resp) = join(
      srv_task,
      timeout(Duration::from_secs(3), client.request(get_head("/ok"), &[])),
    )
    .await;
    let resp = resp.expect("client timeout").expect("client response");
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, b"ok");
    assert!(raw_client.close_reason().is_none());

    rig.stop();
  });
}

#[test]
fn client_head_timeout_returns_request_incomplete_without_closing_conn() {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let rig = Rig::with_cfg(None, None, None);
    let (server_conn, client_conn) = rig.connect().await;
    let raw_client = client_conn.clone();
    let client_cfg = H3ConnCfg {
      read_timeout: None,
      head_timeout: Duration::from_millis(120),
      ..H3ConnCfg::default()
    };
    let (server_res, client_res) = join(
      H3ServerConn::accept(server_conn, H3ConnCfg::default()),
      H3ClientConn::connect(client_conn, client_cfg),
    )
    .await;
    let mut server = server_res.expect("server accept");
    let client = client_res.expect("client connect");

    let srv_task = async {
      let first = timeout(Duration::from_secs(3), server.accept_request())
        .await
        .expect("first accept timeout")
        .expect("first accept")
        .expect("first req");
      // Wait for the client to time out on the first stream without sending
      // response headers, then stay alive to serve a second stream.
      let _ = timeout(Duration::from_secs(3), first.send.stopped()).await;
      let second = timeout(Duration::from_secs(3), server.accept_request())
        .await
        .expect("second accept timeout")
        .expect("second accept")
        .expect("second req");
      second
        .send
        .write_head(
          ResponseHead {
            status: 204,
            field_li: Vec::new(),
            content_length: None,
          },
          true,
        )
        .await
        .expect("second write_head");
    };

    let cli_task = async {
      let err = timeout(
        Duration::from_secs(3),
        client.request(get_head("/slow"), &[]),
      )
      .await
      .expect("slow request outer timeout")
      .expect_err("first request must fail with head timeout");
      assert!(
        matches!(
          err,
          H3Error::H3 {
            code: code::H3_REQUEST_INCOMPLETE,
            ..
          }
        ),
        "unexpected error: {err:?}"
      );
      assert!(!err.is_connection());
      assert!(raw_client.close_reason().is_none());

      let second = timeout(
        Duration::from_secs(3),
        client.request(get_head("/fast"), &[]),
      )
      .await
      .expect("second request outer timeout")
      .expect("second request must succeed");
      assert_eq!(second.status, 204);
    };

    join(srv_task, cli_task).await;
    rig.stop();
  });
}

#[test]
fn trailer_timeout_fires_without_read_timeout_when_qpack_blocked() {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let rig = Rig::with_cfg(None, None, None);
    let (server_conn, client_conn) = rig.connect().await;
    let raw_client = client_conn.clone();
    let server_cfg = H3ConnCfg {
      read_timeout: None,
      head_timeout: Duration::from_millis(120),
      qpack_max_table_capacity: 4096,
      qpack_blocked_stream: 4,
      ..H3ConnCfg::default()
    };
    let client_cfg = H3ConnCfg {
      qpack_max_table_capacity: 4096,
      qpack_blocked_stream: 4,
      ..H3ConnCfg::default()
    };
    let (server_res, client_res) = join(
      H3ServerConn::accept(server_conn, server_cfg),
      H3ClientConn::connect(client_conn, client_cfg),
    )
    .await;
    let mut server = server_res.expect("server accept");
    let client = client_res.expect("client connect");

    // Raw stream sends static HEADERS + DATA, followed by a QPACK-blocked
    // trailer HEADERS whose encoder instruction is intentionally withheld.
    let stalled = raw_client.open_bidi().await.expect("open bidi");
    let stream_id = stalled.id();
    let mut static_enc = QpackEncoder::new(0, 0);
    let (req_block, _) = static_enc.encode(
      stream_id,
      [
        (b":method".as_slice(), b"POST".as_slice()),
        (b":scheme".as_slice(), b"https".as_slice()),
        (b":authority".as_slice(), SERVER_NAME.as_bytes()),
        (b":path".as_slice(), b"/trailer".as_slice()),
      ],
    );
    let mut dyn_enc = QpackEncoder::new(4096, 4);
    let (trailer_block, _) = dyn_enc.encode(
      stream_id,
      [(b"x-trailer".as_slice(), b"blocked".as_slice())],
    );
    assert!(
      !dyn_enc.take_pending().is_empty(),
      "trailer block must reference an unseen dynamic table insertion"
    );

    let mut wire = Vec::new();
    put_frame(&mut wire, HEADERS, &req_block);
    put_frame(&mut wire, DATA, b"payload");
    put_frame(&mut wire, HEADERS, &trailer_block);
    stalled.send(&wire).await.expect("send request + trailer");

    let mut req = timeout(Duration::from_secs(3), server.accept_request())
      .await
      .expect("accept timeout")
      .expect("accept ok")
      .expect("request");
    let body_err = timeout(Duration::from_secs(3), req.body.read_all(4096))
      .await
      .expect("trailer timeout must bound read_all even with read_timeout = None")
      .expect_err("qpack-blocked trailer must time out");
    assert!(
      matches!(
        body_err,
        H3Error::H3 {
          code: code::H3_REQUEST_INCOMPLETE,
          ..
        }
      ),
      "unexpected trailer error: {body_err:?}"
    );
    assert!(!body_err.is_connection());
    let _ = req.send.reset(code::H3_REQUEST_INCOMPLETE);
    assert!(
      raw_client.close_reason().is_none(),
      "trailer timeout must not close the connection"
    );

    // Subsequent normal request still completes on the same connection.
    let srv_task = async {
      let ok_req = timeout(Duration::from_secs(3), server.accept_request())
        .await
        .expect("second accept timeout")
        .expect("second accept")
        .expect("second request");
      ok_req
        .send
        .write_head(
          ResponseHead {
            status: 200,
            field_li: Vec::new(),
            content_length: Some(4),
          },
          false,
        )
        .await
        .expect("write head");
      ok_req
        .send
        .write_chunk(b"done", true)
        .await
        .expect("write body");
    };
    let ((), resp) = join(
      srv_task,
      timeout(
        Duration::from_secs(3),
        client.request(get_head("/after-trailer"), &[]),
      ),
    )
    .await;
    let resp = resp.expect("second client timeout").expect("second resp");
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, b"done");

    let _: Vec<HeaderField> = resp.header_li;
    rig.stop();
  });
}

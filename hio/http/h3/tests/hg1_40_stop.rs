//! Shutdown must release the HTTP/3 control and QPACK stream readers (`HG1_40`).
#![cfg(any(target_os = "linux", target_os = "macos"))]

mod common;

use core::time::Duration;

use common::{Rig, Runtime};
use hio_exec::{sleep, timeout};
use hio_h3::{DATA, H3ConnCfg, H3ServerConn, SETTINGS};
use hio_quic::varint;

/// Unidirectional stream type of the control stream.
const STREAM_CONTROL: u64 = 0x00;
/// Unidirectional stream type of the QPACK encoder stream.
const STREAM_QPACK_ENCODER: u64 = 0x02;

/// Appends one frame to `out`.
fn put_frame(out: &mut Vec<u8>, ty: u64, payload: &[u8]) {
  varint::put(out, ty);
  varint::put(out, payload.len() as u64);
  out.extend_from_slice(payload);
}

#[test]
fn stop_releases_control_and_qpack_stream_readers() {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let rig = Rig::with_cfg(None, None, None);
    let (server_conn, client_conn) = rig.connect().await;
    let mut server = H3ServerConn::accept(server_conn, H3ConnCfg::default())
      .await
      .expect("h3 accept");

    // A control stream carrying SETTINGS, so the server reader reaches its idle
    // frame loop.
    let ctrl = client_conn.open_uni().await.expect("ctrl uni");
    let mut settings = Vec::new();
    varint::put(&mut settings, STREAM_CONTROL);
    put_frame(&mut settings, SETTINGS, &[]);
    ctrl.send(&settings).await.expect("send settings");

    // A QPACK encoder stream, whose reader idles on the same transport.
    let enc_uni = client_conn.open_uni().await.expect("encoder uni");
    let mut enc_hdr = Vec::new();
    varint::put(&mut enc_hdr, STREAM_QPACK_ENCODER);
    enc_uni.send(&enc_hdr).await.expect("send encoder type");
    // Give the type-read task time to spawn the QPACK reader before the stop, so
    // that reader and the control reader are both idle on the transport.
    sleep(Duration::from_millis(20)).await;

    for _ in 0..200 {
      if server.peer_setting().is_some() {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    assert!(server.peer_setting().is_some(), "server must see SETTINGS");

    server.stop();
    let drained = timeout(Duration::from_secs(1), server.accept_request())
      .await
      .expect("stop timeout")
      .expect("stop result");
    assert!(drained.is_none());

    // A DATA frame on the control stream and a malformed encoder instruction are
    // both connection errors, so a reader that still owned its stream would fail
    // the connection the server has already stopped.
    let mut bad_ctrl = Vec::new();
    put_frame(&mut bad_ctrl, DATA, b"x");
    ctrl.send(&bad_ctrl).await.expect("send control DATA");
    enc_uni
      .send(&[0x85, 0x00])
      .await
      .expect("send malformed instruction");
    sleep(Duration::from_millis(80)).await;

    let after_stop = timeout(Duration::from_millis(200), server.accept_request())
      .await
      .expect("accept timeout");
    let err = match after_stop {
      Ok(req) => {
        assert!(req.is_none(), "stopped connection must yield None");
        None
      }
      Err(err) => Some(err),
    };
    assert!(
      err.is_none(),
      "a stopped connection must not read its control or QPACK streams: {err:?}"
    );
    rig.stop();
  });
}

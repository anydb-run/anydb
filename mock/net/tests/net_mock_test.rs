use std::{
  cell::Cell,
  future::Future,
  mem::size_of,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use anydb_mock_net::{
  HookEvent, MemCoreHook, MemDuplexConn, MemIdleSession, MemTlsWatcher, conformance,
  mem_duplex_pair, mem_duplex_pair_with_abort,
};
use anydb_spi_net::{
  AlignedByteStream, AsyncByteStream, CoreHook, FrameCodec, IdleParkReq, IdleSessionSpi,
  IdleSlotMeta, IdleTls, IdleTlsMode, NetErr, NetResult, ResumedConn, TlsReloadWatcher,
  TlsSnapshot,
};
use anydb_spi_type::{DatabaseId, DeadlineMs, OrgId, TenantId, Tso};
use hio_buf::AlignedBuf;
use hio_exec::join;
use hio_sync::AbortSource;

fn poll_once<F: Future + ?Sized>(fut: Pin<&mut F>) -> Poll<F::Output> {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  fut.poll(&mut cx)
}

fn drive<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  for _ in 0..512 {
    if let Poll::Ready(val) = poll_once(fut.as_mut()) {
      return val;
    }
  }
  panic!("future did not complete within poll budget");
}

struct LenPrefixCodec {
  max_frame_len: u32,
}

impl FrameCodec for LenPrefixCodec {
  type Frame = Vec<u8>;

  fn decode_frame(&mut self, src: &mut Vec<u8>) -> NetResult<Option<Self::Frame>> {
    if src.len() < 4 {
      return Ok(None);
    }
    let len = u32::from_be_bytes([src[0], src[1], src[2], src[3]]);
    if len > self.max_frame_len {
      return Err(NetErr::FrameTooLarge { byte_len: len });
    }
    let total = 4 + len as usize;
    if src.len() < total {
      return Ok(None);
    }
    let frame = src[4..total].to_vec();
    src.drain(..total);
    Ok(Some(frame))
  }

  fn encode_frame(&mut self, frame: &Self::Frame, dst: &mut Vec<u8>) -> NetResult<()> {
    let byte_len = u32::try_from(frame.len()).map_err(|_| NetErr::FrameTooLarge {
      byte_len: u32::MAX,
    })?;
    if byte_len > self.max_frame_len {
      return Err(NetErr::FrameTooLarge { byte_len });
    }
    dst.extend_from_slice(&byte_len.to_be_bytes());
    dst.extend_from_slice(frame);
    Ok(())
  }
}

#[test]
fn net_err_size_within_budget() {
  assert!(size_of::<NetErr>() <= 24);
}

#[test]
fn duplex_read_write_backpressure_and_eof() {
  let abort = AbortSource::new();
  let (mut left, mut right) = mem_duplex_pair(4, abort.token());
  let payload = b"hello-anydb-duplex-stream";

  let (write_res, read_res) = drive(join(
    async {
      left.write_all(payload).await?;
      left.flush().await?;
      left.shutdown().await
    },
    async {
      let mut out = Vec::new();
      let mut chunk = [0_u8; 6];
      loop {
        let n = right.read_into(&mut chunk).await?;
        if n == 0 {
          break;
        }
        out.extend_from_slice(&chunk[..n]);
      }
      Ok::<Vec<u8>, NetErr>(out)
    },
  ));

  assert!(write_res.is_ok());
  assert_eq!(read_res.unwrap(), payload);
  assert!(left.is_tx_closed());
  assert!(right.is_rx_closed());

  // Writing after shutdown returns Closed.
  assert!(matches!(drive(left.write_all(b"x")), Err(NetErr::Closed)));

  // Dropping one endpoint delivers clean EOF to the surviving peer.
  let (mut alive, peer) = mem_duplex_pair(8, abort.token());
  drop(peer);
  let mut buf = [0_u8; 4];
  assert_eq!(drive(alive.read_into(&mut buf)).unwrap(), 0);
}

#[test]
fn duplex_aligned_buf_round_trip() {
  let abort = AbortSource::new();
  let (mut tx, mut rx) = mem_duplex_pair(64, abort.token());
  let data = b"aligned-frame-payload-0123456789";
  let src = AlignedBuf::from_slice(data);
  let mut dst = AlignedBuf::with_zeroed(64);

  let (w_res, r_res) = drive(join(tx.write_aligned(&src), rx.read_aligned(&mut dst)));
  assert!(w_res.is_ok());
  assert_eq!(r_res.unwrap(), data.len());
  assert_eq!(dst.as_slice(), data);
  assert_eq!(dst.len(), data.len());
}

#[test]
fn abort_token_interrupts_pending_read_and_write() {
  // Pre-aborted token fails immediately.
  let pre_abort = AbortSource::new();
  pre_abort.abort();
  let (mut pre_tx, mut pre_rx) = mem_duplex_pair(8, pre_abort.token());
  let mut buf = [0_u8; 4];
  assert!(matches!(
    drive(pre_rx.read_into(&mut buf)),
    Err(NetErr::Aborted)
  ));
  assert!(matches!(
    drive(pre_tx.write_all(b"hi")),
    Err(NetErr::Aborted)
  ));

  // Pending read aborts immediately once AbortSource::abort fires.
  let read_abort = AbortSource::new();
  let write_abort = AbortSource::new();
  let (mut writer, mut reader) =
    mem_duplex_pair_with_abort(2, write_abort.token(), read_abort.token());

  let mut read_buf = [0_u8; 8];
  let mut read_fut = pin!(reader.read_into(&mut read_buf));
  assert!(poll_once(read_fut.as_mut()).is_pending());
  read_abort.abort();
  assert!(matches!(
    poll_once(read_fut.as_mut()),
    Poll::Ready(Err(NetErr::Aborted))
  ));

  // Fill bounded buffer so write blocks, then abort writer immediately.
  assert!(drive(writer.write_all(b"ab")).is_ok());
  let mut write_fut = pin!(writer.write_all(b"cd"));
  assert!(poll_once(write_fut.as_mut()).is_pending());
  write_abort.abort();
  assert!(matches!(
    poll_once(write_fut.as_mut()),
    Poll::Ready(Err(NetErr::Aborted))
  ));
}

#[test]
fn core_hook_gate_drain_waits_for_inflight_conn() {
  let hook = MemCoreHook::new();
  hook.on_core_enter(0);
  let lease1 = hook.on_conn_accept(0, 1).expect("accept 1");
  let lease2 = hook.on_conn_accept(0, 2).expect("accept 2");
  assert_eq!(hook.active_cnt(), 2);

  hook.on_drain_start(0);
  assert!(hook.is_draining());
  assert!(matches!(hook.on_conn_accept(0, 3), Err(NetErr::Closed)));

  let mut drain_fut = pin!(hook.drain());
  assert!(poll_once(drain_fut.as_mut()).is_pending());

  drop(lease1);
  hook.on_conn_close(0, 1);
  assert_eq!(hook.active_cnt(), 1);
  assert!(poll_once(drain_fut.as_mut()).is_pending());

  drop(lease2);
  hook.on_conn_close(0, 2);
  assert_eq!(hook.active_cnt(), 0);
  assert!(matches!(poll_once(drain_fut.as_mut()), Poll::Ready(())));

  assert_eq!(
    hook.event_li(),
    vec![
      HookEvent::CoreEnter { core_id: 0 },
      HookEvent::ConnAccept {
        core_id: 0,
        conn_id: 1,
      },
      HookEvent::ConnAccept {
        core_id: 0,
        conn_id: 2,
      },
      HookEvent::DrainStart { core_id: 0 },
      HookEvent::ConnReject {
        core_id: 0,
        conn_id: 3,
      },
      HookEvent::ConnClose {
        core_id: 0,
        conn_id: 1,
      },
      HookEvent::ConnClose {
        core_id: 0,
        conn_id: 2,
      },
    ]
  );
}

#[test]
fn frame_codec_partial_and_multi_frame_round_trip() {
  let mut codec = LenPrefixCodec { max_frame_len: 16 };
  let mut wire = Vec::new();
  let f1 = b"alpha".to_vec();
  let f2 = b"beta-gamma".to_vec();
  codec.encode_frame(&f1, &mut wire).unwrap();
  codec.encode_frame(&f2, &mut wire).unwrap();

  let mut rx = Vec::new();
  // Partial header yields None without consuming bytes.
  rx.extend_from_slice(&wire[..2]);
  assert_eq!(codec.decode_frame(&mut rx).unwrap(), None);
  assert_eq!(rx.len(), 2);

  // Partial body yields None.
  rx.extend_from_slice(&wire[2..6]);
  assert_eq!(codec.decode_frame(&mut rx).unwrap(), None);
  assert_eq!(rx.len(), 6);

  // Feeding the rest decodes both coalesced frames in order.
  rx.extend_from_slice(&wire[6..]);
  assert_eq!(codec.decode_frame(&mut rx).unwrap(), Some(f1));
  assert_eq!(codec.decode_frame(&mut rx).unwrap(), Some(f2));
  assert!(rx.is_empty());
  assert_eq!(codec.decode_frame(&mut rx).unwrap(), None);

  // Oversized frame is rejected cleanly on encode and decode.
  let too_big = vec![0_u8; 32];
  assert!(matches!(
    codec.encode_frame(&too_big, &mut Vec::new()),
    Err(NetErr::FrameTooLarge { byte_len: 32 })
  ));
  let mut bad_wire = 32_u32.to_be_bytes().to_vec();
  assert!(matches!(
    codec.decode_frame(&mut bad_wire),
    Err(NetErr::FrameTooLarge { byte_len: 32 })
  ));
}

#[test]
fn idle_session_dehydrate_park_and_resume() {
  let abort = AbortSource::new();
  let (io, _peer) = mem_duplex_pair(16, abort.token());
  let tenant_id = TenantId::new(7).unwrap();
  let meta = IdleSlotMeta {
    pid: 42,
    tenant_id,
    org_id: OrgId::new(11),
    db_id: DatabaseId::new(3),
    admitted: Tso::from_part(1000, 1),
    deadline_ms: DeadlineMs::new(0),
  };
  let mut session = MemIdleSession::new(
    meta,
    0,
    b"cancel-key".as_slice(),
    b"guc=search_path:public".to_vec(),
  )
  .with_timeout_ms(30_000);

  assert_eq!(session.idle_timeout_ms(), 30_000);
  assert!(session.verify_cancel(b"cancel-key"));
  assert!(!session.verify_cancel(b"cancel-bad"));
  assert_eq!(session.idle_meta().unwrap().tenant_id, tenant_id);
  assert_eq!(
    session.idle_meta().unwrap().deadline_ms,
    DeadlineMs::new(30_000)
  );

  let overlay = session.dehydrate_overlay().unwrap();
  assert!(session.cold_state.is_empty());
  assert!(session.dehydrate_overlay().is_none());

  let park_req = IdleParkReq {
    io,
    tls: IdleTls::<()>::Plain,
    abort: abort.token(),
    session,
    idle_timeout_ms: 30_000,
    deep_delay_ms: 5_000,
    tenant_id: Some(tenant_id),
    deadline_ms: Some(DeadlineMs::new(30_000)),
  };

  let mut resumed: ResumedConn<MemDuplexConn, MemIdleSession> = ResumedConn {
    id: 99,
    io: park_req.io,
    tls: park_req.tls,
    abort: park_req.abort,
    rx_prefix: b"PING".to_vec(),
    session: park_req.session,
  };
  assert!(resumed.session.rehydrate_overlay(&overlay.payload).is_ok());
  assert_eq!(resumed.session.cold_state, b"guc=search_path:public");
  assert_eq!(resumed.rx_prefix, b"PING");
  assert_eq!(resumed.tls.mode(), IdleTlsMode::Plain);
}

#[test]
fn tls_watcher_hot_reload_and_close() {
  let watcher = MemTlsWatcher::new();
  assert!(watcher.current().is_none());

  let saw_ver = Cell::new(0_u64);
  let mut wait_fut = pin!(watcher.wait_changed(0));
  assert!(poll_once(wait_fut.as_mut()).is_pending());

  let v1 = watcher
    .rotate(b"cert-v1".as_slice(), ["h2".into(), "http/1.1".into()])
    .unwrap();
  assert_eq!(v1, 1);

  match poll_once(wait_fut.as_mut()) {
    Poll::Ready(Ok(snap)) => {
      saw_ver.set(snap.ver);
      assert_eq!(&*snap.cert_der, b"cert-v1");
      assert_eq!(snap.alpn_li.len(), 2);
    }
    other => panic!("unexpected poll result: {other:?}"),
  }
  assert_eq!(saw_ver.get(), 1);

  // Waiting for an older version returns immediately with the latest snapshot.
  let v2 = watcher
    .rotate(b"cert-v2".as_slice(), ["h2".into()])
    .unwrap();
  assert_eq!(v2, 2);
  let immediate = drive(watcher.wait_changed(0)).unwrap();
  assert_eq!(
    immediate,
    TlsSnapshot {
      ver: 2,
      cert_der: b"cert-v2".to_vec().into_boxed_slice(),
      alpn_li: vec!["h2".into()].into_boxed_slice(),
    }
  );

  // Closing the watcher causes a pending wait to fail with Closed.
  let mut closed_wait = pin!(watcher.wait_changed(2));
  assert!(poll_once(closed_wait.as_mut()).is_pending());
  watcher.close();
  assert!(matches!(
    poll_once(closed_wait.as_mut()),
    Poll::Ready(Err(NetErr::Closed))
  ));
}

#[test]
fn net_conformance_suite_passes() {
  let abort = AbortSource::new();
  let (mut left, mut right) = mem_duplex_pair(4, abort.token());
  drive(conformance::check_async_byte_stream(
    &mut left,
    &mut right,
    b"conformance-stream-payload",
  ))
  .unwrap();

  let (mut aligned_left, mut aligned_right) = mem_duplex_pair(8, abort.token());
  drive(conformance::check_aligned_byte_stream(
    &mut aligned_left,
    &mut aligned_right,
    b"conformance-aligned-payload",
  ))
  .unwrap();

  let mut codec = LenPrefixCodec { max_frame_len: 16 };
  let frame_a = b"alpha".to_vec();
  let frame_b = b"beta-gamma".to_vec();
  let oversized = vec![0_u8; 32];
  conformance::check_frame_codec(&mut codec, &frame_a, &frame_b, Some(&oversized)).unwrap();

  let tenant_id = TenantId::new(9).unwrap();
  let meta = IdleSlotMeta {
    pid: 77,
    tenant_id,
    org_id: OrgId::new(5),
    db_id: DatabaseId::new(2),
    admitted: Tso::from_part(2000, 1),
    deadline_ms: DeadlineMs::new(15_000),
  };
  let mut session = MemIdleSession::new(
    meta,
    15_000,
    b"secret-ok".as_slice(),
    b"state=warm".to_vec(),
  );
  conformance::check_idle_session(&mut session, b"secret-ok", b"secret-bad").unwrap();

  let hook = MemCoreHook::new();
  conformance::check_core_hook(&hook, 0).unwrap();

  let watcher = MemTlsWatcher::new();
  let snap = drive(conformance::check_tls_reload_watcher(&watcher, 0, || {
    watcher
      .rotate(b"cert-conf".as_slice(), ["h2".into()])
      .map(|_| ())
      .map_err(|err| Box::from(err.to_string()))
  }))
  .unwrap();
  assert_eq!(snap.ver, 1);
}

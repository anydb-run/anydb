use std::{
  future::Future,
  mem::size_of,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use anydb_mock_net::{
  MemDuplexConn, MemIdleSession, conformance, mem_duplex_pair, mem_duplex_pair_with_abort,
};
use anydb_spi_net::{
  IdleParkReq, IdleSessionSpi, IdleSlotMeta, IdleTls, IdleTlsMode, NetErr, ResumedConn,
};
use anydb_spi_type::{DeadlineMs, TenantId};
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
fn idle_session_dehydrate_park_and_resume() {
  let abort = AbortSource::new();
  let (io, _peer) = mem_duplex_pair(16, abort.token());
  let tenant_id = TenantId::new(7).unwrap();
  let meta = IdleSlotMeta {
    pid: 42,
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
  assert_eq!(session.idle_meta().unwrap().pid, 42);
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
fn net_conformance_suite_passes() {
  let meta = IdleSlotMeta {
    pid: 77,
    deadline_ms: DeadlineMs::new(15_000),
  };
  let mut session = MemIdleSession::new(
    meta,
    15_000,
    b"secret-ok".as_slice(),
    b"state=warm".to_vec(),
  );
  conformance::check_idle_session(&mut session, b"secret-ok", b"secret-bad").unwrap();
}

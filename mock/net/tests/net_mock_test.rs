use std::{
  future::Future,
  io,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_net::{MemIdleSession, conformance, mem_duplex_pair, mem_duplex_pair_with_abort};
use anydb_spi_net::{IdleSessionSpi, IdleSlotMeta, NetErr};
use anydb_spi_type::DeadlineMs;
use hio_exec::join;
use hio_sync::AbortSource;
use hio_test_support::block_on as drive;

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

  let () = write_res.expect("duplex write, flush, and shutdown succeed");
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

  let mut cx = Context::from_waker(Waker::noop());
  let mut read_buf = [0_u8; 8];
  let mut read_fut = pin!(reader.read_into(&mut read_buf));
  assert!(read_fut.as_mut().poll(&mut cx).is_pending());
  read_abort.abort();
  assert!(matches!(
    read_fut.as_mut().poll(&mut cx),
    Poll::Ready(Err(NetErr::Aborted))
  ));

  // Fill bounded buffer so write blocks, then abort writer immediately.
  let () = drive(writer.write_all(b"ab")).expect("bounded buffer accepts initial write");
  let mut write_fut = pin!(writer.write_all(b"cd"));
  assert!(write_fut.as_mut().poll(&mut cx).is_pending());
  write_abort.abort();
  assert!(matches!(
    write_fut.as_mut().poll(&mut cx),
    Poll::Ready(Err(NetErr::Aborted))
  ));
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
  )
  .with_timeout_ms(30_000);

  assert_eq!(session.idle_timeout_ms(), 30_000);
  assert_eq!(session.idle_meta().unwrap().pid, 77);
  assert_eq!(
    session.idle_meta().unwrap().deadline_ms,
    DeadlineMs::new(30_000)
  );
  conformance::check_idle_session(&mut session, b"secret-ok", b"secret-bad").unwrap();
  assert_eq!(session.cold_state, b"state=warm");
}

#[test]
fn net_err_preserves_io_error_kind() {
  let raw = io::Error::new(io::ErrorKind::ConnectionReset, "peer reset");
  let net_err = NetErr::from(raw);
  assert!(matches!(
    net_err,
    NetErr::Io(ref err) if err.kind() == io::ErrorKind::ConnectionReset
  ));
}

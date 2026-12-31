//! Cancel router, stateless derived secret verification and shutdown latch tests.

use core::mem::size_of;
use std::{io, time::Duration};

use anydb_net::{
  CANCEL_INBOX_CAP, CANCEL_KEY_LEN, CancelHub, CancelPort, CancelRegistry, CancelReq, Shutdown,
  derive_cancel_secret, serve_cancel,
};
use hio::{conn::arm_shutdown, signal::SignalError, spawn_local, yield_now};
use hio_exec::timeout;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn req(pid: u32, secret: &[u8]) -> io::Result<CancelReq> {
  CancelReq::new(pid, secret)
    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid cancel secret"))
}

#[test]
fn cancel_payload_stays_compact() {
  // Two inline fields and one tag fit in the former 256-byte secret footprint
  // several times over, and short protocol secrets allocate nothing.
  let size = size_of::<CancelReq>();
  assert!(size <= 32, "cancel request grew to {size} bytes");
  let req = req(1, b"secret").expect("valid cancel secret");
  assert_eq!(req.secret_slice(), b"secret");
}

#[test]
fn derived_secret_verifies_without_stored_secret() -> io::Result<()> {
  let core_key = [7_u8; CANCEL_KEY_LEN];
  let registry = CancelRegistry::with_key(core_key);
  let (key, token) = registry.register_derived(11, 42, 0x0003_0000);
  let expected = derive_cancel_secret(&core_key, 11, 42, 0x0003_0000);
  assert!(key.verify(&expected));

  let valid = req(11, key.as_bytes())?;
  assert!(key.matches_secret(valid.secret_slice()));
  assert!(registry.cancel(&valid));
  assert!(token.is_aborted());

  let wrong_epoch = derive_cancel_secret(&core_key, 11, 43, 0x0003_0000);
  assert!(!key.verify(&wrong_epoch));
  assert!(!key.matches_secret(wrong_epoch.as_bytes()));
  Ok(())
}

#[hio::test]
async fn cancel_router_delivers_and_shutdown_stops_service() -> io::Result<()> {
  let (router, port_li) = CancelHub::new(4).expect("valid core count");
  assert_eq!(router.core_cnt(), 4);
  // Backend process ids travel as signed 32-bit values and must keep routing.
  for core in 0..router.core_cnt() {
    for seq in [0_u32, 1, u32::MAX / 4, u32::MAX] {
      let pid = router.pid_for(core, seq).expect("core inside the hub");
      assert!(pid > 0 && pid <= i32::MAX as u32, "{pid}");
      assert_eq!(router.owner_of(pid), core);
    }
  }
  let pid = router.pid_for(2, 0).expect("core inside the hub");
  assert_eq!(router.owner_of(pid), 2);

  let mut port_iter = port_li.into_iter();
  let p0 = port_iter.next();
  let _p1 = port_iter.next();
  let port2 = port_iter
    .next()
    .ok_or_else(|| io::Error::other("missing port 2"))?;

  let registry = CancelRegistry::new().expect("OS CSPRNG");
  let secret = [0x5A_u8; 16];
  let token = registry.register(pid, &secret);
  let stop = Shutdown::new();
  assert!(!stop.hit());

  let service = spawn_local(serve_cancel(port2, registry.clone(), stop.clone()));

  // A closed inbox rejects routing.
  drop(p0);
  assert!(!router.route(&req(
    router.pid_for(0, 0).expect("core inside the hub"),
    &secret
  )?));

  // Wrong secret is routed to port 2, rejected by registry, and leaves token un-aborted.
  assert!(router.route(&req(pid, &[0x11_u8; 16])?));
  yield_now().await;
  assert!(!token.is_aborted());

  // Matching secret aborts the token.
  assert!(router.route(&req(pid, &secret)?));

  timeout(Duration::from_secs(5), async {
    while !token.is_aborted() {
      yield_now().await;
    }
  })
  .await
  .map_err(|_| io::Error::other("cancel token was not aborted"))?;

  stop.trigger();
  assert!(stop.hit());
  stop.wait().await;
  service.await.map_err(|_| io::Error::other("join"))?;
  Ok(())
}

fn assert_send<T: Send>() {}

#[test]
fn cancel_hub_is_send_and_bounded() -> io::Result<()> {
  // The producer and consumer handles must be movable across cores without a
  // hand-written Send/Sync contract, and the queue must reject a flood instead of
  // growing until the process runs out of memory.
  assert_send::<CancelHub>();
  assert_send::<CancelPort>();

  let (hub, mut port_li) = CancelHub::new(1).expect("valid core count");
  let req = req(1, b"secret")?;
  let mut accepted = 0_usize;
  while hub.route(&req) {
    accepted += 1;
    assert!(
      accepted <= CANCEL_INBOX_CAP,
      "the cancel queue accepted {accepted} requests beyond its bound"
    );
  }
  assert_eq!(
    accepted, CANCEL_INBOX_CAP,
    "an undrained queue must fill to its configured bound"
  );

  // A dropped port closes the queue: later requests are rejected instead of
  // accumulating behind a core that will never read again.
  drop(port_li.pop());
  for _ in 0..1_000 {
    assert!(
      !hub.route(&req),
      "a closed cancel port must reject requests"
    );
  }
  Ok(())
}

#[test]
fn wrong_secret_does_not_cancel() -> io::Result<()> {
  let registry = CancelRegistry::new().expect("OS CSPRNG");
  let token = registry.register(7, &[0xDE, 0xAD, 0xBE, 0xEF]);

  let wrong = req(7, &[0xDE, 0xAD, 0xBE, 0xEE])?;
  assert!(!registry.cancel(&wrong));
  assert!(!token.is_aborted());

  // A different length is rejected even when the prefix matches.
  let short = req(7, &[0xDE, 0xAD, 0xBE, 0xEF, 0x00])?;
  assert!(!registry.cancel(&short));
  assert!(!token.is_aborted());

  let right = req(7, &[0xDE, 0xAD, 0xBE, 0xEF])?;
  assert!(registry.cancel(&right));
  assert!(token.is_aborted());
  Ok(())
}

#[test]
fn long_secret_is_verified_byte_by_byte() -> io::Result<()> {
  let registry = CancelRegistry::new().expect("OS CSPRNG");
  let mut secret = [0x11_u8; 64];
  secret[63] = 0x22;
  let token = registry.register(9, &secret);

  let mut wrong = secret;
  wrong[63] ^= 0x01;
  assert!(!registry.cancel(&req(9, &wrong)?));
  assert!(!token.is_aborted());

  assert!(registry.cancel(&req(9, &secret)?));
  assert!(token.is_aborted());
  Ok(())
}

#[test]
fn unknown_pid_is_ignored() -> io::Result<()> {
  let registry = CancelRegistry::new().expect("OS CSPRNG");
  let token = registry.register(3, &[1, 2, 3, 4]);
  assert!(!registry.cancel(&req(4, &[1, 2, 3, 4])?));
  assert!(!token.is_aborted());
  Ok(())
}

#[hio::test]
async fn shutdown_wait_wakes_without_a_timer_poll() -> io::Result<()> {
  let stop = Shutdown::new();
  assert!(!stop.hit());

  let waiter_stop = stop.clone();
  let waiter = spawn_local(async move {
    waiter_stop.wait().await;
  });

  yield_now().await;
  stop.trigger();
  assert!(stop.hit());

  timeout(Duration::from_secs(5), waiter)
    .await
    .map_err(|_| io::Error::other("shutdown waiter never woke"))?
    .map_err(|_| io::Error::other("join"))?;

  // A trigger that landed before `wait` still completes without a timer.
  timeout(Duration::from_secs(5), stop.wait())
    .await
    .map_err(|_| io::Error::other("already-triggered wait blocked"))?;
  Ok(())
}

#[test]
fn shutdown_arm_outside_runtime_reports_no_runtime() {
  let stop = Shutdown::new();
  assert!(matches!(arm_shutdown(&stop), Err(SignalError::NoRuntime)));
  assert!(!stop.hit());
}

#[test]
fn shutdown_reexports_hio_conn_latch() {
  let stop: hio_conn::Shutdown = Shutdown::new();
  stop.trigger();
  assert!(stop.hit());
}

#[hio::test]
async fn shutdown_arm_succeeds_inside_the_runtime() -> io::Result<()> {
  let stop = Shutdown::new();
  arm_shutdown(&stop).map_err(|err| io::Error::other(format!("arm failed: {err}")))?;
  assert!(!stop.hit());
  stop.trigger();
  assert!(stop.hit());
  Ok(())
}

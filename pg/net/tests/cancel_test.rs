//! Secret verification and cross-core routing of `CancelRequest`.

use std::{io, time::Duration};

use anydb_pg_net::{CancelHub, CancelRegistry, CancelReq, Shutdown, serve_cancel};
use hio::time::timeout;

/// Builds a request or maps an invalid secret to an IO error.
fn req(pid: u32, secret: &[u8]) -> io::Result<CancelReq> {
  CancelReq::new(pid, secret)
    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid cancel secret"))
}

#[hio::test]
async fn wrong_secret_does_not_cancel() -> io::Result<()> {
  let registry = CancelRegistry::new();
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

#[hio::test]
async fn long_secret_is_verified_byte_by_byte() -> io::Result<()> {
  let registry = CancelRegistry::new();
  let mut secret = [0x11u8; 64];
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

#[hio::test]
async fn hub_routes_and_service_cancels() -> io::Result<()> {
  let (hub, port_li) = CancelHub::new(1);
  let port = port_li
    .into_iter()
    .next()
    .ok_or_else(|| io::Error::other("missing cancel port"))?;
  let registry = CancelRegistry::new();
  let secret = [0x42u8; 8];
  let pid = hub.pid_for(0, 0);
  let token = registry.register(pid, &secret);

  let stop = Shutdown::new();
  let service_stop = stop.clone();
  let service_reg = registry.clone();
  let service = hio::spawn_local(async move {
    serve_cancel(port, service_reg, service_stop).await;
  });

  assert!(hub.route(&req(pid, &secret)?));
  timeout(Duration::from_secs(5), async {
    while !token.is_aborted() {
      hio::yield_now().await;
    }
  })
  .await
  .map_err(|_| io::Error::other("cancel request was not delivered"))?;

  stop.trigger();
  service.await.map_err(|_| io::Error::other("join"))?;
  Ok(())
}

#[hio::test]
async fn unknown_pid_is_ignored() -> io::Result<()> {
  let registry = CancelRegistry::new();
  let token = registry.register(3, &[1, 2, 3, 4]);
  assert!(!registry.cancel(&req(4, &[1, 2, 3, 4])?));
  assert!(!token.is_aborted());
  Ok(())
}

#[test]
fn derived_keys_verify_without_a_stored_secret() -> io::Result<()> {
  let core_key = [7_u8; anydb_pg_net::CANCEL_KEY_LEN];
  let registry = CancelRegistry::with_key(core_key);
  let (key, token) = registry.register_derived(5, 9, 3 << 16);
  let expected = anydb_pg_net::derive_cancel_secret(&core_key, 5, 9, 3 << 16);
  assert!(key.verify(&expected));

  let request = req(5, key.as_bytes())?;
  assert!(key.matches_secret(request.secret_slice()));
  assert!(registry.cancel(&request));
  assert!(token.is_aborted());

  // A different session epoch derives a different secret.
  let other = anydb_pg_net::derive_cancel_secret(&core_key, 5, 10, 3 << 16);
  assert!(!key.verify(&other));
  assert!(!key.matches_secret(other.as_bytes()));
  Ok(())
}

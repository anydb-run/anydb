//! Targeted integration tests for `IdleConnPool::new` and slot diagnostics.

use std::{io, net::Ipv4Addr};

use anydb_net::IdleSlotHandle;
use anydb_spi_net::{DehydratedOverlay, IdleSessionSpi, IdleTlsMode, NetResult};
use hio::{PlatDriver, current_net_core, tcp::TcpStream, yield_now};
use hio_conn::{
  IdleConnPool, IdleParkReq, IdleSession, ListenerCfg, NetListener, Result as HioResult,
};
use hio_sync::AbortSource;

struct StubSession {
  idle_timeout_ms: u64,
}

impl IdleSessionSpi for StubSession {
  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> NetResult<()> {
    Ok(())
  }
}

impl IdleSession for StubSession {
  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> HioResult<()> {
    Ok(())
  }
}

#[hio::test]
async fn gv1_08_idle_conn_pool_parks_and_tracks_live_slots() -> io::Result<()> {
  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    assert_eq!(transport.tls.mode(), IdleTlsMode::Plain);

    let mut pool = IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
    let slots = IdleSlotHandle::from_hio(pool.slot_handle());
    assert!(pool.is_empty());
    assert_eq!(pool.wheel_node_stat(), (0, 0));

    let abort = AbortSource::new();
    pool
      .park(
        77,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: StubSession {
            idle_timeout_ms: 5_000,
          },
          idle_timeout_ms: 5_000,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .map_err(io::Error::other)?;
    assert_eq!(pool.len(), 1);
    assert_eq!(slots.live_cnt(), 1);
    assert_eq!(pool.wheel_node_stat().0, 1);

    abort.abort();
    // Let the spawned local watcher deliver the external abort to the idle inbox.
    yield_now().await;
    yield_now().await;
    let sweep = pool.sweep();
    assert_eq!(sweep.resumed_li.len(), 1);
    assert_eq!(pool.len(), 0);
    assert_eq!(slots.live_cnt(), 0);
    assert_eq!(pool.wheel_node_stat().0, 0);
    Ok::<_, io::Error>(())
  };

  let client = async move {
    let stream = TcpStream::connect(current_net_core(), addr).await?;
    Ok::<_, io::Error>(stream)
  };

  let (srv_res, cli_res) = hio::join(server, client).await;
  let _client_stream = cli_res?;
  srv_res
}

#[hio::test]
async fn gv1_08_idle_conn_pool_new_accepts_zero_batch() -> io::Result<()> {
  let pool = IdleConnPool::<PlatDriver, StubSession>::new(current_net_core(), 0)
    .map_err(io::Error::other)?;
  assert!(pool.is_empty());
  assert_eq!(pool.wheel_node_stat(), (0, 0));
  Ok(())
}

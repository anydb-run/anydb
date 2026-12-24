//! Settled idle-park boundaries: dehydratable checks, retry budget and slot storage.

use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  time::{Duration, Instant},
};

use anydb_net::{Error, IdleConnPool, IdleParkReq, IdleTake, IdleTls, NetListener};
use anydb_spi_net::{DehydratedOverlay, IdleSessionSpi, NetResult};
use hio::{current_net_core, tcp::TcpStream};
use hio_buf::WriteRentExt;
use hio_conn::{IdleWake, IoStream, ListenerCfg};
use hio_exec::{sleep, timeout};
use hio_sync::AbortSource;
use hio_trait::AsyncReadManaged;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

struct MockSession {
  overlay: Option<DehydratedOverlay>,
  rehydrated: Option<DehydratedOverlay>,
}

impl MockSession {
  fn ready(overlay: Option<DehydratedOverlay>) -> Self {
    Self {
      overlay,
      rehydrated: None,
    }
  }
}

impl IdleSessionSpi for MockSession {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    self.overlay.take()
  }

  fn rehydrate_overlay(&mut self, payload: &[u8]) -> NetResult<()> {
    self.rehydrated = Some(DehydratedOverlay {
      payload: payload.to_vec().into_boxed_slice(),
    });
    Ok(())
  }
}

fn bind() -> io::Result<(NetListener, SocketAddr)> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  Ok((listener, addr))
}

#[hio::test]
async fn park_settled_parks_a_session_without_cold_overlay_on_the_first_probe() -> io::Result<()> {
  let (listener, addr) = bind()?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let IoStream::Tcp(io) = conn.io else {
      return Err(io::Error::other("expected plain TCP"));
    };
    // A clean session with no cold state still parks: a `None` overlay means
    // empty state, not a refusal, so the first probe must succeed.
    let mut pool = IdleConnPool::new(Duration::from_millis(50), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    let start = Instant::now();
    pool
      .park_settled(
        601,
        IdleParkReq {
          io,
          tls: IdleTls::Plain,
          abort: abort.token(),
          session: MockSession::ready(None),
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .await
      .map_err(io::Error::other)?;
    assert!(
      start.elapsed() < Duration::from_millis(5),
      "a clean session must park without entering the retry loop"
    );
    assert_eq!(pool.len(), 1);
    Ok(())
  };

  let client = async move {
    let _stream = TcpStream::connect(current_net_core(), addr).await?;
    sleep(Duration::from_millis(20)).await;
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn park_settled_reports_buffered_bytes_without_a_sleep_loop() -> io::Result<()> {
  let (listener, addr) = bind()?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let IoStream::Tcp(mut io) = conn.io else {
      return Err(io::Error::other("expected plain TCP"));
    };
    // Bytes parked in the receive window make the transport refuse to detach;
    // the settled park reports that at once instead of sleeping between probes.
    io.fill_buf().await.map_err(io::Error::other)?;
    assert!(io.has_buffered_read());
    let mut pool = IdleConnPool::new(Duration::from_millis(50), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    let start = Instant::now();
    let err = pool
      .park_settled(
        602,
        IdleParkReq {
          io,
          tls: IdleTls::Plain,
          abort: abort.token(),
          session: MockSession::ready(None),
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .await
      .err()
      .ok_or_else(|| io::Error::other("expected IdleWouldBlock"))?;
    assert!(matches!(err, Error::IdleWouldBlock));
    assert!(
      start.elapsed() < Duration::from_millis(5),
      "a settled park must not sleep between probes"
    );
    // No half-built slot and no lost metadata survive the rejected park.
    assert!(pool.is_empty());
    Ok(())
  };

  let client = async move {
    let mut stream = TcpStream::connect(current_net_core(), addr).await?;
    stream.write_all(b"x".to_vec()).await.0?;
    sleep(Duration::from_millis(20)).await;
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn park_settled_stores_slot_and_resumes_intact() -> io::Result<()> {
  let (listener, addr) = bind()?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let mut pool = IdleConnPool::new(Duration::from_millis(50), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    pool
      .park_settled(
        603,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession::ready(Some(payload(b"settled"))),
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .await
      .map_err(io::Error::other)?;
    assert_eq!(pool.len(), 1);

    let event = loop {
      match pool.next_event().await.map_err(io::Error::other)? {
        IdleWake::Ready(cnt) => {
          break pool
            .event_slice(cnt)
            .first()
            .copied()
            .ok_or_else(|| io::Error::other("missing ready event"))?;
        }
        IdleWake::Sweep => {}
      }
    };
    let outcome = pool.resume_event(event);
    assert!(outcome.err.is_none());
    let Some(IdleTake::Resumed(resumed)) = outcome.take else {
      return Err(io::Error::other("expected resumed connection"));
    };
    assert_eq!(resumed.id, 603);
    let restored = resumed
      .session
      .rehydrated
      .as_ref()
      .ok_or_else(|| io::Error::other("missing rehydrated overlay"))?;
    assert_eq!(restored.payload.as_ref(), b"settled");
    Ok(())
  };

  let client = async move {
    let mut stream = TcpStream::connect(current_net_core(), addr).await?;
    stream.write_all(b"ping".to_vec()).await.0?;
    sleep(Duration::from_millis(20)).await;
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

fn payload(bytes: &[u8]) -> DehydratedOverlay {
  DehydratedOverlay {
    payload: bytes.to_vec().into_boxed_slice(),
  }
}

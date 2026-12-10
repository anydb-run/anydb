//! Settled idle-park boundaries: dehydratable checks, retry budget and slot storage.

use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  time::{Duration, Instant},
};

use anydb_base::Error as BaseError;
use anydb_engine_spi::{DehydratedOverlay, IdleParkReq, IdleSessionSpi, IdleTls};
use anydb_net::{Error, IdleConnPool, IdleTake, IdleWake, IoStream, ListenerCfg, NetListener};
use hio::{
  buf::WriteRentExt,
  net::current_net_core,
  sync::AbortSource,
  tcp::TcpStream,
  time::{sleep, timeout},
};
use hio_trait::AsyncReadManaged;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

struct MockSession {
  can_dehydrate: bool,
  overlay: Option<DehydratedOverlay>,
  rehydrated: Option<DehydratedOverlay>,
}

impl MockSession {
  fn ready(can_dehydrate: bool, overlay: Option<DehydratedOverlay>) -> Self {
    Self {
      can_dehydrate,
      overlay,
      rehydrated: None,
    }
  }
}

impl IdleSessionSpi for MockSession {
  fn can_dehydrate(&self) -> bool {
    self.can_dehydrate
  }

  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    self.overlay.take()
  }

  fn rehydrate_overlay(&mut self, epoch: u64, payload: &[u8]) -> Result<(), BaseError> {
    self.rehydrated = Some(DehydratedOverlay {
      epoch,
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
async fn park_settled_rejects_non_dehydratable_before_any_retry() -> io::Result<()> {
  let (listener, addr) = bind()?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let IoStream::Tcp(mut io) = conn.io else {
      return Err(io::Error::other("expected plain TCP"));
    };
    // Park would report WouldBlock here, so the retry loop would sleep for the
    // whole budget; an early dehydration check must return before any of it.
    io.fill_buf().await.map_err(io::Error::other)?;
    assert!(io.has_buffered_read());
    let mut pool = IdleConnPool::new(Duration::from_millis(50), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    let start = Instant::now();
    let err = pool
      .park_settled(
        601,
        IdleParkReq {
          io,
          tls: IdleTls::Plain,
          abort: abort.token(),
          session: MockSession::ready(false, None),
          deep_delay_ms: 0,
        },
      )
      .await
      .err()
      .ok_or_else(|| io::Error::other("expected IdleWouldBlock"))?;
    assert!(matches!(err, Error::IdleWouldBlock));
    assert!(
      start.elapsed() < Duration::from_millis(5),
      "a non-dehydratable session must not enter the retry loop"
    );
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
async fn park_settled_retries_transient_would_block_then_reports_idle() -> io::Result<()> {
  let (listener, addr) = bind()?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let IoStream::Tcp(mut io) = conn.io else {
      return Err(io::Error::other("expected plain TCP"));
    };
    // Bytes parked in the receive window make every park attempt fail with a
    // transient WouldBlock, so the transport is retried until the budget ends.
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
          session: MockSession::ready(true, None),
          deep_delay_ms: 0,
        },
      )
      .await
      .err()
      .ok_or_else(|| io::Error::other("expected IdleWouldBlock"))?;
    assert!(matches!(err, Error::IdleWouldBlock));
    assert!(
      start.elapsed() >= Duration::from_millis(5),
      "the transient failure must consume the retry budget"
    );
    // No half-built slot and no lost metadata survive the failed attempts.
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
          session: MockSession::ready(true, Some(payload(5, b"settled"))),
          deep_delay_ms: 0,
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
    assert_eq!(restored.epoch, 5);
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

fn payload(epoch: u64, bytes: &[u8]) -> DehydratedOverlay {
  DehydratedOverlay {
    epoch,
    payload: bytes.to_vec().into_boxed_slice(),
  }
}

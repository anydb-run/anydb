//! Generic [`CoreServer`] acceptance, inline idle serving and resume.

use std::{cell::Cell, io, net::Ipv4Addr, rc::Rc, time::Duration};

use anydb_base::Error as BaseError;
use anydb_engine_spi::{
  DehydratedOverlay, HandshakeOutcome, IdleSessionSpi, InlineOutcome, ProtocolServerSpi, RunOutcome,
};
use anydb_net::{
  CoreCfg, CoreServer, IdleParkReq, IdleTls, ListenerCfg, NetListener, RawConn, ResumedConn,
  Shutdown,
};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  net::current_net_core,
  sync::AbortToken,
  tcp::TcpStream,
  time::{sleep, timeout},
};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

/// Parked protocol state of the mock.
struct MockIdle {
  /// Number of requests served by the owning connection.
  served: u32,
}

impl IdleSessionSpi for MockIdle {
  fn can_dehydrate(&self) -> bool {
    true
  }

  fn idle_deadline_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _overlay: DehydratedOverlay) -> Result<(), BaseError> {
    Ok(())
  }
}

/// Active connection of the mock.
struct MockConn {
  /// Plain transport.
  io: TcpStream,
  /// Bytes carried over from a failed inline attempt.
  prefix: Vec<u8>,
}

/// Mock protocol handler counting unpark resumes.
struct MockHandler {
  /// Number of [`ProtocolServerSpi::resume`] calls.
  resume_cnt: Rc<Cell<usize>>,
}

impl ProtocolServerSpi for MockHandler {
  type Conn = MockConn;
  type Idle = MockIdle;
  type CancelKeyMeta = ();

  async fn handshake(&mut self, raw: RawConn) -> Result<HandshakeOutcome<Self::Conn>, BaseError> {
    match raw {
      RawConn::Tcp(io, _peer) => Ok(HandshakeOutcome::Conn(MockConn {
        io,
        prefix: Vec::new(),
      })),
      RawConn::Uds(_) => Err(BaseError::Protocol("mock accepts TCP only")),
    }
  }

  async fn run_active(
    &mut self,
    mut conn: MockConn,
    abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> RunOutcome<Self::Idle> {
    let mut got = conn.prefix;
    while got.len() < 4 {
      let need = 4 - got.len();
      let (res, buf) = conn.io.read(vec![0_u8; need]).await;
      let Ok(cnt) = res else {
        return RunOutcome::Closed(0);
      };
      if cnt == 0 {
        return RunOutcome::Closed(0);
      }
      got.extend_from_slice(&buf[..cnt]);
    }
    if conn.io.write_all(got[..4].to_vec()).await.0.is_err() || conn.io.flush().await.is_err() {
      return RunOutcome::Closed(0);
    }
    RunOutcome::Idle(IdleParkReq {
      id: 0,
      io: conn.io,
      tls: IdleTls::Plain,
      abort,
      session: MockIdle { served: 1 },
      deep_at_ms: 0,
    })
  }

  async fn resume(&mut self, idle: ResumedConn<Self::Idle>) -> Result<Self::Conn, BaseError> {
    self.resume_cnt.set(self.resume_cnt.get() + 1);
    Ok(MockConn {
      io: idle.io,
      prefix: idle.rx_prefix,
    })
  }

  fn try_inline_idle(
    &mut self,
    slot: &mut Self::Idle,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    if rx_buf.first() == Some(&b'I') {
      slot.served += 1;
      tx_buf.extend_from_slice(b"inline");
      InlineOutcome::Handled { consumed: 1 }
    } else {
      InlineOutcome::Unpark
    }
  }
}

#[hio::test]
async fn core_server_parks_inlines_and_resumes() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let resume_cnt = Rc::new(Cell::new(0_usize));
  let handler = MockHandler {
    resume_cnt: Rc::clone(&resume_cnt),
  };
  let cfg = CoreCfg {
    idle_park_delay: Duration::ZERO,
    idle_sweep: Duration::from_millis(20),
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
  };
  let mut server =
    CoreServer::new(listener, handler, cfg, server_stop).map_err(io::Error::other)?;
  let stat = server.stat();
  let server_task = async move { server.run().await.map_err(io::Error::other) };
  let client_stop = stop.clone();
  let client = async move {
    let mut io = TcpStream::connect(current_net_core(), addr).await?;
    io.write_all(b"aaaa".to_vec()).await.0?;
    let (res, buf) = io.read(vec![0_u8; 4]).await;
    let cnt = res?;
    assert_eq!(&buf[..cnt], b"aaaa");

    let mut try_cnt = 0;
    while stat.idle() != 1 && try_cnt < 400 {
      sleep(Duration::from_millis(5)).await;
      try_cnt += 1;
    }
    assert_eq!(stat.idle(), 1, "the connection must park");

    // A short request is served in place while the connection stays parked.
    io.write_all(b"I".to_vec()).await.0?;
    let (res, buf) = io.read(vec![0_u8; 6]).await;
    let cnt = res?;
    assert_eq!(&buf[..cnt], b"inline");
    sleep(Duration::from_millis(20)).await;
    assert_eq!(resume_cnt.get(), 0, "inline serving must not unpark");
    assert_eq!(stat.idle(), 1, "the inline connection stays parked");

    // A non-inline request takes the full unpark path.
    io.write_all(b"bbbb".to_vec()).await.0?;
    let (res, buf) = io.read(vec![0_u8; 4]).await;
    let cnt = res?;
    assert_eq!(&buf[..cnt], b"bbbb");
    let mut try_cnt = 0;
    while resume_cnt.get() != 1 && try_cnt < 400 {
      sleep(Duration::from_millis(5)).await;
      try_cnt += 1;
    }
    assert_eq!(
      resume_cnt.get(),
      1,
      "the request must resume the connection"
    );
    client_stop.trigger();
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server_task, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

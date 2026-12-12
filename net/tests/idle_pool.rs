//! Generic three-tier idle connection pool tests (`Tier 0 -> Tier 1 -> Tier 2A`).

use core::mem::size_of;
use std::{io, net::Ipv4Addr, rc::Rc, time::Duration};

use anydb_base::Error as BaseError;
use anydb_engine_spi::{DehydratedOverlay, IdleParkReq, IdleSessionSpi, IdleTlsMode};
use anydb_net::{
  Error, IdleConnPool, IdleSlot, IdleTake, IdleWake, ListenerCfg, NetConn, NetListener,
};
use hio::{
  current_net_core,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt, page_byte},
  net::{AsyncReadable},
  sync::AbortSource,
  tcp::TcpStream,
  time::{sleep, timeout},
};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

struct MockSession {
  can_dehydrate: bool,
  idle_timeout_ms: u64,
  overlay: Option<DehydratedOverlay>,
  rehydrated: Option<DehydratedOverlay>,
}

impl MockSession {
  fn with_overlay(idle_timeout_ms: u64, epoch: u64, payload: Vec<u8>) -> Self {
    Self {
      can_dehydrate: true,
      idle_timeout_ms,
      overlay: Some(DehydratedOverlay {
        epoch,
        payload: payload.into_boxed_slice(),
      }),
      rehydrated: None,
    }
  }
}

impl IdleSessionSpi for MockSession {
  fn can_dehydrate(&self) -> bool {
    self.can_dehydrate
  }

  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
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

#[test]
fn idle_slot_size_stays_within_limit() {
  // Tier-2A block index, offset and length are stored inline, so a parked slot
  // owns no overlay wrapper allocation and still fits the tuned ceiling.
  let size = size_of::<IdleSlot<()>>();
  assert!(size <= 104, "idle slot grew to {size} bytes");
}

#[hio::test]
async fn tier0_to_tier1_park_and_resume() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let pool_buf = Rc::clone(&conn.pool);
    let peer = conn.peer;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    assert_eq!(transport.tls.mode(), IdleTlsMode::Plain);

    let mut idle_pool =
      IdleConnPool::new(Duration::from_millis(50), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    idle_pool
      .park(
        101,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession::with_overlay(0, 7, b"guc=1;prep=2".to_vec()),
          deep_delay_ms: 0,
        },
      )
      .map_err(io::Error::other)?;
    assert_eq!(idle_pool.len(), 1);

    let event = loop {
      match idle_pool.next_event().await.map_err(io::Error::other)? {
        IdleWake::Ready(cnt) => {
          break idle_pool
            .event_slice(cnt)
            .first()
            .copied()
            .ok_or_else(|| io::Error::other("missing ready event"))?;
        }
        IdleWake::Sweep => {}
      }
    };

    let outcome = idle_pool.resume_event(event);
    assert!(outcome.err.is_none());
    let Some(IdleTake::Resumed(resumed)) = outcome.take else {
      return Err(io::Error::other("expected resumed connection"));
    };
    assert_eq!(resumed.id, 101);
    let restored = resumed
      .session
      .rehydrated
      .as_ref()
      .ok_or_else(|| io::Error::other("missing rehydrated overlay"))?;
    assert_eq!(restored.epoch, 7);
    assert_eq!(restored.payload.as_ref(), b"guc=1;prep=2");

    let mut conn = NetConn::from_idle_transport(
      peer,
      anydb_net::IdleTransport {
        io: resumed.io,
        tls: resumed.tls,
        pool: pool_buf,
      },
    );
    let (res, buf) = conn.io.read(vec![0u8; 4]).await;
    let n = res?;
    conn.io.write_all(buf[..n].to_vec()).await.0?;
    conn.io.flush().await?;
    Ok(())
  };

  let client = async move {
    let mut stream = TcpStream::connect(current_net_core(), addr).await?;
    stream.write_all(b"ping".to_vec()).await.0?;
    let (res, buf) = stream.read(vec![0u8; 4]).await;
    let n = res?;
    assert_eq!(&buf[..n], b"ping");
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
async fn park_shrinks_hot_overlay_and_deep_sleep_uses_one_page() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let mut idle_pool =
      IdleConnPool::new(Duration::from_millis(50), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    // A protocol encoder may reserve a large scratch block for a tiny payload.
    let mut payload = Vec::with_capacity(64 * 1024);
    payload.extend_from_slice(b"tiny");
    idle_pool
      .park(
        303,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession::with_overlay(60_000, 3, payload),
          deep_delay_ms: 1,
        },
      )
      .map_err(io::Error::other)?;
    assert_eq!(
      idle_pool.overlay_byte(),
      4,
      "tier 1 must retain only the encoded bytes"
    );

    // The 1 ms deep deadline can land on the current timer tick, so sweep
    // until the overlay really moves instead of trusting one short sleep.
    for _ in 0..2_000 {
      if idle_pool.overlay_byte() == page_byte() {
        break;
      }
      sleep(Duration::from_millis(1)).await;
      let sweep = idle_pool.sweep();
      assert!(sweep.first_err.is_none());
      assert!(sweep.resumed_li.is_empty());
    }
    assert_eq!(
      idle_pool.overlay_byte(),
      page_byte(),
      "tier 2A must retain one payload page"
    );
    assert_eq!(idle_pool.len(), 1);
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
async fn tier1_to_tier2a_deep_sleep_and_resume() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let big_payload = vec![0xAB_u8; 8192];
  let expected_payload = big_payload.clone();

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let mut idle_pool =
      IdleConnPool::new(Duration::from_millis(50), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    idle_pool
      .park(
        202,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession::with_overlay(60_000, 42, big_payload),
          deep_delay_ms: 20,
        },
      )
      .map_err(io::Error::other)?;

    sleep(Duration::from_millis(30)).await;
    let sweep = idle_pool.sweep();
    assert!(sweep.first_err.is_none());
    assert!(sweep.resumed_li.is_empty());
    assert_eq!(idle_pool.len(), 1);

    let event = loop {
      match idle_pool.next_event().await.map_err(io::Error::other)? {
        IdleWake::Ready(cnt) => {
          break idle_pool
            .event_slice(cnt)
            .first()
            .copied()
            .ok_or_else(|| io::Error::other("missing ready event"))?;
        }
        IdleWake::Sweep => {}
      }
    };

    let outcome = idle_pool.resume_event(event);
    assert!(outcome.err.is_none());
    let Some(IdleTake::Resumed(resumed)) = outcome.take else {
      return Err(io::Error::other("expected resumed connection"));
    };
    let restored = resumed
      .session
      .rehydrated
      .as_ref()
      .ok_or_else(|| io::Error::other("missing rehydrated deep overlay"))?;
    assert_eq!(restored.epoch, 42);
    assert_eq!(restored.payload.as_ref(), expected_payload);
    Ok(())
  };

  let client = async move {
    let mut stream = TcpStream::connect(current_net_core(), addr).await?;
    stream.write_all(b"wake".to_vec()).await.0?;
    sleep(Duration::from_millis(200)).await;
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
async fn sweep_expires_deadline_and_aborted_slot() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let mut idle_pool =
      IdleConnPool::new(Duration::from_millis(50), 16).map_err(io::Error::other)?;

    let c1 = listener.accept_plain().await.map_err(io::Error::other)?;
    let t1 = c1.into_idle_transport().map_err(io::Error::other)?;
    let abort1 = AbortSource::new();
    idle_pool
      .park(
        1,
        IdleParkReq {
          io: t1.io,
          tls: t1.tls,
          abort: abort1.token(),
          session: MockSession::with_overlay(50, 1, b"exp".to_vec()),
          deep_delay_ms: 0,
        },
      )
      .map_err(io::Error::other)?;

    let c2 = listener.accept_plain().await.map_err(io::Error::other)?;
    let t2 = c2.into_idle_transport().map_err(io::Error::other)?;
    let abort2 = AbortSource::new();
    idle_pool
      .park(
        2,
        IdleParkReq {
          io: t2.io,
          tls: t2.tls,
          abort: abort2.token(),
          session: MockSession::with_overlay(0, 2, b"abt".to_vec()),
          deep_delay_ms: 0,
        },
      )
      .map_err(io::Error::other)?;

    abort2.abort();
    sleep(Duration::from_millis(60)).await;
    let sweep = idle_pool.sweep();
    assert!(sweep.first_err.is_none());
    assert!(sweep.lost_id_li.is_empty());
    assert_eq!(sweep.resumed_li.len(), 1, "the aborted slot resumes");
    assert_eq!(sweep.resumed_li[0].id, 2);
    assert_eq!(
      sweep.expired_li.len(),
      1,
      "the deadline-expired slot never resumes"
    );
    assert_eq!(sweep.expired_li[0].id, 1);
    assert!(idle_pool.is_empty());
    Ok(())
  };

  let client = async move {
    let _s1 = TcpStream::connect(current_net_core(), addr).await?;
    let _s2 = TcpStream::connect(current_net_core(), addr).await?;
    sleep(Duration::from_millis(50)).await;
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
async fn peer_hangup_reports_closed() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let mut idle_pool =
      IdleConnPool::new(Duration::from_millis(50), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    idle_pool
      .park(
        77,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession {
            can_dehydrate: true,
            idle_timeout_ms: 0,
            overlay: None,
            rehydrated: None,
          },
          deep_delay_ms: 0,
        },
      )
      .map_err(io::Error::other)?;

    let event = loop {
      match idle_pool.next_event().await.map_err(io::Error::other)? {
        IdleWake::Ready(cnt) => {
          break idle_pool
            .event_slice(cnt)
            .first()
            .copied()
            .ok_or_else(|| io::Error::other("missing hup event"))?;
        }
        IdleWake::Sweep => {}
      }
    };
    let outcome = idle_pool.resume_event(event);
    assert!(matches!(outcome.take, Some(IdleTake::Closed(77))));
    assert!(idle_pool.is_empty());
    Ok(())
  };

  let client = async move {
    let stream = TcpStream::connect(current_net_core(), addr).await?;
    drop(stream);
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
async fn rejects_non_dehydratable_session() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let mut idle_pool =
      IdleConnPool::new(Duration::from_millis(50), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    let err = idle_pool
      .park(
        99,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession {
            can_dehydrate: false,
            idle_timeout_ms: 0,
            overlay: None,
            rehydrated: None,
          },
          deep_delay_ms: 0,
        },
      )
      .err()
      .ok_or_else(|| io::Error::other("expected IdleWouldBlock"))?;
    assert!(matches!(err, Error::IdleWouldBlock));
    assert!(idle_pool.is_empty());
    Ok(())
  };

  let client = async move {
    let _stream = TcpStream::connect(current_net_core(), addr).await?;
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
async fn batch_260_loopback_park_sweep_and_reclaim() -> io::Result<()> {
  const CNT: usize = 260;
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let mut idle_pool =
      IdleConnPool::new(Duration::from_millis(50), 64).map_err(io::Error::other)?;
    // Expiry is driven by the abort sources instead of a short idle timeout:
    // accepting a loopback batch can take longer than the timeout while the
    // executor is loaded, which would expire the earliest slots before the
    // first sweep and make the batch assertion depend on wall-clock speed.
    let mut abort_li = Vec::with_capacity(CNT);
    for idx in 0..CNT {
      let conn = listener.accept_plain().await.map_err(io::Error::other)?;
      let transport = conn.into_idle_transport().map_err(io::Error::other)?;
      let abort = AbortSource::new();
      // The second half must stay hot for the whole test window, so its deep
      // delay exceeds the enclosing timeout.
      let deep_delay_ms = if idx < CNT / 2 { 10 } else { 60_000 };
      idle_pool
        .park(
          idx as u64 + 1,
          IdleParkReq {
            io: transport.io,
            tls: transport.tls,
            abort: abort.token(),
            session: MockSession::with_overlay(0, idx as u64, vec![idx as u8; 64]),
            deep_delay_ms,
          },
        )
        .map_err(io::Error::other)?;
      abort_li.push(abort);
    }
    assert_eq!(idle_pool.len(), CNT);

    sleep(Duration::from_millis(20)).await;
    let deep_sweep = idle_pool.sweep();
    assert!(deep_sweep.first_err.is_none());
    assert!(deep_sweep.resumed_li.is_empty());
    assert!(deep_sweep.lost_id_li.is_empty());
    assert_eq!(idle_pool.len(), CNT);
    // The short-delay half has drained into shared Tier 2A pages while the
    // long-delay half still retains its hot overlay.
    assert_eq!(
      idle_pool.overlay_byte(),
      CNT / 2 * page_byte() + (CNT - CNT / 2) * 64
    );

    for abort in &abort_li {
      abort.abort();
    }
    let drained = idle_pool.sweep();
    assert!(drained.first_err.is_none());
    assert!(drained.lost_id_li.is_empty());
    assert_eq!(drained.resumed_li.len(), CNT);
    assert!(idle_pool.is_empty());
    let _freed = idle_pool.reclaim_idle();
    Ok(())
  };

  let client = async move {
    let mut conn_li = Vec::with_capacity(CNT);
    for _ in 0..CNT {
      conn_li.push(TcpStream::connect(current_net_core(), addr).await?);
    }
    sleep(Duration::from_millis(50)).await;
    drop(conn_li);
    Ok(())
  };

  timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn inline_try_recv_send_rearm_serves_without_unpark() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let mut idle_pool =
      IdleConnPool::new(Duration::from_millis(50), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    let key = idle_pool
      .park_keyed(
        7,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession::with_overlay(0, 1, b"inline".to_vec()),
          deep_delay_ms: 0,
        },
      )
      .map_err(io::Error::other)?;

    let mut buf = [0_u8; 8];
    let mut try_cnt = 0;
    let cnt = loop {
      match idle_pool.try_recv(key, &mut buf) {
        Ok(cnt) if cnt > 0 => break cnt,
        Ok(_) | Err(_) if try_cnt < 500 => {
          try_cnt += 1;
          sleep(Duration::from_millis(1)).await;
        }
        Ok(_) => return Err(io::Error::other("inline receive stayed empty")),
        Err(err) => return Err(io::Error::other(err)),
      }
    };
    assert_eq!(&buf[..cnt], b"ping");
    let sent = idle_pool.try_send(key, b"pong").map_err(io::Error::other)?;
    assert_eq!(sent, 4);
    idle_pool.rearm(key).map_err(io::Error::other)?;
    // The connection was served in place and is still parked, not unparked.
    assert_eq!(idle_pool.len(), 1);
    assert!(!idle_pool.reclaim_tick());
    Ok(())
  };

  let client = async move {
    let mut stream = TcpStream::connect(current_net_core(), addr).await?;
    stream.write_all(b"ping".to_vec()).await.0?;
    let (res, buf) = stream.read(vec![0u8; 4]).await;
    let cnt = res?;
    assert_eq!(&buf[..cnt], b"pong");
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
async fn reclaim_tick_fires_and_is_consumed() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let mut idle_pool: IdleConnPool<MockSession> =
      IdleConnPool::new(Duration::from_millis(50), 16).map_err(io::Error::other)?;
    // An empty pool arms no 1 Hz hook, so a clean idle core never wakes.
    assert!(!idle_pool.reclaim_tick());
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let abort = AbortSource::new();
    idle_pool
      .park(
        1,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession::with_overlay(0, 1, b"tick".to_vec()),
          deep_delay_ms: 0,
        },
      )
      .map_err(io::Error::other)?;
    sleep(Duration::from_millis(1_100)).await;
    assert!(idle_pool.reclaim_tick(), "the armed 1 Hz hook must fire");
    assert!(!idle_pool.reclaim_tick());
    Ok(())
  };
  let client = async move {
    let stream = TcpStream::connect(current_net_core(), addr).await?;
    sleep(Duration::from_millis(1_300)).await;
    drop(stream);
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
async fn park_settled_survives_a_cancelled_readiness_wait() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    // The session grace period arms a readiness wait and drops it when no
    // request arrives. The cancelled driver request still references the
    // descriptor for a moment, which the settled park must tolerate.
    let _ = timeout(Duration::from_millis(1), conn.io.readable()).await;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let mut idle_pool =
      IdleConnPool::new(Duration::from_millis(50), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    idle_pool
      .park_settled(
        404,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession::with_overlay(0, 9, b"settled".to_vec()),
          deep_delay_ms: 0,
        },
      )
      .await
      .map_err(io::Error::other)?;
    assert_eq!(idle_pool.len(), 1);
    Ok(())
  };
  let client = async move {
    let stream = TcpStream::connect(current_net_core(), addr).await?;
    sleep(Duration::from_millis(20)).await;
    drop(stream);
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
async fn next_event_returns_sweep_when_pool_is_quiet() -> io::Result<()> {
  let mut pool: IdleConnPool<MockSession> =
    IdleConnPool::new(Duration::from_millis(20), 16).map_err(io::Error::other)?;
  let wake = timeout(Duration::from_secs(2), pool.next_event())
    .await
    .map_err(|_| io::Error::other("a quiet pool never reached its sweep deadline"))?
    .map_err(io::Error::other)?;
  assert!(
    matches!(wake, IdleWake::Sweep),
    "a quiet pool must wake on the coarse sweep timer"
  );
  Ok(())
}

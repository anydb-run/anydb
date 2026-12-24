//! Generic three-tier idle connection pool tests (`Tier 0 -> Tier 1 -> Tier 2A`).

use core::mem::size_of;
use std::{io, net::Ipv4Addr, rc::Rc, time::Duration};

use anydb_net::{IdleConnPool, IdleParkReq, IdleSlotHandle, IdleTake, NetConn, NetListener};
use anydb_spi_net::{DehydratedOverlay, IdleSessionSpi, IdleSlotMeta, IdleTlsMode, NetResult};
use hio::{current_net_core, net::AsyncReadable, tcp::TcpStream};
use hio_buf::{WriteRentExt, page_byte};
use hio_conn::{IDLE_SLOT_META_BYTE, IdleSlot, IdleWake, ListenerCfg};
use hio_exec::{sleep, timeout};
use hio_sync::AbortSource;
use hio_trait::{AsyncReadRent, AsyncWriteRent};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

struct MockSession {
  idle_timeout_ms: u64,
  overlay: Option<DehydratedOverlay>,
  rehydrated: Option<DehydratedOverlay>,
}

impl MockSession {
  fn with_overlay(idle_timeout_ms: u64, payload: Vec<u8>) -> Self {
    Self {
      idle_timeout_ms,
      overlay: Some(DehydratedOverlay {
        payload: payload.into_boxed_slice(),
      }),
      rehydrated: None,
    }
  }
}

impl IdleSessionSpi for MockSession {
  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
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

#[test]
fn idle_slot_size_stays_within_limit() {
  // Tier-2A block index, offset and length are stored inline, so a parked slot
  // owns no overlay wrapper allocation and still fits the tuned ceiling.
  let size = size_of::<IdleSlot<()>>();
  assert!(size <= 104, "idle slot grew to {size} bytes");
  const { assert!(IDLE_SLOT_META_BYTE <= 112, "metadata ceiling exceeded") };
  assert_eq!(IDLE_SLOT_META_BYTE, size);
}

#[test]
fn million_parked_slots_anchor_the_page_table() {
  // One million parked slots are held in the paged table without a second
  // per-connection heap object; the fixed metadata ceiling bounds the payload.
  const CNT: usize = 1_000_000;
  let handle: IdleSlotHandle<MockSession> = IdleSlotHandle::new_test();
  let abort = AbortSource::new();
  let token = abort.token();
  for idx in 0..CNT {
    handle.test_insert(
      idx as u64 + 1,
      MockSession {
        idle_timeout_ms: 0,
        overlay: None,
        rehydrated: None,
      },
      token.clone(),
    );
  }
  assert_eq!(handle.live_cnt(), CNT);
  assert_eq!(handle.page_cnt(), CNT.div_ceil(64));
  const {
    assert!(
      IDLE_SLOT_META_BYTE.saturating_mul(1_000_000) <= 112_000_000,
      "one million slot metadata rows must stay below 112 MiB"
    )
  };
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
          session: MockSession::with_overlay(0, b"guc=1;prep=2".to_vec()),
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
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
          session: MockSession::with_overlay(60_000, payload),
          idle_timeout_ms: 0,
          deep_delay_ms: 1,
          tenant_id: None,
          deadline_ms: None,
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
          session: MockSession::with_overlay(60_000, big_payload),
          idle_timeout_ms: 0,
          deep_delay_ms: 20,
          tenant_id: None,
          deadline_ms: None,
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
          session: MockSession::with_overlay(50, b"exp".to_vec()),
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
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
          session: MockSession::with_overlay(0, b"abt".to_vec()),
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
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
            idle_timeout_ms: 0,
            overlay: None,
            rehydrated: None,
          },
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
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
async fn parks_clean_session_without_cold_overlay() -> io::Result<()> {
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
        99,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession {
            idle_timeout_ms: 0,
            overlay: None,
            rehydrated: None,
          },
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .map_err(io::Error::other)?;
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
            session: MockSession::with_overlay(0, vec![idx as u8; 64]),
            idle_timeout_ms: 0,
            deep_delay_ms,
            tenant_id: None,
            deadline_ms: None,
          },
        )
        .map_err(io::Error::other)?;
      abort_li.push(abort);
    }
    assert_eq!(idle_pool.len(), CNT);
    assert_eq!(idle_pool.slot_page_cnt(), CNT.div_ceil(64));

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
          session: MockSession::with_overlay(0, b"inline".to_vec()),
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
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
          session: MockSession::with_overlay(0, b"settled".to_vec()),
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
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
async fn next_event_never_reports_a_sweep_for_an_empty_pool() -> io::Result<()> {
  let mut pool: IdleConnPool<MockSession> =
    IdleConnPool::new(Duration::from_millis(20), 16).map_err(io::Error::other)?;
  // An empty pool owns no parked socket and no wheel deadline, so it parks on
  // readiness instead of spinning a periodic sweep that would scan nothing.
  // The 20 ms coarse interval would have fired repeatedly in this window.
  let wake = timeout(Duration::from_millis(80), pool.next_event()).await;
  assert!(
    wake.is_err(),
    "an empty pool must not reach a sweep deadline"
  );
  Ok(())
}

struct PidSession {
  pid: u32,
  secret: [u8; 4],
}

impl IdleSessionSpi for PidSession {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> NetResult<()> {
    Ok(())
  }

  fn idle_meta(&self) -> Option<IdleSlotMeta> {
    Some(IdleSlotMeta {
      pid: self.pid,
      deadline_ms: Default::default(),
    })
  }

  fn verify_cancel(&self, secret: &[u8]) -> bool {
    secret == self.secret
  }
}

#[test]
fn pid_index_scales_to_50k_slots_without_rebuild_or_fallback() {
  let slots: IdleSlotHandle<PidSession> = IdleSlotHandle::new_test();
  let abort = AbortSource::new();
  for pid in 1..=50_000_u32 {
    slots.test_insert(
      u64::from(pid),
      PidSession {
        pid,
        secret: pid.to_le_bytes(),
      },
      abort.token(),
    );
  }
  assert_eq!(slots.live_cnt(), 50_000);

  for i in 0..1_000_u32 {
    let pid = 50_001 + i;
    slots.test_insert(
      u64::from(pid),
      PidSession {
        pid,
        secret: pid.to_le_bytes(),
      },
      abort.token(),
    );
    assert!(slots.contains_pid(pid));
    assert!(slots.verify_cancel(pid, &pid.to_le_bytes()));
    assert!(!slots.verify_cancel(pid, &[0, 0, 0, 0]));
    // Re-parking same pid replaces mapping without stale key removal dropping the new slot.
    let new_secret = (pid ^ 0xFFFF).to_le_bytes();
    slots.test_insert(
      u64::from(pid) + 100_000,
      PidSession {
        pid,
        secret: new_secret,
      },
      abort.token(),
    );
    assert!(slots.verify_cancel(pid, &new_secret));
    assert!(slots.abort_pid(pid));
    assert!(slots.test_is_aborted(pid));
    assert!(slots.test_remove_pid(pid));
  }
  // Old slot copy for replaced pid remains in slab only until evicted, while pid index is cleared.
  assert!(!slots.contains_pid(50_001));
  assert!(!slots.abort_pid(u32::MAX));
}

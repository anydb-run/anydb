//! Generic three-tier idle connection pool tests (`Tier 0 -> Tier 1 -> Tier 2A`).

use core::mem::size_of;
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use hio::{PlatDriver, current_net_core, net::AsyncReadable, tcp::TcpStream};
use hio_buf::{WriteRentExt, page_byte};
use hio_conn::{
  DehydratedOverlay, IDLE_SLOT_META_BYTE, IdleConnPool, IdleParkReq, IdleSession, IdleSlot,
  IdleTake, IdleTlsMode, IdleTransport, IdleWake, ListenerCfg, NetConn, NetListener,
  Result as HioResult,
};
use hio_exec::{sleep, timeout};
use hio_slab::{PAGE_SLOT_CNT, PagedGenSlab, SlabKey};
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
  fn plain(idle_timeout_ms: u64) -> Self {
    Self {
      idle_timeout_ms,
      overlay: None,
      rehydrated: None,
    }
  }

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

async fn bind_loopback() -> io::Result<(NetListener<PlatDriver>, SocketAddr)> {
  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  Ok((listener, addr))
}

impl IdleSession for MockSession {
  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    self.overlay.take()
  }

  fn rehydrate_overlay(&mut self, payload: &[u8]) -> HioResult<()> {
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
  let mut slab: PagedGenSlab<[u8; IDLE_SLOT_META_BYTE]> = PagedGenSlab::new();
  let mut keys: Vec<SlabKey> = Vec::with_capacity(CNT);
  for idx in 0..CNT {
    keys.push(slab.insert([idx as u8; IDLE_SLOT_META_BYTE]));
  }
  let full_pages = CNT.div_ceil(PAGE_SLOT_CNT);
  assert_eq!(
    (slab.len(), PAGE_SLOT_CNT, slab.page_cnt()),
    (CNT, 64, full_pages)
  );
  assert!(!slab.has_reclaimable());
  const {
    assert!(
      IDLE_SLOT_META_BYTE.saturating_mul(1_000_000) <= 112_000_000,
      "one million slot metadata rows must stay below 112 MiB"
    )
  };
  for pos in [0, CNT / 2, CNT - 1] {
    assert_eq!(slab.get(keys[pos]).map(|row| row[0]), Some(pos as u8));
  }

  let start = Instant::now();
  let mut now_ns = 0_u64;
  for _ in 0..1_000 {
    now_ns = now_ns.saturating_add(1_000_000_000);
    assert_eq!(slab.reclaim_idle(now_ns), 0);
    assert!(!slab.has_reclaimable());
  }
  assert!(
    start.elapsed() < Duration::from_secs(1),
    "1000 steady reclaim passes over 1M slots took {:?}",
    start.elapsed()
  );

  for pos in [0, CNT / 2, CNT - 1] {
    assert!(slab.remove(keys[pos]).is_some() && slab.get(keys[pos]).is_none());
  }
  assert_eq!(slab.len(), CNT - 3);
  for key in keys {
    let _ = slab.remove(key);
  }
  assert!(slab.is_empty() && slab.has_reclaimable());
  let mut freed_pages = 0_usize;
  for _ in 0..64 {
    now_ns = now_ns.saturating_add(1_000_000_000);
    freed_pages += slab.reclaim_idle(now_ns);
    if !slab.has_reclaimable() {
      break;
    }
  }
  assert_eq!(
    (freed_pages, slab.page_cnt(), slab.has_reclaimable()),
    (full_pages, 0, false)
  );
}

#[hio::test]
async fn tier0_to_tier1_park_and_resume() -> io::Result<()> {
  let (listener, addr) = bind_loopback().await?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let pool_buf = Rc::clone(&conn.pool);
    let peer = conn.peer;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    assert_eq!(transport.tls.mode(), IdleTlsMode::Plain);

    let mut idle_pool = IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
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
      IdleTransport {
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
  let (listener, addr) = bind_loopback().await?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let mut idle_pool = IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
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
      assert_eq!(sweep.resumed_li.len(), 0);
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
  let (listener, addr) = bind_loopback().await?;
  let big_payload = vec![0xAB_u8; 8192];
  let expected_payload = big_payload.clone();

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let mut idle_pool = IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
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
  let (listener, addr) = bind_loopback().await?;

  let server = async move {
    let mut idle_pool = IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;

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
    idle_pool
      .park(
        2,
        IdleParkReq {
          io: t2.io,
          tls: t2.tls,
          abort: AbortSource::new().token(),
          session: MockSession::with_overlay(0, b"abt".to_vec()),
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .map_err(io::Error::other)?;

    let aborted = idle_pool
      .slot_handle()
      .abort_where(|s| s.session.idle_timeout_ms == 0);
    assert_eq!(aborted, 1);
    sleep(Duration::from_millis(60)).await;
    let sweep = idle_pool.sweep();
    assert!(sweep.first_err.is_none() && sweep.lost_id_li.is_empty());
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
  let (listener, addr) = bind_loopback().await?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let mut idle_pool = IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    idle_pool
      .park(
        77,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession::plain(0),
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .map_err(io::Error::other)?;

    let event = loop {
      if let IdleWake::Ready(cnt) = idle_pool.next_event().await.map_err(io::Error::other)? {
        break idle_pool
          .event_slice(cnt)
          .first()
          .copied()
          .ok_or_else(|| io::Error::other("missing hup event"))?;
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
  let (listener, addr) = bind_loopback().await?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let mut idle_pool = IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();
    idle_pool
      .park(
        99,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession::plain(0),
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
async fn inline_try_recv_send_rearm_serves_without_unpark() -> io::Result<()> {
  let (listener, addr) = bind_loopback().await?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let mut idle_pool = IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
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
  let (listener, addr) = bind_loopback().await?;

  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    // The session grace period arms a readiness wait and drops it when no
    // request arrives. The cancelled driver request still references the
    // descriptor for a moment, which the settled park must tolerate.
    let _ = timeout(Duration::from_millis(1), conn.io.readable()).await;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let mut idle_pool = IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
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
async fn sweep_and_reclaim_tick_stay_o1_without_periodic_full_scan() -> io::Result<()> {
  const STEADY_CNT: usize = 64;
  let (listener, addr) = bind_loopback().await?;

  let server = async move {
    let mut pool: IdleConnPool<PlatDriver, MockSession> =
      IdleConnPool::new(current_net_core(), 64).map_err(io::Error::other)?;
    assert!(!pool.reclaim_pending() && !pool.reclaim_tick());
    assert_eq!(pool.wheel_node_stat(), (0, 0));

    let abort = AbortSource::new();
    for idx in 1..=(STEADY_CNT + 1) {
      let conn = listener.accept_plain().await.map_err(io::Error::other)?;
      let t = conn.into_idle_transport().map_err(io::Error::other)?;
      let session = MockSession::plain(if idx > STEADY_CNT { 250 } else { 0 });
      pool
        .park(
          idx as u64,
          IdleParkReq {
            io: t.io,
            tls: t.tls,
            abort: abort.token(),
            session,
            idle_timeout_ms: 0,
            deep_delay_ms: 0,
            tenant_id: None,
            deadline_ms: None,
          },
        )
        .map_err(io::Error::other)?;
    }
    assert_eq!(
      (pool.len(), pool.slot_page_cnt(), pool.wheel_node_stat().0),
      (STEADY_CNT + 1, 2, 1)
    );

    let start = Instant::now();
    for _ in 0..1_000 {
      let sweep = pool.sweep();
      assert!(
        sweep.first_err.is_none() && sweep.resumed_li.is_empty() && sweep.expired_li.is_empty()
      );
      assert!(sweep.lost_id_li.is_empty() && !pool.reclaim_tick());
    }
    assert!(
      start.elapsed() < Duration::from_secs(1),
      "1000 steady sweeps took {:?}",
      start.elapsed()
    );
    assert_eq!(pool.len(), STEADY_CNT + 1);
    assert!(!pool.reclaim_pending());

    sleep(Duration::from_millis(280)).await;
    let expired = pool.sweep();
    assert!(expired.first_err.is_none() && expired.resumed_li.is_empty());
    assert_eq!(expired.expired_li.len(), 1);
    assert_eq!(expired.expired_li[0].id, STEADY_CNT as u64 + 1);
    assert_eq!((pool.wheel_node_stat(), pool.len()), ((0, 0), STEADY_CNT));

    assert_eq!(pool.slot_handle().abort_all(), STEADY_CNT);
    let drained = pool.sweep();
    assert!(drained.first_err.is_none() && drained.resumed_li.len() == STEADY_CNT);
    assert!(pool.is_empty() && pool.reclaim_pending());
    for _ in 0..64 {
      let _ = pool.reclaim_idle();
      if !pool.reclaim_pending() {
        break;
      }
    }
    assert!(!pool.reclaim_pending() && !pool.reclaim_tick());
    assert_eq!(pool.slot_page_cnt(), 0);
    Ok(())
  };

  let client = async move {
    let mut conn_li = Vec::with_capacity(STEADY_CNT + 1);
    for _ in 0..=STEADY_CNT {
      conn_li.push(TcpStream::connect(current_net_core(), addr).await?);
    }
    sleep(Duration::from_millis(350)).await;
    drop(conn_li);
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

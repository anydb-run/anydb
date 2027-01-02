//! Idle-pool reclamation: lazy reclaim arming and timing-wheel storage release.

use std::{io, net::Ipv4Addr, time::Duration};

use hio::{PlatDriver, current_net_core, idle::IdleEvent, tcp::TcpStream};
use hio_conn::{
  DehydratedOverlay, IdleConnPool, IdleParkReq, IdleSession, IdleTake, ListenerCfg, NetListener,
  Result as HioResult,
};
use hio_exec::{sleep, timeout};
use hio_sync::AbortSource;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

struct MockSession {
  idle_timeout_ms: u64,
  overlay: Option<DehydratedOverlay>,
  rehydrated: Option<Vec<u8>>,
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

impl IdleSession for MockSession {
  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    self.overlay.take()
  }

  fn rehydrate_overlay(&mut self, payload: &[u8]) -> HioResult<()> {
    self.rehydrated = Some(payload.to_vec());
    Ok(())
  }
}

#[hio::test]
async fn reclaim_tick_arms_only_after_a_slot_is_released() -> io::Result<()> {
  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let mut idle_pool: IdleConnPool<PlatDriver, MockSession> =
      IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
    // An empty pool arms no 1 Hz hook, so a clean idle core never wakes.
    assert!(!idle_pool.reclaim_pending());
    assert!(!idle_pool.reclaim_tick());
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let abort = AbortSource::new();
    idle_pool
      .park_keyed(
        1,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession::with_overlay(1, b"tick".to_vec()),
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .map_err(io::Error::other)?;
    // Every slab page is still live, so the park must not arm the hook.
    assert!(!idle_pool.reclaim_pending());
    // Releasing the only slot leaves an empty slab page behind, which is what
    // the executor tick exists to reclaim.
    sleep(Duration::from_millis(2)).await;
    let outcome = idle_pool.sweep();
    assert_eq!(outcome.expired_li.len(), 1);
    assert!(idle_pool.is_empty());
    assert!(
      idle_pool.reclaim_pending(),
      "an emptied slab page must arm the reclaim hook"
    );
    sleep(Duration::from_millis(1_100)).await;
    assert!(idle_pool.reclaim_tick(), "the armed 1 Hz hook must fire");
    assert!(!idle_pool.reclaim_tick());
    Ok(())
  };
  let client = async move {
    let stream = TcpStream::connect(current_net_core(), addr).await?;
    sleep(Duration::from_millis(1_400)).await;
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
async fn deep_overlay_reclaim_arms_and_releases_empty_arena() -> io::Result<()> {
  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let mut idle_pool: IdleConnPool<PlatDriver, MockSession> =
      IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    let abort = AbortSource::new();
    let key = idle_pool
      .park_keyed(
        9,
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: abort.token(),
          session: MockSession::with_overlay(0, vec![0x5a; 512]),
          idle_timeout_ms: 0,
          deep_delay_ms: 1,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .map_err(io::Error::other)?;
    for _ in 0..2_000 {
      if idle_pool.overlay_byte() > 512 {
        break;
      }
      sleep(Duration::from_millis(1)).await;
      let sweep = idle_pool.sweep();
      assert!(sweep.first_err.is_none());
    }
    assert!(idle_pool.overlay_byte() > 512);
    // Steady live Tier 2A block must not arm the 1 Hz reclaim tick.
    assert!(!idle_pool.reclaim_pending());

    let resumed = idle_pool.resume_event(IdleEvent { key, hup: false });
    assert!(resumed.err.is_none());
    assert!(idle_pool.is_empty());
    assert!(
      idle_pool.reclaim_pending(),
      "emptied Tier 2A arena must arm the reclaim hook"
    );
    let _ = idle_pool.reclaim_idle();
    assert!(!idle_pool.reclaim_pending());
    Ok(())
  };
  let client = async move {
    let _stream = TcpStream::connect(current_net_core(), addr).await?;
    sleep(Duration::from_millis(100)).await;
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
async fn deep_overlay_reuses_discarded_block_across_generations() -> io::Result<()> {
  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let mut idle_pool: IdleConnPool<PlatDriver, MockSession> =
      IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
    let abort = AbortSource::new();

    for round in 0_u8..2 {
      let conn = listener.accept_plain().await.map_err(io::Error::other)?;
      let transport = conn.into_idle_transport().map_err(io::Error::other)?;
      let payload = vec![0x30 + round; 20_480];
      let expected = payload.clone();
      let key = idle_pool
        .park_keyed(
          u64::from(round) + 1,
          IdleParkReq {
            io: transport.io,
            tls: transport.tls,
            abort: abort.token(),
            session: MockSession::with_overlay(0, payload),
            idle_timeout_ms: 0,
            deep_delay_ms: 1,
            tenant_id: None,
            deadline_ms: None,
          },
        )
        .map_err(io::Error::other)?;
      for _ in 0..2_000 {
        if idle_pool.overlay_byte() >= 20_480 {
          break;
        }
        sleep(Duration::from_millis(1)).await;
        let sweep = idle_pool.sweep();
        assert!(sweep.first_err.is_none());
      }
      // Resume before `reclaim_idle` so the second round reuses the discarded
      // shared block and triggers `PageArena::reuse_range`.
      let resumed = idle_pool.resume_event(IdleEvent { key, hup: false });
      assert!(resumed.err.is_none());
      let Some(IdleTake::Resumed(conn)) = resumed.take else {
        return Err(io::Error::other("expected resumed connection"));
      };
      assert_eq!(
        conn.session.rehydrated.as_deref(),
        Some(expected.as_slice())
      );
    }
    let _ = idle_pool.reclaim_idle();
    assert!(!idle_pool.reclaim_pending());
    Ok(())
  };
  let client = async move {
    let mut stream_li = Vec::new();
    for _ in 0..2 {
      stream_li.push(TcpStream::connect(current_net_core(), addr).await?);
    }
    sleep(Duration::from_millis(100)).await;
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
async fn drained_wheel_releases_its_node_storage() -> io::Result<()> {
  // Connections parked at once, enough to grow the wheel node storage.
  const PARK_CNT: u64 = 8;

  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let mut idle_pool: IdleConnPool<PlatDriver, MockSession> =
      IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
    for id in 0..PARK_CNT {
      let conn = listener.accept_plain().await.map_err(io::Error::other)?;
      let transport = conn.into_idle_transport().map_err(io::Error::other)?;
      let abort = AbortSource::new();
      idle_pool
        .park_keyed(
          id,
          IdleParkReq {
            io: transport.io,
            tls: transport.tls,
            abort: abort.token(),
            // One millisecond of idle time keeps every slot on the wheel long
            // enough to observe the armed high-water mark.
            session: MockSession::with_overlay(1, Vec::new()),
            idle_timeout_ms: 0,
            deep_delay_ms: 0,
            tenant_id: None,
            deadline_ms: None,
          },
        )
        .map_err(io::Error::other)?;
    }
    let (armed, cap) = idle_pool.wheel_node_stat();
    assert_eq!(armed, PARK_CNT as usize);
    assert!(cap >= PARK_CNT as usize);
    sleep(Duration::from_millis(5)).await;
    let outcome = idle_pool.sweep();
    assert_eq!(outcome.expired_li.len(), PARK_CNT as usize);
    assert_eq!(
      idle_pool.wheel_node_stat(),
      (0, 0),
      "a drained wheel must release its node storage"
    );
    Ok(())
  };
  let client = async move {
    let mut stream_li = Vec::new();
    for _ in 0..PARK_CNT {
      stream_li.push(TcpStream::connect(current_net_core(), addr).await?);
    }
    sleep(Duration::from_millis(100)).await;
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

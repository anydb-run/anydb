//! Batch idle pool scale, empty-pool idle event behavior, and 50k PID index tests.

use std::{io, net::Ipv4Addr, rc::Rc, time::Duration};

use anydb_net::IdleSlotHandle;
use anydb_spi_net::{DehydratedOverlay, IdleSessionSpi, NetResult};
use hio::{PlatDriver, current_net_core, tcp::TcpStream};
use hio_buf::page_byte;
use hio_conn::{
  IdleConnPool, IdleParkReq, IdleSession, ListenerCfg, NetListener, Result as HioResult,
};
use hio_exec::{sleep, timeout};
use hio_sync::{AbortSource, Notify};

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

#[hio::test]
async fn batch_260_loopback_park_sweep_and_reclaim() -> io::Result<()> {
  const CNT: usize = 260;
  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let mut idle_pool = IdleConnPool::new(current_net_core(), 64).map_err(io::Error::other)?;
    for idx in 0..CNT {
      let conn = listener.accept_plain().await.map_err(io::Error::other)?;
      let transport = conn.into_idle_transport().map_err(io::Error::other)?;
      let deep_delay_ms = if idx < CNT / 2 { 10 } else { 60_000 };
      idle_pool
        .park(
          idx as u64 + 1,
          IdleParkReq {
            io: transport.io,
            tls: transport.tls,
            abort: AbortSource::new().token(),
            session: MockSession::with_overlay(0, vec![idx as u8; 64]),
            idle_timeout_ms: 0,
            deep_delay_ms,
            tenant_id: None,
            deadline_ms: None,
          },
        )
        .map_err(io::Error::other)?;
    }
    assert_eq!(idle_pool.len(), CNT);
    assert_eq!(idle_pool.slot_page_cnt(), CNT.div_ceil(64));

    sleep(Duration::from_millis(20)).await;
    let deep_sweep = idle_pool.sweep();
    assert!(deep_sweep.first_err.is_none());
    assert_eq!(deep_sweep.resumed_li.len(), 0);
    assert!(deep_sweep.lost_id_li.is_empty());
    assert_eq!(idle_pool.len(), CNT);
    assert_eq!(
      idle_pool.overlay_byte(),
      CNT / 2 * page_byte() + (CNT - CNT / 2) * 64
    );

    assert_eq!(idle_pool.slot_handle().abort_all(), CNT);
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
async fn next_event_never_reports_a_sweep_for_an_empty_pool() -> io::Result<()> {
  let mut pool: IdleConnPool<PlatDriver, MockSession> =
    IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
  let err = timeout(Duration::from_millis(80), pool.next_event())
    .await
    .err()
    .ok_or_else(|| io::Error::other("an empty pool must not reach a sweep deadline"))?;
  assert!(format!("{err:?}").contains("Elapsed"));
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

  fn cancel_pid(&self) -> Option<u32> {
    Some(self.pid)
  }

  fn verify_cancel(&self, secret: &[u8]) -> bool {
    secret == self.secret
  }
}

impl IdleSession for PidSession {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> HioResult<()> {
    Ok(())
  }
}

#[hio::test]
async fn pid_index_scales_to_50k_slots_without_rebuild_or_fallback() -> io::Result<()> {
  const BASE_CNT: usize = 256;
  const CHURN_CNT: u32 = 1_000;
  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let done = Rc::new(Notify::new());
  let client_done = Rc::clone(&done);

  let server = async move {
    let mut idle_pool: IdleConnPool<PlatDriver, PidSession> =
      IdleConnPool::new(current_net_core(), 64).map_err(io::Error::other)?;
    let slots = IdleSlotHandle::from_hio(idle_pool.slot_handle());
    let abort = AbortSource::new();
    for pid in 1..=BASE_CNT as u32 {
      let conn = listener.accept_plain().await.map_err(io::Error::other)?;
      let transport = conn.into_idle_transport().map_err(io::Error::other)?;
      idle_pool
        .park(
          u64::from(pid),
          IdleParkReq {
            io: transport.io,
            tls: transport.tls,
            abort: abort.token(),
            session: PidSession {
              pid,
              secret: pid.to_le_bytes(),
            },
            idle_timeout_ms: 0,
            deep_delay_ms: 0,
            tenant_id: None,
            deadline_ms: None,
          },
        )
        .map_err(io::Error::other)?;
    }
    assert_eq!(slots.live_cnt(), BASE_CNT);

    let conn_a = listener.accept_plain().await.map_err(io::Error::other)?;
    let mut transport_a = conn_a.into_idle_transport().map_err(io::Error::other)?;
    let conn_b = listener.accept_plain().await.map_err(io::Error::other)?;
    let mut transport_b = conn_b.into_idle_transport().map_err(io::Error::other)?;

    for i in 0..CHURN_CNT {
      let pid = 50_001 + i;
      idle_pool
        .park(
          u64::from(pid),
          IdleParkReq {
            io: transport_a.io,
            tls: transport_a.tls,
            abort: abort.token(),
            session: PidSession {
              pid,
              secret: pid.to_le_bytes(),
            },
            idle_timeout_ms: 0,
            deep_delay_ms: 0,
            tenant_id: None,
            deadline_ms: None,
          },
        )
        .map_err(io::Error::other)?;
      if i != 0 {
        assert!(!slots.contains_pid(pid - 1));
        assert!(!slots.abort_pid(pid - 1));
      }
      assert!(slots.contains_pid(pid));
      assert!(slots.verify_cancel(pid, &pid.to_le_bytes()));
      assert!(!slots.verify_cancel(pid, &[0, 0, 0, 0]));

      let new_secret = (pid ^ 0xFFFF).to_le_bytes();
      idle_pool
        .park(
          u64::from(pid) + 100_000,
          IdleParkReq {
            io: transport_b.io,
            tls: transport_b.tls,
            abort: abort.token(),
            session: PidSession {
              pid,
              secret: new_secret,
            },
            idle_timeout_ms: 0,
            deep_delay_ms: 0,
            tenant_id: None,
            deadline_ms: None,
          },
        )
        .map_err(io::Error::other)?;
      assert!(!slots.verify_cancel(pid, &pid.to_le_bytes()));
      assert!(slots.verify_cancel(pid, &new_secret));
      assert!(slots.abort_pid(pid));
      let mut swept_b = idle_pool.sweep();
      assert!(swept_b.first_err.is_none());
      let resumed_b = swept_b
        .resumed_li
        .drain(..)
        .next()
        .ok_or_else(|| io::Error::other("missing resumed replacement slot"))?;
      assert_eq!(resumed_b.id, u64::from(pid) + 100_000);
      transport_b.io = resumed_b.io;
      transport_b.tls = resumed_b.tls;

      assert_eq!(slots.abort_where(|s| s.pid == pid), 1);
      let mut swept_a = idle_pool.sweep();
      assert!(swept_a.first_err.is_none());
      let resumed_a = swept_a
        .resumed_li
        .drain(..)
        .next()
        .ok_or_else(|| io::Error::other("missing resumed shadowed slot"))?;
      assert_eq!(resumed_a.id, u64::from(pid));
      transport_a.io = resumed_a.io;
      transport_a.tls = resumed_a.tls;
      assert!(!slots.contains_pid(pid));
    }

    assert!(!slots.contains_pid(50_001));
    assert!(!slots.abort_pid(u32::MAX));
    assert_eq!(slots.abort_all(), BASE_CNT);
    let drained = idle_pool.sweep();
    assert!(drained.first_err.is_none());
    assert_eq!(drained.resumed_li.len(), BASE_CNT);
    assert!(idle_pool.is_empty());
    let _ = idle_pool.reclaim_idle();
    done.notify_one();
    Ok(())
  };

  let client = async move {
    let mut conn_li = Vec::with_capacity(BASE_CNT + 2);
    for _ in 0..(BASE_CNT + 2) {
      conn_li.push(TcpStream::connect(current_net_core(), addr).await?);
    }
    client_done.notified().await;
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

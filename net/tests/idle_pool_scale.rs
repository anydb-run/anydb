//! Batch idle pool scale, empty-pool idle event behavior, and 50k PID index tests.

use std::{io, net::Ipv4Addr, time::Duration};

use anydb_net::{IdleConnPool, IdleParkReq, IdleSlotHandle, NetListener};
use anydb_spi_net::{DehydratedOverlay, IdleSessionSpi, IdleSlotMeta, NetResult};
use hio::{current_net_core, tcp::TcpStream};
use hio_buf::page_byte;
use hio_conn::ListenerCfg;
use hio_exec::{sleep, timeout};
use hio_sync::AbortSource;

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
    let mut abort_li = Vec::with_capacity(CNT);
    for idx in 0..CNT {
      let conn = listener.accept_plain().await.map_err(io::Error::other)?;
      let transport = conn.into_idle_transport().map_err(io::Error::other)?;
      let abort = AbortSource::new();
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
    assert_eq!(deep_sweep.resumed_len(), 0);
    assert!(deep_sweep.lost_id_li().is_empty());
    assert_eq!(idle_pool.len(), CNT);
    assert_eq!(
      idle_pool.overlay_byte(),
      CNT / 2 * page_byte() + (CNT - CNT / 2) * 64
    );

    for abort in &abort_li {
      abort.abort();
    }
    let mut drained = idle_pool.sweep();
    assert!(drained.first_err.is_none());
    assert!(drained.lost_id_li().is_empty());
    assert_eq!(drained.take_resumed().count(), CNT);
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
  let mut pool: IdleConnPool<MockSession> =
    IdleConnPool::new(Duration::from_millis(20), 16).map_err(io::Error::other)?;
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
  assert!(!slots.contains_pid(50_001));
  assert!(!slots.abort_pid(u32::MAX));
}

//! Regression tests for `R3L10_03`: eliminating 10ms idle CDC/drain polling,
//! equal-jitter exponential backoff on `poll_cdc` errors with recovery reset,
//! and immediate drain wakeup.
#![cfg(all(feature = "dns", feature = "mail_send"))]

use core::{cell::Cell, time::Duration};
use std::{
  cell::RefCell,
  net::{Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  rc::Rc,
  time::Instant,
};

use anydb_dns_server::DnsServerConfig;
use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, ScanStatus,
  ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_srv::service::spawn_dns_listeners_with_gate;
use hio::Runtime;
use hio_exec::sleep;
use hio_sync::Notify;
use hlc_clock::HlcTs;
use sd_reload::DrainGate;

fn free_dns_port() -> u16 {
  for _ in 0..32 {
    let tcp = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral tcp");
    let port = tcp.local_addr().expect("tcp addr").port();
    drop(tcp);
    if UdpSocket::bind(("127.0.0.1", port)).is_ok() {
      return port;
    }
  }
  panic!("failed to reserve a dual UDP/TCP loopback port");
}

type PollLog = Rc<RefCell<Vec<(Instant, bool)>>>;

#[derive(Clone)]
struct ProbeCdcKvStore {
  inner: MemKvStore,
  fail_remaining: Rc<Cell<usize>>,
  poll_log: PollLog,
  poll_wake: Rc<Notify>,
}

impl ProbeCdcKvStore {
  fn new(initial_failures: usize) -> Self {
    Self {
      inner: MemKvStore::new(),
      fail_remaining: Rc::new(Cell::new(initial_failures)),
      poll_log: Rc::new(RefCell::new(Vec::new())),
      poll_wake: Rc::new(Notify::new()),
    }
  }
}

impl KvStore for ProbeCdcKvStore {
  type Txn = <MemKvStore as KvStore>::Txn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }
}

impl CdcSource for ProbeCdcKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    let rem = self.fail_remaining.get();
    if rem > 0 {
      self.fail_remaining.set(rem - 1);
      self.poll_log.borrow_mut().push((Instant::now(), true));
      self.poll_wake.notify_one();
      return Err(KvErr::Unavailable(Box::from("injected cdc failure")));
    }
    let page = self.inner.poll_cdc(after, limit, deadline).await?;
    self.poll_log.borrow_mut().push((Instant::now(), false));
    self.poll_wake.notify_one();
    Ok(page)
  }
}

#[test]
fn r3l10_03_idle_dns_eliminates_10ms_cdc_polling_and_drains_promptly() {
  let port = free_dns_port();
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let kv = ProbeCdcKvStore::new(0);
    let gate = DrainGate::new();
    let stop = Shutdown::new();
    let cfg = DnsServerConfig {
      listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, port)).to_string(),
      listen_port: port,
      ..DnsServerConfig::default()
    };
    let handle_li =
      spawn_dns_listeners_with_gate(kv.clone(), &stop, cfg, Some(gate.clone())).expect("spawn dns");

    sleep(Duration::from_secs(2)).await;
    let poll_cnt = kv.poll_log.borrow().len();
    assert!(
      poll_cnt <= 12,
      "idle watch_cdc must back off instead of polling at 10ms (got {poll_cnt} polls in 2s)"
    );

    let drain_start = Instant::now();
    gate.drained().await;
    for handle in handle_li {
      handle.await.expect("join").expect("dns task exit ok");
    }
    assert!(
      drain_start.elapsed() < Duration::from_millis(250),
      "wait_stop_or_drain must wake immediately on begin_drain (took {:?})",
      drain_start.elapsed()
    );
    assert_eq!(gate.in_flight(), 0);
  }));
}

const CDC_ERR_BACKOFF_MIN_MS: u64 = 50;
const CDC_ERR_BACKOFF_MAX_MS: u64 = 5_000;
const TIMER_QUANTUM_SLACK: Duration = Duration::from_millis(10);
const SCHED_WAKEUP_SLACK: Duration = Duration::from_millis(300);

fn err_backoff_bounds(attempt: u32) -> (Duration, Duration) {
  let ceiling_ms = CDC_ERR_BACKOFF_MIN_MS
    .saturating_mul(1_u64 << attempt.min(63))
    .min(CDC_ERR_BACKOFF_MAX_MS);
  let floor_ms = (ceiling_ms / 2).max(CDC_ERR_BACKOFF_MIN_MS);
  (
    Duration::from_millis(floor_ms),
    Duration::from_millis(ceiling_ms),
  )
}

#[test]
fn r3l10_03_watch_cdc_backs_off_with_equal_jitter_and_resets_after_recovery() {
  let port = free_dns_port();
  Runtime::new().expect("rt").block_on(Box::pin(async {
    // 6 failures produce 5 inter-failure retry intervals followed by 1 healthy poll.
    let kv = ProbeCdcKvStore::new(6);
    let stop = Shutdown::new();
    let cfg = DnsServerConfig {
      listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, port)).to_string(),
      listen_port: port,
      ..DnsServerConfig::default()
    };
    let handle_li = spawn_dns_listeners_with_gate(kv.clone(), &stop, cfg, None).expect("spawn dns");

    while kv.poll_log.borrow().len() < 7 {
      kv.poll_wake.notified().await;
    }

    let interval_li: Vec<Duration> = {
      let log = kv.poll_log.borrow();
      assert_eq!(log.len(), 7);
      for (idx, (_, is_err)) in log[..6].iter().enumerate() {
        assert!(*is_err, "poll {idx} must record injected failure");
      }
      assert!(!log[6].1, "poll 6 must record recovery");
      log[..6]
        .windows(2)
        .map(|w| w[1].0.duration_since(w[0].0))
        .collect()
    };

    // Equal-jitter intervals for attempts 0..5 lie in [50, 50], [50, 100],
    // [100, 200], [200, 400], [400, 800] ms; adjacent rounds touch at bounds.
    for (attempt, interval) in (0_u32..).zip(&interval_li) {
      let (floor, ceiling) = err_backoff_bounds(attempt);
      assert!(
        *interval >= floor.saturating_sub(TIMER_QUANTUM_SLACK),
        "attempt {attempt} retry interval {interval:?} fell below equal-jitter floor {floor:?}"
      );
      assert!(
        *interval <= ceiling + SCHED_WAKEUP_SLACK,
        "attempt {attempt} retry interval {interval:?} exceeded equal-jitter ceiling {ceiling:?}"
      );
    }
    let first_interval = *interval_li.first().expect("5 intervals");
    let last_interval = *interval_li.last().expect("5 intervals");
    assert!(
      last_interval > first_interval,
      "exponential backoff envelope must expand across consecutive failures: {interval_li:?}"
    );

    // Inject one post-recovery failure and verify backoff resets into the attempt-0 window.
    let resume_from = kv.poll_log.borrow().len();
    kv.fail_remaining.set(1);
    let (base_floor, base_ceiling) = err_backoff_bounds(0);
    loop {
      let done = {
        let log = kv.poll_log.borrow();
        let tail = &log[resume_from..];
        if let Some(err_pos) = tail.iter().position(|(_, is_err)| *is_err)
          && err_pos + 1 < tail.len()
        {
          let post_recovery = tail[err_pos + 1].0.duration_since(tail[err_pos].0);
          assert!(!tail[err_pos + 1].1);
          assert!(
            post_recovery >= base_floor.saturating_sub(TIMER_QUANTUM_SLACK)
              && post_recovery <= base_ceiling + SCHED_WAKEUP_SLACK,
            "post-recovery retry must reset to attempt-0 equal-jitter window (post_recovery={post_recovery:?})"
          );
          assert!(
            post_recovery < last_interval,
            "backoff must reset after healthy poll (post_recovery={post_recovery:?}, prev_last={last_interval:?})"
          );
          true
        } else {
          false
        }
      };
      if done {
        break;
      }
      kv.poll_wake.notified().await;
    }

    stop.trigger();
    for handle in handle_li {
      handle.await.expect("join").expect("dns task exit ok");
    }
  }));
}

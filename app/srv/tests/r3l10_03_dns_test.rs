//! Regression tests for `R3L10_03`: eliminating 10ms idle CDC/drain polling,
//! monotonic exponential backoff on `poll_cdc` errors with recovery reset, and
//! immediate drain wakeup.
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
  Runtime::new().expect("rt").block_on(async {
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
  });
}

#[test]
fn r3l10_03_watch_cdc_backs_off_monotonically_on_errors_and_resets_after_recovery() {
  let port = free_dns_port();
  Runtime::new().expect("rt").block_on(async {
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

    let intervals: Vec<Duration> = {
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

    assert!(
      intervals[0] >= Duration::from_millis(40),
      "first error retry must back off past 10ms, got {:?}",
      intervals[0]
    );
    for pair in intervals.windows(2) {
      assert!(
        pair[1] > pair[0],
        "consecutive error retry intervals must increase monotonically: {intervals:?}"
      );
    }

    // Inject one post-recovery failure and verify backoff resets back near the base interval.
    let resume_from = kv.poll_log.borrow().len();
    kv.fail_remaining.set(1);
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
            post_recovery < intervals[2],
            "backoff must reset after healthy poll (post_recovery={post_recovery:?}, prev_d2={:?})",
            intervals[2]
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
  });
}

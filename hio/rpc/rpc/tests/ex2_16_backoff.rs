//! EX2_16 tests: `hio_ctrl::ExpBackoff`, `AbortableBackoff`, and nanosecond
//! `DeadlineNs` budgets in `CallBudget`, `CallCtx`, and `unary_idempotent_retry`.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use hio_ctrl::MockClock;
use hio_exec::{Executor, sleep, spawn_local};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  AbortSource, CallBudget, CallCtx, CallOpts, ExpBackoff, MsgKind, RetryPolicy, RpcClient, RpcErr,
  RpcFrame, RpcHandler, RpcResult, RpcServer, write_frame,
};
use hio_trait::{Clock, DriverCfg, UdpDriver};
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;

thread_local! {
  static CURRENT_NET: RefCell<Option<NetCore<PlatDriver>>> = const { RefCell::new(None) };
}

struct NetGuard(Option<NetCore<PlatDriver>>);

impl Drop for NetGuard {
  fn drop(&mut self) {
    let prev = self.0.take();
    CURRENT_NET.with(|slot| {
      *slot.borrow_mut() = prev;
    });
  }
}

fn run<F: Future<Output = ()>>(fut: F) {
  let driver_res = PlatDriver::new(&DriverCfg::new());
  assert!(driver_res.is_ok(), "native driver init failed");
  let Ok((driver, _wake)) = driver_res else {
    return;
  };
  let core = NetCore::new(Rc::clone(&driver));
  let prev = CURRENT_NET.with(|slot| slot.borrow_mut().replace(core));
  let _guard = NetGuard(prev);
  Executor::new(driver).block_on(fut);
}

fn current_net_core() -> Option<NetCore<PlatDriver>> {
  CURRENT_NET.with(|slot| slot.borrow().clone())
}

const SVC: u32 = 88;
const M_IDEM: u32 = 1;

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
struct EchoMsg {
  seq: u32,
}

#[derive(Clone)]
struct RetryTestHandler {
  fail_first: Rc<Cell<u32>>,
  reply_delay: Duration,
  hit_times: Rc<RefCell<Vec<Instant>>>,
  first_hit: Rc<Cell<bool>>,
}

impl RetryTestHandler {
  fn new(fail_first: u32, reply_delay: Duration) -> Self {
    Self {
      fail_first: Rc::new(Cell::new(fail_first)),
      reply_delay,
      hit_times: Rc::new(RefCell::new(Vec::new())),
      first_hit: Rc::new(Cell::new(false)),
    }
  }
}

impl<D: UdpDriver + 'static> RpcHandler<D> for RetryTestHandler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<D>,
  ) -> RpcResult<()> {
    self.hit_times.borrow_mut().push(Instant::now());
    self.first_hit.set(true);
    if !self.reply_delay.is_zero() {
      sleep(self.reply_delay).await;
    }
    let rem = self.fail_first.get();
    if rem > 0 {
      self.fail_first.set(rem - 1);
      // Drop stream without a reply so client sees a retryable RpcErr::Closed.
      return Ok(());
    }
    ctx.check()?;
    write_frame(
      &mut stream,
      &RpcFrame::new(
        MsgKind::RespOk,
        first.service_id,
        first.method_id,
        first.payload,
      ),
      true,
    )
    .await
  }
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

async fn setup_pair(handler: RetryTestHandler) -> Option<RpcClient<PlatDriver>> {
  let Some(core) = current_net_core() else {
    assert!(current_net_core().is_some(), "missing net core");
    return None;
  };
  let srv_ep_res = PlainEndpoint::bind(
    core.clone(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  );
  assert!(
    srv_ep_res.is_ok(),
    "server bind failed: {:?}",
    srv_ep_res.err()
  );
  let Ok(srv_ep) = srv_ep_res else {
    return None;
  };
  let addr_res = srv_ep.local_addr();
  assert!(addr_res.is_ok(), "local_addr failed: {:?}", addr_res.err());
  let Ok(addr) = addr_res else {
    return None;
  };
  let srv = RpcServer::new(srv_ep);
  let _srv_task = spawn_local(async move {
    let _ = srv.serve(handler).await;
  });

  let cli_ep_res = PlainEndpoint::bind(
    core,
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  );
  assert!(
    cli_ep_res.is_ok(),
    "client bind failed: {:?}",
    cli_ep_res.err()
  );
  let Ok(cli_ep) = cli_ep_res else {
    return None;
  };
  let conn_res = cli_ep.connect(addr).await;
  assert!(conn_res.is_ok(), "connect failed: {:?}", conn_res.err());
  let Ok(conn) = conn_res else {
    return None;
  };
  Some(RpcClient::new(conn))
}

#[test]
fn call_budget_and_ctx_track_nanosecond_deadlines() {
  // Outside an executor the explicit clock contract owns every deadline check,
  // so a manual clock keeps the comparison deterministic.
  let clock = MockClock::new(10_000_000);
  let live_deadline_ns = 15_000_000;
  let live = CallBudget::from_deadline_ns(live_deadline_ns);
  assert_eq!(live.deadline_ns(), Some(live_deadline_ns));
  assert_eq!(live.as_deadline_ns().deadline_ns(), Some(live_deadline_ns));
  assert!(!live.is_expired_at(&clock));
  assert!(live.remaining_at(&clock).is_some());
  assert!(live.remaining_ms_at(&clock).is_some_and(|ms| ms >= 1));

  let past_deadline_ns = 5_000_000;
  let expired = CallBudget::from_deadline_ns(past_deadline_ns);
  assert!(expired.is_expired_at(&clock));
  assert_eq!(expired.remaining_at(&clock), None);
  assert_eq!(expired.remaining_ms_at(&clock), None);

  let sub_ms = CallBudget::from_timeout_at(&clock, Duration::from_micros(250));
  assert_eq!(sub_ms.remaining_ms_at(&clock), Some(1));

  let abort = AbortSource::new();
  let ctx_live = CallCtx::new_ns(Some(live_deadline_ns), abort.token(), Some(42));
  assert_eq!(ctx_live.deadline_ns(), Some(live_deadline_ns));
  assert_eq!(
    ctx_live.as_deadline_ns().deadline_ns(),
    Some(live_deadline_ns)
  );
  assert!(!ctx_live.is_expired_at(&clock));
  assert!(ctx_live.remaining_at(&clock).is_some());

  let ctx_expired = CallCtx::new_ns(Some(past_deadline_ns), abort.token(), None);
  assert!(ctx_expired.is_expired_at(&clock));
  assert_eq!(ctx_expired.remaining_at(&clock), None);
}

#[test]
fn call_budget_implicit_clock_never_substitutes_zero_outside_executor() {
  let budget = CallBudget::from_timeout(Duration::from_millis(500));
  assert!(
    !budget.is_expired(),
    "an off-executor timeout must start from the unified anchor, not zero"
  );
  let rem = budget
    .remaining()
    .expect("live budget keeps remaining time");
  assert!(
    rem <= Duration::from_millis(500),
    "remaining time must stay bounded by the configured timeout: {rem:?}"
  );
  assert!(
    budget
      .remaining_ms()
      .is_some_and(|ms| (1..=500).contains(&ms))
  );
}

#[test]
fn call_budget_created_outside_executor_avoids_false_immediate_timeout() {
  let budget = CallBudget::from_timeout(Duration::from_millis(500));
  let driver_res = PlatDriver::new(&DriverCfg::new());
  assert!(driver_res.is_ok(), "native driver init failed");
  let Ok((driver, _wake)) = driver_res else {
    return;
  };
  // An executor whose timeline already advanced past the timeout must still
  // observe the off-executor budget as live.
  let executor = Executor::with_clock(driver, MockClock::new(10_000_000_000));
  executor.block_on(async {
    assert!(
      !budget.is_expired(),
      "a long-running executor clock must not expire an off-executor budget"
    );
    let rem = budget
      .remaining()
      .expect("live budget keeps remaining time");
    assert!(
      rem <= Duration::from_millis(500),
      "remaining time must stay bounded by the timeout: {rem:?}"
    );
    assert!(
      budget
        .remaining_ms()
        .is_some_and(|ms| (1..=500).contains(&ms))
    );
    assert!(
      budget.deadline_ns().is_some_and(|ns| ns >= 10_000_000_000),
      "the executor deadline must resolve on the entered timeline: {:?}",
      budget.deadline_ns()
    );
  });
}

#[test]
fn call_budget_created_in_executor_keeps_remaining_outside_executor() {
  let driver_res = PlatDriver::new(&DriverCfg::new());
  assert!(driver_res.is_ok(), "native driver init failed");
  let Ok((driver, _wake)) = driver_res else {
    return;
  };
  let executor = Executor::with_clock(driver, MockClock::new(10_000_000_000));
  let budget = executor.block_on(async { CallBudget::from_timeout(Duration::from_millis(200)) });
  assert!(
    !budget.is_expired(),
    "a fresh budget must stay live right after the executor exits"
  );
  let rem = budget
    .remaining()
    .expect("live budget keeps remaining time");
  assert!(
    rem <= Duration::from_millis(200),
    "remaining time must not absorb executor uptime: {rem:?}"
  );
  assert!(
    budget
      .remaining_ms()
      .is_some_and(|ms| (1..=200).contains(&ms))
  );
  thread::sleep(Duration::from_millis(300));
  assert!(
    budget.is_expired(),
    "the unified anchor must expire the budget after the executor exits"
  );
  assert_eq!(budget.remaining(), None);
  assert_eq!(budget.remaining_ms(), None);
}

#[test]
fn call_ctx_created_in_executor_reports_deadline_outside_executor() {
  let abort = AbortSource::new();
  let driver_res = PlatDriver::new(&DriverCfg::new());
  assert!(driver_res.is_ok(), "native driver init failed");
  let Ok((driver, _wake)) = driver_res else {
    return;
  };
  let executor = Executor::with_clock(driver, MockClock::new(10_000_000_000));
  let ctx = executor.block_on(async {
    let deadline_ns = hio_exec::try_now_ns()
      .ok()
      .map(|now_ns| now_ns.saturating_add(200_000_000));
    CallCtx::new_ns(deadline_ns, abort.token(), Some(7))
  });
  assert!(
    !ctx.is_expired(),
    "a fresh call context must stay live right after the executor exits"
  );
  let rem = ctx.remaining().expect("live ctx keeps remaining time");
  assert!(
    rem <= Duration::from_millis(200),
    "ctx remaining time must not absorb executor uptime: {rem:?}"
  );
  assert!(ctx.check().is_ok());
  thread::sleep(Duration::from_millis(300));
  assert!(
    ctx.is_expired(),
    "the unified anchor must expire the context after the executor exits"
  );
  assert_eq!(ctx.remaining(), None);
  assert_eq!(ctx.check(), Err(RpcErr::Timeout));
}

#[test]
fn call_budget_and_ctx_run_on_deterministic_mock_clock() {
  let clock = MockClock::new(10_000_000);
  let budget = CallBudget::from_timeout_at(&clock, Duration::from_millis(5));
  assert_eq!(budget.deadline_ns(), Some(15_000_000));
  assert_eq!(budget.remaining_at(&clock), Some(Duration::from_millis(5)));
  assert_eq!(budget.remaining_ms_at(&clock), Some(5));
  assert!(!budget.is_expired_at(&clock));

  clock.advance(Duration::from_millis(5));
  assert!(budget.is_expired_at(&clock));
  assert_eq!(budget.remaining_at(&clock), None);

  let abort = AbortSource::new();
  let ctx = CallCtx::with_mock_clock(&clock, Duration::from_millis(2), abort.token(), Some(9));
  assert_eq!(ctx.deadline_ns(), Some(17_000_000));
  assert!(!ctx.is_expired_at(&clock));
  assert_eq!(ctx.as_deadline_ns().deadline_ns(), Some(17_000_000));

  clock.advance(Duration::from_millis(2));
  assert!(ctx.is_expired_at(&clock));
  assert_eq!(Clock::now_ns(&clock), 17_000_000);
}

#[test]
fn retry_backoff_grows_with_jitter_and_succeeds() {
  let policy_backoff = ExpBackoff::new(8_000, 32_000, 2);
  assert_eq!(policy_backoff.ceiling_us(0), 8_000);
  assert_eq!(policy_backoff.ceiling_us(1), 16_000);
  assert_eq!(policy_backoff.ceiling_us(2), 32_000);
  assert_eq!(policy_backoff.ceiling_us(3), 32_000);

  let mut min_draw = Duration::MAX;
  let mut max_draw = Duration::ZERO;
  for _ in 0..64 {
    let d = policy_backoff.delay(2);
    assert!(d >= Duration::from_micros(1));
    assert!(d <= Duration::from_micros(32_000));
    min_draw = min_draw.min(d);
    max_draw = max_draw.max(d);
  }
  assert!(min_draw < max_draw, "jittered backoff draws should vary");

  run(async {
    let handler = RetryTestHandler::new(3, Duration::ZERO);
    let hit_times = Rc::clone(&handler.hit_times);
    let Some(client) = setup_pair(handler).await else {
      return;
    };
    let t0 = Instant::now();
    let res: RpcResult<EchoMsg> = client
      .unary_idempotent_retry(
        SVC,
        M_IDEM,
        &EchoMsg { seq: 42 },
        CallOpts::default()
          .with_budget(CallBudget::from_timeout(Duration::from_secs(2)))
          .with_idem_key(101),
        RetryPolicy::new(Some(Duration::from_millis(250)), 4, policy_backoff),
      )
      .await;
    let elapsed = t0.elapsed();
    assert_eq!(res, Ok(EchoMsg { seq: 42 }));
    assert_eq!(hit_times.borrow().len(), 4);
    assert!(
      elapsed < Duration::from_secs(1),
      "bounded retries took {elapsed:?}"
    );
  });
}

#[test]
fn retry_cancel_during_backoff_wait_returns_canceled() {
  run(async {
    let handler = RetryTestHandler::new(8, Duration::ZERO);
    let first_hit = Rc::clone(&handler.first_hit);
    let Some(client) = setup_pair(handler).await else {
      return;
    };

    let src = Rc::new(AbortSource::new());
    let src_task = Rc::clone(&src);
    let _canceler = spawn_local(async move {
      while !first_hit.get() {
        sleep(Duration::from_millis(1)).await;
      }
      sleep(Duration::from_millis(5)).await;
      src_task.abort();
    });

    let t0 = Instant::now();
    let res: RpcResult<EchoMsg> = client
      .unary_idempotent_retry(
        SVC,
        M_IDEM,
        &EchoMsg { seq: 7 },
        CallOpts::default()
          .with_budget(CallBudget::from_timeout(Duration::from_secs(10)))
          .with_cancel(src.token())
          .with_idem_key(202),
        RetryPolicy::new(
          Some(Duration::from_millis(500)),
          5,
          ExpBackoff::new(5_000_000, 5_000_000, 0),
        ),
      )
      .await;
    let elapsed = t0.elapsed();
    assert_eq!(res, Err(RpcErr::Canceled));
    assert!(
      elapsed < Duration::from_millis(500),
      "cancellation during backoff wait took {elapsed:?}"
    );
  });
}

#[test]
fn retry_budget_exhausted_during_backoff_returns_timeout() {
  run(async {
    let handler = RetryTestHandler::new(20, Duration::from_millis(25));
    let hit_times = Rc::clone(&handler.hit_times);
    let Some(client) = setup_pair(handler).await else {
      return;
    };

    let t0 = Instant::now();
    let res: RpcResult<EchoMsg> = client
      .unary_idempotent_retry(
        SVC,
        M_IDEM,
        &EchoMsg { seq: 9 },
        CallOpts::default()
          .with_budget(CallBudget::from_timeout(Duration::from_millis(75)))
          .with_idem_key(303),
        RetryPolicy::new(
          Some(Duration::from_millis(40)),
          10,
          ExpBackoff::new(200_000, 200_000, 0),
        ),
      )
      .await;
    let elapsed = t0.elapsed();
    assert_eq!(res, Err(RpcErr::Timeout));
    assert!(!hit_times.borrow().is_empty());
    assert!(
      elapsed < Duration::from_millis(350),
      "budget-bounded retry took {elapsed:?}"
    );
  });
}

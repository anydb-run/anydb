//! Wake, generation and reap semantics of the bare driver.
//!
//! The driver packs the pending flag and a generation counter into one atomic
//! word. These tests exercise the contract through the public API: a raised
//! wake is reaped exactly once, a wake that lands between the generation
//! snapshot and the sleep keeps the core awake, and a remote wake only
//! interrupts the owner when it comes from another core.

#![expect(
  clippy::disallowed_types,
  reason = "host simulator test harness protects shared ring/hook state with Mutex"
)]

use std::{
  rc::Rc,
  sync::{Arc, Mutex, MutexGuard},
  time::Duration,
};

use hio_bare::{BareDoneItem, BareDriver, BarePlatHook, BareWake};
use hio_trait::{CoreId, DriverCfg, IoDriver, RemoteWake};

/// Timeout that expires as soon as the virtual clock leaves zero.
const SHORT_TIMEOUT: Duration = Duration::from_nanos(1);

/// Recorded board activity of one driver under test.
struct HookState {
  now_ns: u64,
  ipi_cnt: u32,
  sleep_cnt: u32,
  reap_cnt: u32,
  /// Call index of `reap_blk_done_li` that raises `reap_wake`.
  reap_wake_at: Option<u32>,
  reap_wake: Option<BareWake>,
  /// Wake raised by the next long sleep, standing in for an interrupt.
  sleep_wake: Option<BareWake>,
}

/// Board stand-in that records wake routing and injects interrupts on demand.
struct WakeHook {
  state: Mutex<HookState>,
}

impl WakeHook {
  fn new() -> Self {
    Self {
      state: Mutex::new(HookState {
        now_ns: 0,
        ipi_cnt: 0,
        sleep_cnt: 0,
        reap_cnt: 0,
        reap_wake_at: None,
        reap_wake: None,
        sleep_wake: None,
      }),
    }
  }

  fn lock(&self) -> MutexGuard<'_, HookState> {
    self
      .state
      .lock()
      .unwrap_or_else(|poison| poison.into_inner())
  }

  /// Raises `wake` during the `call`th block reap of the next wait.
  fn arm_reap_wake(&self, call: u32, wake: &BareWake) {
    let mut state = self.lock();
    state.reap_wake_at = Some(call);
    state.reap_wake = Some(wake.clone());
  }

  /// Raises `wake` from the next long sleep, as a late interrupt would.
  fn arm_sleep_wake(&self, wake: &BareWake) {
    self.lock().sleep_wake = Some(wake.clone());
  }

  fn ipi_cnt(&self) -> u32 {
    self.lock().ipi_cnt
  }

  fn sleep_cnt(&self) -> u32 {
    self.lock().sleep_cnt
  }
}

impl BarePlatHook for WakeHook {
  fn now_ns(&self) -> u64 {
    self.lock().now_ns
  }

  fn long_sleep_wfi(&self, _core: CoreId, until_ns: Option<u64>) {
    let wake = {
      let mut state = self.lock();
      state.sleep_cnt += 1;
      // Expire the timer before the next deadline check so a bounded wait
      // returns instead of parking forever.
      if let Some(until) = until_ns {
        state.now_ns = state.now_ns.max(until);
      }
      state.sleep_wake.take()
    };
    // Raise outside the lock: the wake calls back into `ipi_wake`.
    if let Some(wake) = wake {
      let _ = wake.wake();
    }
  }

  fn ipi_wake(&self, _core: CoreId) {
    self.lock().ipi_cnt += 1;
  }

  fn reap_blk_done_li(&self, _out_li: &mut [BareDoneItem]) -> usize {
    let wake = {
      let mut state = self.lock();
      state.reap_cnt += 1;
      if state.reap_wake_at == Some(state.reap_cnt) {
        state.reap_wake_at = None;
        state.reap_wake.take()
      } else {
        None
      }
    };
    if let Some(wake) = wake {
      let _ = wake.wake();
    }
    0
  }

  fn reap_net_done_li(&self, _out_li: &mut [BareDoneItem]) -> usize {
    0
  }
}

/// Creates a driver on core zero over a fresh recording hook.
fn driver() -> (Rc<BareDriver>, BareWake, Arc<WakeHook>) {
  let hook = Arc::new(WakeHook::new());
  let shared = Arc::clone(&hook) as Arc<dyn BarePlatHook>;
  let (driver, wake) =
    BareDriver::with_shared_hook(&DriverCfg::new(), shared, CoreId(0)).expect("driver");
  (driver, wake, hook)
}

#[test]
fn wake_raises_pending_and_interrupts_the_owner() {
  let (driver, wake, hook) = driver();

  wake.wake().expect("wake");
  assert_eq!(hook.ipi_cnt(), 1);

  // The pending flag short-circuits the wait before any sleep.
  assert_eq!(driver.submit_wait(Some(Duration::ZERO)).expect("wait"), 0);
  assert_eq!(hook.sleep_cnt(), 0);
}

#[test]
fn wake_from_owner_core_skips_the_ipi() {
  let (driver, wake, hook) = driver();

  wake.wake_from_core(CoreId(0)).expect("wake");
  assert_eq!(hook.ipi_cnt(), 0);
  // The pending flag is still raised, so the next turn consumes it instead of
  // parking until the deadline.
  assert_eq!(driver.submit_wait(Some(SHORT_TIMEOUT)).expect("wait"), 0);
  assert_eq!(hook.sleep_cnt(), 0);

  wake.wake_from_core(CoreId(1)).expect("wake");
  assert_eq!(hook.ipi_cnt(), 1);
}

#[test]
fn local_wake_shares_the_driver_counter() {
  let (driver, _wake, hook) = driver();

  driver.local_wake().wake().expect("wake");
  assert_eq!(hook.ipi_cnt(), 1);
  assert_eq!(driver.submit_wait(Some(Duration::ZERO)).expect("wait"), 0);
  assert_eq!(hook.sleep_cnt(), 0);
}

#[test]
fn consumed_wake_does_not_shorten_the_next_wait() {
  let (driver, wake, hook) = driver();

  wake.wake().expect("wake");
  assert_eq!(driver.submit_wait(Some(Duration::ZERO)).expect("first"), 0);
  assert_eq!(hook.sleep_cnt(), 0);

  // The flag is clear now, so the next turn has to park until the timer fires.
  assert_eq!(driver.submit_wait(Some(SHORT_TIMEOUT)).expect("second"), 0);
  assert_eq!(hook.sleep_cnt(), 1);
}

#[test]
fn repeated_wakes_coalesce_into_one_pending_flag() {
  let (driver, wake, hook) = driver();

  for _ in 0..3 {
    wake.wake().expect("wake");
  }
  assert_eq!(hook.ipi_cnt(), 3);

  assert_eq!(driver.submit_wait(Some(Duration::ZERO)).expect("wait"), 0);
  assert_eq!(hook.sleep_cnt(), 0);

  // One take clears every accumulated wake.
  assert_eq!(driver.submit_wait(Some(SHORT_TIMEOUT)).expect("wait"), 0);
  assert_eq!(hook.sleep_cnt(), 1);
}

#[test]
fn wake_landing_during_sleep_is_reaped_in_one_turn() {
  let (driver, wake, hook) = driver();
  hook.arm_sleep_wake(&wake);

  assert_eq!(driver.submit_wait(Some(SHORT_TIMEOUT)).expect("wait"), 0);
  assert_eq!(hook.sleep_cnt(), 1);
  assert_eq!(hook.ipi_cnt(), 1);

  // The interrupt was consumed by the parked turn, so the next wait parks again.
  assert_eq!(driver.submit_wait(Some(SHORT_TIMEOUT)).expect("wait"), 0);
  assert_eq!(hook.sleep_cnt(), 2);
}

#[test]
fn wake_landing_after_generation_snapshot_skips_sleep() {
  let (driver, wake, hook) = driver();
  // A wait reaps once before the generation snapshot and once after it.
  // Raising the wake inside the second reap moves the generation past the
  // snapshot, leaving the driver no earlier pending check to notice it.
  hook.arm_reap_wake(2, &wake);

  assert_eq!(driver.submit_wait(Some(SHORT_TIMEOUT)).expect("wait"), 0);
  assert_eq!(
    hook.sleep_cnt(),
    0,
    "a moved generation must skip the sleep"
  );
  assert_eq!(hook.ipi_cnt(), 1);

  // The guard consumes the flag as well, so the next wait parks normally.
  assert_eq!(driver.submit_wait(Some(SHORT_TIMEOUT)).expect("wait"), 0);
  assert_eq!(hook.sleep_cnt(), 1);
}

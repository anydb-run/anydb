//! Zero-HTTP in-process trigger dispatcher with O(B) grouping, strict batching, and error ordering.

use std::{
  cell::RefCell,
  collections::VecDeque,
  future::{Future, Pending, poll_fn},
  mem,
  pin::pin,
  task::Poll,
  time::Duration,
};

use anydb_spi_type::{EngineId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink, FnPath, TriggerEvent, TriggerOutcome};
use hio_ctrl::{ExpBackoff, bps_jitter_us};
use hio_sync::AbortToken;
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{TriggerErr, TriggerResult},
  outbox::{OutboxClaim, OutboxItem, TriggerOutbox},
};

const DEFAULT_LEASE_MS: u64 = 30_000;
const DEFAULT_MAX_CONCURRENCY: usize = 16;
const DEFAULT_MAX_GROUP_BATCH: usize = 64;
const MAX_JITTER_BPS: u16 = 5_000;

/// In-process trigger target invoker bound to each trigger dispatcher (zero HTTP overhead).
pub trait WorkerInvoker {
  /// Dispatches a single trigger event directly inside the runtime process.
  fn invoke_trigger(
    &self,
    path: &FnPath,
    event: &TriggerEvent,
  ) -> impl Future<Output = TriggerOutcome>;

  /// Dispatches a micro-batch of trigger events sharing the same target `path`.
  fn invoke_trigger_batch(
    &self,
    path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> impl Future<Output = Vec<TriggerOutcome>> {
    async move {
      let mut out = Vec::with_capacity(event_li.len());
      for ev in event_li {
        out.push(self.invoke_trigger(path, ev).await);
      }
      out
    }
  }
}

/// Summary counters returned by one [`TriggerDispatcher::dispatch_once`] pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DispatchStats {
  /// Ready outbox items polled.
  pub polled: usize,
  /// Items acknowledged cleanly via [`TriggerOutcome::Ack`].
  pub delivered: usize,
  /// Micro-batches executed via [`WorkerInvoker::invoke_trigger_batch`].
  pub batch_call_cnt: usize,
  /// Retryable items rescheduled with exponential backoff.
  pub retried: usize,
  /// Items terminally acknowledged after rejection or retry exhaustion.
  pub terminal_failed: usize,
  /// Terminal alert-rule failures suppressed from `ErrorSink` to avoid infinite recursion.
  pub alert_loop_suppressed: usize,
  /// Claimed items released back at `now_ms` due to cooperative cancellation.
  pub cancelled: usize,
}

/// Per-core `!Send` asynchronous outbox dispatcher.
pub struct TriggerDispatcher<O, I, E> {
  outbox: O,
  invoker: I,
  err_sink: E,
  lease_ms: u64,
  max_concurrency: usize,
  max_group_batch: usize,
  backoff_jitter_bps: u16,
}

enum InvokeRace<R> {
  Done(R),
  TimedOut,
  Cancelled,
}

enum PendingUnit {
  Single {
    claim: OutboxClaim,
    item: Box<OutboxItem>,
    path: FnPath,
  },
  Batch {
    pair_li: Vec<(OutboxClaim, OutboxItem)>,
    event_li: Vec<TriggerEvent>,
    path: FnPath,
  },
}

enum UnitFinished {
  Single {
    claim: OutboxClaim,
    item: Box<OutboxItem>,
    race: InvokeRace<TriggerOutcome>,
  },
  Batch {
    pair_li: Vec<(OutboxClaim, OutboxItem)>,
    event_li: Vec<TriggerEvent>,
    race: InvokeRace<Vec<TriggerOutcome>>,
  },
}

async fn race_invoke<F, R, S>(
  fut: F,
  cancel: Option<&AbortToken>,
  sleep_fut: Option<S>,
) -> InvokeRace<R>
where
  F: Future<Output = R>,
  S: Future<Output = ()>,
{
  let mut fut = pin!(fut);
  let mut sleep_pin = sleep_fut.map(Box::pin);
  let mut abort_pin = pin!(cancel.map(|tok| tok.aborted()));
  poll_fn(|cx| {
    if let Some(abort) = abort_pin.as_mut().as_pin_mut()
      && abort.poll(cx).is_ready()
    {
      return Poll::Ready(InvokeRace::Cancelled);
    }
    if let Poll::Ready(res) = fut.as_mut().poll(cx) {
      return Poll::Ready(InvokeRace::Done(res));
    }
    if let Some(timer) = sleep_pin.as_mut()
      && timer.as_mut().poll(cx).is_ready()
    {
      return Poll::Ready(InvokeRace::TimedOut);
    }
    Poll::Pending
  })
  .await
}

fn event_take(item: &mut OutboxItem) -> TriggerEvent {
  let placeholder = TriggerEvent {
    event_id: 0,
    source: EngineId::WORKER,
    origin_tenant_id: TenantId::ROOT,
    runner_tenant_id: TenantId::ROOT,
    trace_id: 1,
    hop_depth: 0,
    truncated: false,
    locator: None,
    source_path: Box::from(""),
    event_kind: Box::from(""),
    ts: item.event.ts,
    attempt: 0,
    payload: Vec::new(),
  };
  mem::replace(&mut item.event, placeholder)
}

impl<O: TriggerOutbox, I: WorkerInvoker, E: ErrorSink> TriggerDispatcher<O, I, E> {
  /// Creates a dispatcher wired to outbox, in-process invoker, and summary error sink.
  pub fn new(outbox: O, invoker: I, err_sink: E) -> Self {
    Self {
      outbox,
      invoker,
      err_sink,
      lease_ms: DEFAULT_LEASE_MS,
      max_concurrency: DEFAULT_MAX_CONCURRENCY,
      max_group_batch: DEFAULT_MAX_GROUP_BATCH,
      backoff_jitter_bps: 0,
    }
  }

  /// Overrides the lease duration in milliseconds acquired on each claimed item.
  #[must_use]
  pub const fn with_lease_ms(mut self, lease_ms: u64) -> Self {
    self.lease_ms = lease_ms;
    self
  }

  /// Bounds the maximum number of concurrent group invocations per dispatch pass.
  #[must_use]
  pub fn with_max_concurrency(mut self, max_concurrency: usize) -> Self {
    self.max_concurrency = max_concurrency.max(1);
    self
  }

  /// Bounds the maximum number of causal events packed into one batch invocation.
  #[must_use]
  pub fn with_max_group_batch(mut self, max_group_batch: usize) -> Self {
    self.max_group_batch = max_group_batch.max(1);
    self
  }

  /// Configures symmetric retry backoff jitter in basis points (capped at 5000 = 50%).
  #[must_use]
  pub fn with_backoff_jitter_bps(mut self, jitter_bps: u16) -> Self {
    self.backoff_jitter_bps = jitter_bps.min(MAX_JITTER_BPS);
    self
  }

  /// Returns the earliest scheduled outbox timestamp for event-driven timers.
  pub async fn next_due_ms(&self) -> TriggerResult<Option<u64>> {
    self.outbox.next_due_ms().await
  }

  /// Dispatches up to `max_inflight` ready items due at or before `now_ms`.
  ///
  /// Ready events targeting the same [`FnPath`] and causal epoch are grouped
  /// through an `ihash` map in O(B), chunked to `max_group_batch`, and executed
  /// up to `max_concurrency` windows without cloning payloads.
  pub async fn dispatch_once(
    &self,
    now_ms: u64,
    max_inflight: usize,
  ) -> TriggerResult<DispatchStats> {
    self
      .dispatch_inner::<fn(Duration) -> Pending<()>, Pending<()>>(now_ms, max_inflight, None, None)
      .await
  }

  /// Dispatches ready items with cooperative cancellation support.
  pub async fn dispatch_once_cancelable(
    &self,
    now_ms: u64,
    max_inflight: usize,
    cancel: &AbortToken,
  ) -> TriggerResult<DispatchStats> {
    self
      .dispatch_inner::<fn(Duration) -> Pending<()>, Pending<()>>(
        now_ms,
        max_inflight,
        Some(cancel),
        None,
      )
      .await
  }

  /// Dispatches ready items with per-invocation lease timeout and cooperative cancellation.
  pub async fn dispatch_once_with_timeout<S, F>(
    &self,
    now_ms: u64,
    max_inflight: usize,
    cancel: Option<&AbortToken>,
    sleep_for: S,
  ) -> TriggerResult<DispatchStats>
  where
    S: FnMut(Duration) -> F,
    F: Future<Output = ()>,
  {
    let holder = RefCell::new(sleep_for);
    self
      .dispatch_inner(now_ms, max_inflight, cancel, Some(&holder))
      .await
  }

  async fn dispatch_inner<S, F>(
    &self,
    now_ms: u64,
    max_inflight: usize,
    cancel: Option<&AbortToken>,
    sleep_for: Option<&RefCell<S>>,
  ) -> TriggerResult<DispatchStats>
  where
    S: FnMut(Duration) -> F,
    F: Future<Output = ()>,
  {
    if cancel.is_some_and(AbortToken::is_aborted) {
      return Ok(DispatchStats::default());
    }
    type CausalKey = (FnPath, u64, u8, HlcTs);
    type ClaimGroup = (FnPath, Vec<(OutboxClaim, OutboxItem)>);
    let candidate_li = self.outbox.poll_ready(now_ms, max_inflight).await?;
    let mut group_idx_map: HashMap<CausalKey, usize> = HashMap::new();
    let mut group_li: Vec<ClaimGroup> = Vec::new();
    let mut polled = 0usize;
    for item in candidate_li {
      if cancel.is_some_and(AbortToken::is_aborted) {
        break;
      }
      let Some(claim) = self.outbox.claim(&item, now_ms, self.lease_ms).await? else {
        continue;
      };
      polled += 1;
      let causal_key = (
        item.target_path.clone(),
        item.event.trace_id,
        item.event.hop_depth,
        item.event.ts,
      );
      if let Some(&idx) = group_idx_map.get(&causal_key) {
        group_li[idx].1.push((claim, item));
      } else {
        let idx = group_li.len();
        let path = item.target_path.clone();
        group_idx_map.insert(causal_key, idx);
        group_li.push((path, vec![(claim, item)]));
      }
    }

    let mut stats = DispatchStats {
      polled,
      ..DispatchStats::default()
    };

    let mut pending = VecDeque::new();
    for (path, mut group) in group_li {
      while group.len() > self.max_group_batch {
        let tail = group.split_off(self.max_group_batch);
        Self::push_unit(&mut pending, path.clone(), group);
        group = tail;
      }
      if !group.is_empty() {
        Self::push_unit(&mut pending, path, group);
      }
    }

    let budget = Duration::from_millis(self.lease_ms.max(1));
    let mut inflight = Vec::with_capacity(self.max_concurrency);
    while !pending.is_empty() || !inflight.is_empty() {
      if !cancel.is_some_and(AbortToken::is_aborted) {
        while inflight.len() < self.max_concurrency {
          let Some(unit) = pending.pop_front() else {
            break;
          };
          let sleep_fut = sleep_for.map(|make_sleep| (make_sleep.borrow_mut())(budget));
          inflight.push(Box::pin(async move {
            match unit {
              PendingUnit::Single {
                claim,
                mut item,
                path,
              } => {
                let event = event_take(&mut item);
                let race = race_invoke(
                  self.invoker.invoke_trigger(&path, &event),
                  cancel,
                  sleep_fut,
                )
                .await;
                item.event = event;
                UnitFinished::Single { claim, item, race }
              }
              PendingUnit::Batch {
                pair_li,
                event_li,
                path,
              } => {
                let race = race_invoke(
                  self.invoker.invoke_trigger_batch(&path, &event_li),
                  cancel,
                  sleep_fut,
                )
                .await;
                UnitFinished::Batch {
                  pair_li,
                  event_li,
                  race,
                }
              }
            }
          }));
        }
      }
      if inflight.is_empty() {
        break;
      }
      let finished = poll_fn(|cx| {
        for idx in 0..inflight.len() {
          if let Poll::Ready(done) = inflight[idx].as_mut().poll(cx) {
            drop(inflight.remove(idx));
            return Poll::Ready(done);
          }
        }
        Poll::Pending
      })
      .await;
      self
        .finish_unit(now_ms, budget, finished, &mut stats)
        .await?;
    }

    while let Some(unit) = pending.pop_front() {
      self.release_unit(now_ms, unit, &mut stats).await?;
    }

    Ok(stats)
  }

  fn push_unit(
    pending: &mut VecDeque<PendingUnit>,
    path: FnPath,
    mut group: Vec<(OutboxClaim, OutboxItem)>,
  ) {
    if group.len() == 1 {
      if let Some((claim, item)) = group.pop() {
        pending.push_back(PendingUnit::Single {
          claim,
          item: Box::new(item),
          path,
        });
      }
      return;
    }
    let mut event_li = Vec::with_capacity(group.len());
    for (_, item) in &mut group {
      event_li.push(event_take(item));
    }
    pending.push_back(PendingUnit::Batch {
      pair_li: group,
      event_li,
      path,
    });
  }

  async fn release_unit(
    &self,
    now_ms: u64,
    unit: PendingUnit,
    stats: &mut DispatchStats,
  ) -> TriggerResult<()> {
    match unit {
      PendingUnit::Single { claim, item, .. } => {
        self
          .outbox
          .reschedule(&claim, now_ms, item.event.attempt)
          .await?;
        stats.cancelled += 1;
      }
      PendingUnit::Batch {
        pair_li, event_li, ..
      } => {
        for ((claim, mut item), event) in pair_li.into_iter().zip(event_li) {
          item.event = event;
          self
            .outbox
            .reschedule(&claim, now_ms, item.event.attempt)
            .await?;
          stats.cancelled += 1;
        }
      }
    }
    Ok(())
  }

  async fn finish_unit(
    &self,
    now_ms: u64,
    budget: Duration,
    finished: UnitFinished,
    stats: &mut DispatchStats,
  ) -> TriggerResult<()> {
    match finished {
      UnitFinished::Single { claim, item, race } => {
        let outcome = match race {
          InvokeRace::Done(outcome) => outcome,
          InvokeRace::TimedOut => TriggerOutcome::Retry {
            code: Box::from("TIMEOUT"),
            msg: format!(
              "trigger invocation timed out after {}ms",
              budget.as_millis()
            )
            .into(),
          },
          InvokeRace::Cancelled => {
            self
              .outbox
              .reschedule(&claim, now_ms, item.event.attempt)
              .await?;
            stats.cancelled += 1;
            return Ok(());
          }
        };
        self
          .apply_outcome(now_ms, claim, *item, outcome, stats)
          .await?;
      }
      UnitFinished::Batch {
        pair_li,
        event_li,
        race,
      } => {
        let outcome_li = match race {
          InvokeRace::Done(outcome_li) => {
            stats.batch_call_cnt += 1;
            outcome_li
          }
          InvokeRace::TimedOut => {
            stats.batch_call_cnt += 1;
            let msg: Box<str> = format!(
              "trigger invocation timed out after {}ms",
              budget.as_millis()
            )
            .into();
            vec![
              TriggerOutcome::Retry {
                code: Box::from("TIMEOUT"),
                msg,
              };
              event_li.len()
            ]
          }
          InvokeRace::Cancelled => {
            for ((claim, mut item), event) in pair_li.into_iter().zip(event_li) {
              item.event = event;
              self
                .outbox
                .reschedule(&claim, now_ms, item.event.attempt)
                .await?;
              stats.cancelled += 1;
            }
            return Ok(());
          }
        };
        let batch_len = event_li.len();
        let outcome_cnt = outcome_li.len();
        let mut outcome_iter = outcome_li.into_iter();
        for ((claim, mut item), event) in pair_li.into_iter().zip(event_li) {
          item.event = event;
          let outcome = outcome_iter
            .next()
            .unwrap_or_else(|| TriggerOutcome::Retry {
              code: Box::from("BATCH_SHORT_REPLY"),
              msg: format!(
                "invoker returned {} outcomes for {} events",
                outcome_cnt, batch_len
              )
              .into(),
            });
          self
            .apply_outcome(now_ms, claim, item, outcome, stats)
            .await?;
        }
      }
    }
    Ok(())
  }

  fn retry_delay_ms(&self, event_id: u64, attempt: u32, now_ms: u64, base_ms: u64) -> u64 {
    if base_ms == 0 {
      return 0;
    }
    let base_us = base_ms.saturating_mul(1_000);
    let ceiling_us = ExpBackoff::new(base_us, u64::MAX, 10).ceiling_us(attempt.saturating_sub(1));
    let seed = event_id ^ u64::from(attempt).rotate_left(29) ^ now_ms.rotate_left(47);
    let delay_us = bps_jitter_us(ceiling_us, self.backoff_jitter_bps, seed);
    (delay_us / 1_000).max(1)
  }

  async fn apply_outcome(
    &self,
    now_ms: u64,
    claim: OutboxClaim,
    item: OutboxItem,
    outcome: TriggerOutcome,
    stats: &mut DispatchStats,
  ) -> TriggerResult<()> {
    let (retryable, err_code, err_msg) = match outcome {
      TriggerOutcome::Ack => {
        self.outbox.ack(&claim).await?;
        stats.delivered += 1;
        return Ok(());
      }
      TriggerOutcome::Retry { code, msg } => (true, code, msg),
      TriggerOutcome::Reject { code, msg } => (false, code, msg),
    };

    if retryable && item.event.attempt < item.max_attempts {
      let delay = self.retry_delay_ms(
        item.event.event_id,
        item.event.attempt,
        now_ms,
        item.base_backoff_ms,
      );
      let next_ms = now_ms.saturating_add(delay);
      self
        .outbox
        .reschedule(&claim, next_ms, item.event.attempt + 1)
        .await?;
      stats.retried += 1;
      return Ok(());
    }

    if item.is_alert_rule {
      self.outbox.ack(&claim).await?;
      stats.terminal_failed += 1;
      stats.alert_loop_suppressed += 1;
      return Ok(());
    }

    let rec = ErrorRecord {
      event_id: item.event.event_id,
      tenant_id: item.tenant_id,
      target_path: format!("/{}", item.target_path.module).into(),
      err_code,
      err_msg,
      ts: item.event.ts,
      attempt: item.event.attempt,
    };
    let handled = self
      .outbox
      .complete_terminal_with_hop(&claim, &rec, item.event.hop_depth)
      .await?;
    if !handled {
      self
        .err_sink
        .record_error(rec)
        .await
        .map_err(|err| TriggerErr::Store(format!("error sink write failed: {err}").into()))?;
      self.outbox.ack(&claim).await?;
    }
    stats.terminal_failed += 1;
    Ok(())
  }
}

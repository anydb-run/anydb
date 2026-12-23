//! Zero-HTTP in-process trigger dispatcher with O(B) grouping, strict batching, and error ordering.

use anydb_spi_type::{EngineId, TenantId};
use std::{future::Future, mem};

use anydb_spi_worker::{ErrorRecord, ErrorSink, FnPath, TriggerEvent, TriggerOutcome};
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{TriggerErr, TriggerResult},
  outbox::{OutboxClaim, OutboxItem, TriggerOutbox},
};

const DEFAULT_LEASE_MS: u64 = 30_000;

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
}

/// Per-core `!Send` asynchronous outbox dispatcher.
pub struct TriggerDispatcher<O, I, E> {
  outbox: O,
  invoker: I,
  err_sink: E,
  lease_ms: u64,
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
    }
  }

  /// Overrides the lease duration in milliseconds acquired on each claimed item.
  #[must_use]
  pub const fn with_lease_ms(mut self, lease_ms: u64) -> Self {
    self.lease_ms = lease_ms;
    self
  }

  /// Returns the earliest scheduled outbox timestamp for event-driven timers.
  pub async fn next_due_ms(&self) -> TriggerResult<Option<u64>> {
    self.outbox.next_due_ms().await
  }

  /// Dispatches up to `max_inflight` ready items due at or before `now_ms`.
  ///
  /// Ready events targeting the same [`FnPath`] are grouped through an `ihash`
  /// map in O(B) and moved into one [`WorkerInvoker::invoke_trigger_batch`]
  /// call without cloning payloads.
  pub async fn dispatch_once(
    &self,
    now_ms: u64,
    max_inflight: usize,
  ) -> TriggerResult<DispatchStats> {
    type ClaimGroup = (FnPath, Vec<(OutboxClaim, OutboxItem)>);
    let candidate_li = self.outbox.poll_ready(now_ms, max_inflight).await?;
    let mut group_idx_map: HashMap<FnPath, usize> = HashMap::new();
    let mut group_li: Vec<ClaimGroup> = Vec::new();
    let mut polled = 0usize;
    for item in candidate_li {
      let Some(claim) = self.outbox.claim(&item, now_ms, self.lease_ms).await? else {
        continue;
      };
      polled += 1;
      if let Some(&idx) = group_idx_map.get(&item.target_path) {
        group_li[idx].1.push((claim, item));
      } else {
        let idx = group_li.len();
        let path = item.target_path.clone();
        group_idx_map.insert(path.clone(), idx);
        group_li.push((path, vec![(claim, item)]));
      }
    }

    let mut stats = DispatchStats {
      polled,
      ..DispatchStats::default()
    };

    let mut group_iter = group_li.into_iter();
    while let Some((path, group)) = group_iter.next() {
      if group.len() == 1 {
        let Some((claim, item)) = group.into_iter().next() else {
          continue;
        };
        let outcome = self.invoker.invoke_trigger(&path, &item.event).await;
        if let Err(err) = self
          .apply_outcome(now_ms, claim, item, outcome, &mut stats)
          .await
        {
          for (_, rem_group) in group_iter {
            for (rem_claim, _) in rem_group {
              self.outbox.release(&rem_claim);
            }
          }
          return Err(err);
        }
        continue;
      }
      let mut pair_li = group;
      let mut event_li = Vec::with_capacity(pair_li.len());
      for (_, item) in &mut pair_li {
        event_li.push(event_take(item));
      }
      let outcome_li = self.invoker.invoke_trigger_batch(&path, &event_li).await;
      stats.batch_call_cnt += 1;
      let outcome_cnt = outcome_li.len();
      let mut outcome_iter = outcome_li.into_iter();
      let mut pair_iter = pair_li.into_iter().zip(event_li);
      while let Some(((claim, mut item), event)) = pair_iter.next() {
        item.event = event;
        let outcome = outcome_iter
          .next()
          .unwrap_or_else(|| TriggerOutcome::Retry {
            code: Box::from("BATCH_SHORT_REPLY"),
            msg: format!(
              "invoker returned {} outcomes for {} events",
              outcome_cnt, stats.polled
            )
            .into(),
          });
        if let Err(err) = self
          .apply_outcome(now_ms, claim, item, outcome, &mut stats)
          .await
        {
          for ((rem_claim, _), _) in pair_iter {
            self.outbox.release(&rem_claim);
          }
          for (_, rem_group) in group_iter {
            for (rem_claim, _) in rem_group {
              self.outbox.release(&rem_claim);
            }
          }
          return Err(err);
        }
      }
    }

    Ok(stats)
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
        if let Err(err) = self.outbox.ack(&claim).await {
          self.outbox.release(&claim);
          return Err(err);
        }
        stats.delivered += 1;
        return Ok(());
      }
      TriggerOutcome::Retry { code, msg } => (true, code, msg),
      TriggerOutcome::Reject { code, msg } => (false, code, msg),
    };

    if retryable && item.event.attempt < item.max_retry {
      let shift = item.event.attempt.saturating_sub(1).min(10);
      let delay = item.base_backoff_ms.saturating_mul(1_u64 << shift);
      let next_ms = now_ms.saturating_add(delay);
      if let Err(err) = self
        .outbox
        .reschedule(&claim, &item, next_ms, item.event.attempt + 1)
        .await
      {
        self.outbox.release(&claim);
        return Err(err);
      }
      stats.retried += 1;
      return Ok(());
    }

    if item.is_alert_rule {
      if let Err(err) = self.outbox.ack(&claim).await {
        self.outbox.release(&claim);
        return Err(err);
      }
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
    let handled = match self.outbox.complete_terminal(&claim, &rec).await {
      Ok(handled) => handled,
      Err(err) => {
        self.outbox.release(&claim);
        return Err(err);
      }
    };
    if !handled {
      if let Err(err) = self.err_sink.record_error(rec).await {
        self.outbox.release(&claim);
        return Err(TriggerErr::Store(
          format!("error sink write failed: {err}").into(),
        ));
      }
      if let Err(err) = self.outbox.ack(&claim).await {
        self.outbox.release(&claim);
        return Err(err);
      }
    }
    stats.terminal_failed += 1;
    Ok(())
  }
}

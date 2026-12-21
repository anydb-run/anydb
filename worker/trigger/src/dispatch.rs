//! Asynchronous webhook-style trigger dispatcher with exponential backoff and loop guard.

use std::future::Future;

use anydb_worker_spi::{
  ErrorRecord, ErrorSink, FnPath, HeaderItem, TriggerSource, WorkerErr, WorkerMethod, WorkerReq,
  WorkerRes, WorkerResult,
};

use crate::{error::TriggerResult, outbox::TriggerOutbox};

/// Target worker runtime invoker bound to each trigger dispatcher.
pub trait WorkerInvoker {
  /// Invokes the worker function addressed by `path` with an internal HTTP request.
  fn invoke(&self, path: &FnPath, req: WorkerReq) -> impl Future<Output = WorkerResult<WorkerRes>>;
}

/// Summary counters returned by one [`TriggerDispatcher::dispatch_once`] pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DispatchStats {
  /// Ready outbox items polled.
  pub polled: usize,
  /// Items delivered with HTTP 2xx status.
  pub delivered: usize,
  /// Retryable items rescheduled with exponential backoff.
  pub retried: usize,
  /// Items terminally acknowledged after error or retry exhaustion.
  pub terminal_failed: usize,
  /// Terminal alert-rule failures suppressed from `ErrorSink` to avoid infinite recursion.
  pub alert_loop_suppressed: usize,
}

/// Per-core `!Send` asynchronous outbox dispatcher.
pub struct TriggerDispatcher<O, I, E> {
  outbox: O,
  invoker: I,
  err_sink: E,
}

impl<O: TriggerOutbox, I: WorkerInvoker, E: ErrorSink> TriggerDispatcher<O, I, E> {
  /// Creates a dispatcher wired to outbox, worker invoker, and summary error sink.
  pub fn new(outbox: O, invoker: I, err_sink: E) -> Self {
    Self {
      outbox,
      invoker,
      err_sink,
    }
  }

  /// Dispatches up to `max_inflight` ready items due at or before `now_ms`.
  pub async fn dispatch_once(
    &self,
    now_ms: u64,
    max_inflight: usize,
  ) -> TriggerResult<DispatchStats> {
    let item_li = self.outbox.poll_ready(now_ms, max_inflight).await?;
    let mut stats = DispatchStats {
      polled: item_li.len(),
      ..DispatchStats::default()
    };

    for item in item_li {
      let req = WorkerReq {
        method: WorkerMethod::Post,
        url: item.target_path.sub_path.clone(),
        header_li: vec![
          HeaderItem::new("x-anydb-event-id", item.event.event_id.to_string()),
          HeaderItem::new("x-anydb-source", source_label(item.event.source)),
          HeaderItem::new("x-anydb-source-path", item.event.source_path.as_ref()),
          HeaderItem::new("x-anydb-event-kind", item.event.event_kind.as_ref()),
          HeaderItem::new("x-anydb-hlc-ms", item.event.ts.physical_ms.to_string()),
          HeaderItem::new("x-anydb-attempt", item.event.attempt.to_string()),
        ],
        body: item.event.payload.clone(),
      };

      let outcome = self.invoker.invoke(&item.target_path, req).await;
      let (retryable, err_code, err_msg) = match outcome {
        Ok(res) if (200..300).contains(&res.status) => {
          self.outbox.ack(&item).await?;
          stats.delivered += 1;
          continue;
        }
        Ok(res) if res.status >= 500 => (
          true,
          format!("HTTP_{}", res.status),
          format!("worker returned status {}", res.status),
        ),
        Ok(res) => (
          false,
          format!("HTTP_{}", res.status),
          format!("worker rejected request with status {}", res.status),
        ),
        Err(WorkerErr::Timeout) => (
          true,
          String::from("TIMEOUT"),
          String::from("worker invocation timed out"),
        ),
        Err(WorkerErr::Io(msg)) => (true, String::from("IO"), msg.into_string()),
        Err(other) => (false, String::from("WORKER_ERR"), other.to_string()),
      };

      if retryable && item.event.attempt < item.max_retry {
        let shift = item.event.attempt.saturating_sub(1).min(10);
        let delay = item.base_backoff_ms.saturating_mul(1_u64 << shift);
        let next_ms = now_ms.saturating_add(delay);
        self
          .outbox
          .reschedule(&item, next_ms, item.event.attempt + 1)
          .await?;
        stats.retried += 1;
      } else {
        self.outbox.ack(&item).await?;
        stats.terminal_failed += 1;
        if item.is_alert_rule {
          stats.alert_loop_suppressed += 1;
        } else {
          let _ = self
            .err_sink
            .record_error(ErrorRecord {
              event_id: item.event.event_id,
              tenant_id: item.tenant_id,
              target_path: format!("/{}", item.target_path.module).into(),
              err_code: err_code.into_boxed_str(),
              err_msg: err_msg.into_boxed_str(),
              ts: item.event.ts,
              attempt: item.event.attempt,
            })
            .await;
        }
      }
    }

    Ok(stats)
  }
}

fn source_label(src: TriggerSource) -> &'static str {
  match src {
    TriggerSource::Pg => "pg",
    TriggerSource::Kv => "kv",
    TriggerSource::Cron => "cron",
    TriggerSource::Manual => "manual",
  }
}

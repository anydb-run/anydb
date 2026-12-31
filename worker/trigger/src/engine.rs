//! Generic `WorkerEngine` + `WorkerHost` + `BundleLoader` trigger invoker adapter.

use std::{cell::RefCell, slice::from_ref};

use anydb_spi_worker::{
  BundleLoader, FnPath, TriggerEvent, TriggerOutcome, WorkerEngine, WorkerHost,
};

use crate::dispatch::WorkerInvoker;

/// Per-core adapter invoking engine trigger batches for one loaded worker bundle.
pub struct EngineInvoker<E, H, L> {
  engine: RefCell<Option<E>>,
  host: H,
  loader: L,
}

impl<E, H, L> EngineInvoker<E, H, L> {
  /// Constructs an invoker owning one per-core engine, host bridge, and bundle loader.
  pub fn new(engine: E, host: H, loader: L) -> Self {
    Self {
      engine: RefCell::new(Some(engine)),
      host,
      loader,
    }
  }
}

struct EngineSlotGuard<'a, E> {
  slot: &'a RefCell<Option<E>>,
  engine: Option<E>,
}

impl<E> Drop for EngineSlotGuard<'_, E> {
  fn drop(&mut self) {
    if let Some(engine) = self.engine.take() {
      *self.slot.borrow_mut() = Some(engine);
    }
  }
}

impl<E, H, L> EngineInvoker<E, H, L>
where
  E: WorkerEngine,
  H: WorkerHost,
  L: BundleLoader,
{
  async fn run_batch(&self, path: &FnPath, event_li: &[TriggerEvent]) -> Vec<TriggerOutcome> {
    let bundle = match self.loader.load_bundle(path).await {
      Ok(bundle) => bundle,
      Err(err) => {
        return vec![
          TriggerOutcome::Retry {
            code: Box::from("BUNDLE_LOAD_FAILED"),
            msg: err.to_string().into(),
          };
          event_li.len()
        ];
      }
    };
    let mut guard = EngineSlotGuard {
      slot: &self.engine,
      engine: self.engine.borrow_mut().take(),
    };
    let Some(engine_ref) = guard.engine.as_mut() else {
      return vec![
        TriggerOutcome::Retry {
          code: Box::from("ENGINE_BUSY"),
          msg: Box::from("engine handle unavailable"),
        };
        event_li.len()
      ];
    };
    let res = engine_ref
      .call_trigger_batch(&bundle, event_li, &self.host)
      .await;
    drop(guard);
    match res {
      Ok(outcome_li) => outcome_li,
      Err(err) => vec![
        TriggerOutcome::Retry {
          code: Box::from("ENGINE_ERROR"),
          msg: err.to_string().into(),
        };
        event_li.len()
      ],
    }
  }
}

impl<E, H, L> WorkerInvoker for EngineInvoker<E, H, L>
where
  E: WorkerEngine,
  H: WorkerHost,
  L: BundleLoader,
{
  async fn invoke_trigger(&self, path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
    let mut out_li = self.run_batch(path, from_ref(event)).await;
    if out_li.is_empty() {
      return TriggerOutcome::Retry {
        code: Box::from("EMPTY_REPLY"),
        msg: Box::from("engine returned no trigger outcome"),
      };
    }
    out_li.remove(0)
  }

  async fn invoke_trigger_batch(
    &self,
    path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> Vec<TriggerOutcome> {
    self.run_batch(path, event_li).await
  }
}

//! Trigger descriptors and trigger firing entry points.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_trigger::Action;
use ihash::HashMap;

use super::*;

thread_local! {
  /// Recursion guards shared by every trigger invocation of one session.
  ///
  /// A nested statement that fires a trigger again reuses the same depth
  /// counter, so `54001` protects the reactor stack across the whole call tree.
  static SESSION_STACK: RefCell<HashMap<u64, Rc<StackGuard>>> = RefCell::new(HashMap::default());
}

/// Returns the shared recursion guard of one session.
fn session_stack(tier2_id: u64) -> Rc<StackGuard> {
  SESSION_STACK.with(|map| {
    Rc::clone(
      map
        .borrow_mut()
        .entry(tier2_id)
        .or_insert_with(|| Rc::new(StackGuard::new(DEFAULT_MAX_STACK_DEPTH))),
    )
  })
}

/// Releases the recursion guard of one closed session.
///
/// The stack map is keyed by a monotonically allocated session id, so an entry
/// left behind would only leak one guard per connection and could never be
/// reclaimed by a later session.
pub(super) fn forget_session(tier2_id: u64) {
  SESSION_STACK.with(|map| {
    map.borrow_mut().remove(&tier2_id);
  });
}

impl<B: KvClient> Tier2State<B> {
  /// Registers one trigger, replacing a same-named descriptor.
  ///
  /// # Errors
  ///
  /// Returns the descriptor validation failure.
  pub fn register_trigger(&self, table_id: u64, meta: TriggerMeta) -> Result<(), String> {
    meta.validate().map_err(|err| err.to_string())?;
    let mut map = self.trigger_map.borrow_mut();
    let entry = map.entry(table_id).or_default();
    entry.retain(|item| item.name != meta.name);
    entry.push(meta);
    Ok(())
  }

  /// Removes one trigger definition.
  pub fn drop_trigger(&self, table_id: u64, name: &str) -> bool {
    let mut map = self.trigger_map.borrow_mut();
    let Some(entry) = map.get_mut(&table_id) else {
      return false;
    };
    let before = entry.len();
    entry.retain(|item| item.name.as_str() != name);
    before != entry.len()
  }

  /// Drops every in-memory trigger definition owned by `table_id`.
  pub fn drop_table_trigger(&self, table_id: u64) {
    self.trigger_map.borrow_mut().remove(&table_id);
  }

  /// Whether one table has any trigger.
  pub fn has_trigger(&self, table_id: u64) -> bool {
    self
      .trigger_map
      .borrow()
      .get(&table_id)
      .is_some_and(|entry| !entry.is_empty())
  }

  /// Fires one statement-trigger phase once against `host`.
  async fn fire_statement_once(&self, fire: StatementFire<'_, B>) -> Result<u64, Tier2Error> {
    let StatementFire {
      set,
      meta,
      event,
      timing,
      host,
      capture,
      spill,
      abort,
      budget,
    } = fire;
    let stack = session_stack(host.tier2_id);
    let mut trig_host = TriggerHostImpl {
      func_li: &self.func_map,
      host,
      part_map: &self.part_map,
      meta,
      fired: 0,
      abort: Some(abort.clone()),
      budget,
    };
    let mut runner = TriggerRunner::<_, _, PgDialect>::new(
      meta,
      set,
      &mut trig_host,
      spill,
      &stack,
      ReplRole::Origin,
    )
    .with_abort(abort.clone());
    runner
      .fire_statement(timing, event, &[], capture)
      .await
      .map_err(trigger_host_error)?;
    Ok(trig_host.fired)
  }

  /// Fires statement triggers of `event` and `timing` against `host`.
  pub(crate) async fn fire_statement_with_host(
    &self,
    req: StmtTriggerReq<'_, B>,
  ) -> Result<u64, Tier2Error> {
    let StmtTriggerReq {
      table_id,
      meta,
      event,
      timing,
      host,
      capture,
      spill,
      engine,
      budget,
      abort,
    } = req;
    let trigger_li = self
      .trigger_map
      .borrow()
      .get(&table_id)
      .cloned()
      .unwrap_or_default();
    if trigger_li.is_empty() {
      return Ok(0);
    }
    let set = TriggerSet::new(trigger_li).map_err(|err| Tier2Error::message(err.to_string()))?;
    let seq = Rc::clone(&host.sequence);
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&seq));
    loop {
      let notice_cnt = host.notice_li.len();
      host.push_live_sp().await.map_err(Tier2Error::from_pl)?;
      // The savepoint discards the whole phase, so rerunning every trigger in
      // it cannot duplicate an earlier trigger's staged writes.
      let attempt = self
        .fire_statement_once(StatementFire {
          set: &set,
          meta,
          event,
          timing,
          host,
          capture: capture.as_deref(),
          spill: &mut *spill,
          abort,
          budget,
        })
        .await;
      match attempt {
        Ok(fired) => {
          host.release_live_sp().await.map_err(Tier2Error::from_pl)?;
          return Ok(fired);
        }
        Err(err) => {
          host.rollback_live_sp().await.map_err(Tier2Error::from_pl)?;
          host.notice_li.truncate(notice_cnt);
          if !matches!(err, Tier2Error::SequenceRefill) {
            return Err(err);
          }
          if let Err(refill) = engine.refill_sequence_pending_for(&seq, budget).await {
            return Err(Tier2Error::message(refill.to_string()));
          }
          seq.borrow_mut().reset_eval_cursor();
        }
      }
    }
  }

  /// Fires `BEFORE INSERT` / `BEFORE UPDATE` row triggers and returns the [`RowAction`].
  pub(crate) async fn fire_before_row(
    &self,
    req: BeforeRowReq<'_, B>,
  ) -> Result<RowAction, Tier2Error> {
    let BeforeRowReq {
      table_id,
      meta,
      event,
      old,
      new,
      target_col_li,
      host,
      engine,
      budget,
      abort,
    } = req;
    let trigger_li = self
      .trigger_map
      .borrow()
      .get(&table_id)
      .cloned()
      .unwrap_or_default();
    let has_trigger = !trigger_li.is_empty();
    let set = TriggerSet::new(trigger_li).map_err(|err| Tier2Error::message(err.to_string()))?;
    let seq = Rc::clone(&host.sequence);
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&seq));
    loop {
      let notice_cnt = host.notice_li.len();
      host.push_live_sp().await.map_err(Tier2Error::from_pl)?;
      let stack = session_stack(host.tier2_id);
      let attempt = if !has_trigger {
        if event == Event::Delete {
          Ok(RowAction::proceed(
            RowImage::new(Vec::new()),
            Vec::new(),
            Vec::new(),
            None,
          ))
        } else {
          let mut img = new.clone();
          recompute_generated_with_host(meta, &mut img, host)
            .map(|()| RowAction::proceed(img, target_col_li.to_vec(), Vec::new(), None))
        }
      } else if event == Event::Delete {
        let Some(old_img) = old else {
          return Err(Tier2Error::message("DELETE requires an OLD row image"));
        };
        let mut trig_host = TriggerHostImpl {
          func_li: &self.func_map,
          host,
          part_map: &self.part_map,
          meta,
          fired: 0,
          abort: Some(abort.clone()),
          budget,
        };
        let mut spill = HioSpill::default();
        let mut runner = TriggerRunner::<_, _, PgDialect>::new(
          meta,
          &set,
          &mut trig_host,
          &mut spill,
          &stack,
          ReplRole::Origin,
        )
        .with_abort(abort.clone());
        runner
          .before_delete(old_img)
          .await
          .map(|action| match action {
            Action::Skip => RowAction::skip(),
            Action::Continue | Action::Proceed(_) => {
              RowAction::proceed(RowImage::new(Vec::new()), Vec::new(), Vec::new(), None)
            }
          })
          .map_err(trigger_host_error)
      } else {
        let mut trig_host = TriggerHostImpl {
          func_li: &self.func_map,
          host,
          part_map: &self.part_map,
          meta,
          fired: 0,
          abort: Some(abort.clone()),
          budget,
        };
        let mut spill = HioSpill::default();
        let mut runner = TriggerRunner::<_, _, PgDialect>::new(
          meta,
          &set,
          &mut trig_host,
          &mut spill,
          &stack,
          ReplRole::Origin,
        )
        .with_abort(abort.clone());
        runner
          .before_row(event, old, new.clone(), target_col_li)
          .await
          .map_err(trigger_host_error)
      };
      match attempt {
        Ok(action) => {
          host.release_live_sp().await.map_err(Tier2Error::from_pl)?;
          return Ok(action);
        }
        Err(err) => {
          host.rollback_live_sp().await.map_err(Tier2Error::from_pl)?;
          host.notice_li.truncate(notice_cnt);
          if !matches!(err, Tier2Error::SequenceRefill) {
            return Err(err);
          }
          if let Err(refill) = engine.refill_sequence_pending_for(&seq, budget).await {
            return Err(Tier2Error::message(refill.to_string()));
          }
          seq.borrow_mut().reset_eval_cursor();
        }
      }
    }
  }

  /// Fires `AFTER` row triggers for an affected tuple.
  pub(crate) async fn fire_after_row(&self, req: AfterRowReq<'_, B>) -> Result<(), Tier2Error> {
    let AfterRowReq {
      table_id,
      meta,
      event,
      old,
      new,
      target_col_li,
      host,
      capture,
      spill,
      engine,
      budget,
      abort,
    } = req;
    let trigger_li = self
      .trigger_map
      .borrow()
      .get(&table_id)
      .cloned()
      .unwrap_or_default();
    if trigger_li.is_empty() {
      return Ok(());
    }
    let set = TriggerSet::new(trigger_li).map_err(|err| Tier2Error::message(err.to_string()))?;
    let seq = Rc::clone(&host.sequence);
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&seq));
    loop {
      let notice_cnt = host.notice_li.len();
      host.push_live_sp().await.map_err(Tier2Error::from_pl)?;
      let attempt = {
        let stack = session_stack(host.tier2_id);
        let mut trig_host = TriggerHostImpl {
          func_li: &self.func_map,
          host,
          part_map: &self.part_map,
          meta,
          fired: 0,
          abort: Some(abort.clone()),
          budget,
        };
        let mut runner = TriggerRunner::<_, _, PgDialect>::new(
          meta,
          &set,
          &mut trig_host,
          &mut *spill,
          &stack,
          ReplRole::Origin,
        )
        .with_abort(abort.clone());
        runner
          .after_row(event, old, new, target_col_li, capture.as_deref())
          .await
          .map_err(trigger_host_error)
      };
      match attempt {
        Ok(()) => {
          host.release_live_sp().await.map_err(Tier2Error::from_pl)?;
          return Ok(());
        }
        Err(err) => {
          host.rollback_live_sp().await.map_err(Tier2Error::from_pl)?;
          host.notice_li.truncate(notice_cnt);
          if !matches!(err, Tier2Error::SequenceRefill) {
            return Err(err);
          }
          if let Err(refill) = engine.refill_sequence_pending_for(&seq, budget).await {
            return Err(Tier2Error::message(refill.to_string()));
          }
          seq.borrow_mut().reset_eval_cursor();
        }
      }
    }
  }

  /// Captures one affected row's `OLD`/`NEW` image into `capture` for transition tables.
  ///
  /// `spill` is owned by the statement so sealed segments stay readable when
  /// the statement trigger later replays the transition tables.
  pub(crate) async fn capture_transition_row(
    capture: &mut TransitionCapture,
    spill: &mut HioSpill,
    old: Option<RowImage>,
    new: Option<RowImage>,
  ) -> Result<(), String> {
    if let Some(row) = old {
      capture
        .push_old(spill, row)
        .await
        .map_err(|err| err.to_string())?;
    }
    if let Some(row) = new {
      capture
        .push_new(spill, row)
        .await
        .map_err(|err| err.to_string())?;
    }
    Ok(())
  }
}

impl<B: KvClient> Tier2State<B> {
  /// Number of triggers registered on one table.
  pub fn trigger_cnt(&self, table_id: u64) -> usize {
    self.trigger_map.borrow().get(&table_id).map_or(0, Vec::len)
  }

  /// Every registered trigger paired with its logical table id, in stable order.
  pub fn trigger_snapshot_li(&self) -> Vec<(u64, TriggerMeta)> {
    let mut out_li = Vec::new();
    for (table_id, entry) in self.trigger_map.borrow().iter() {
      for trigger in entry {
        out_li.push((*table_id, trigger.clone()));
      }
    }
    out_li.sort_by(|left, right| {
      left
        .0
        .cmp(&right.0)
        .then_with(|| left.1.name.as_str().cmp(right.1.name.as_str()))
    });
    out_li
  }
}

/// Trigger constructor with optional `WHEN` expression and transition aliases.
pub(crate) struct TriggerSpec<'a> {
  pub name: &'a str,
  pub timing: Timing,
  pub level: Level,
  pub event_li: &'a [Event],
  pub function: &'a str,
  pub when_expr: Option<String>,
  pub old_table: Option<String>,
  pub new_table: Option<String>,
}

/// Validates and builds a [`TriggerMeta`] from [`TriggerSpec`].
pub(crate) fn build_trigger_spec(spec: TriggerSpec<'_>) -> Result<TriggerMeta, String> {
  let mut event_set = EventSet::EMPTY;
  for event in spec.event_li {
    event_set = event_set.union(EventSet::single(*event));
  }
  let meta = TriggerMeta {
    name: LocalHipStr::from(spec.name),
    timing: spec.timing,
    level: spec.level,
    event_set,
    update_col_li: Vec::new(),
    when_expr: spec.when_expr.map(|expr| LocalHipStr::from(expr.as_str())),
    function: LocalHipStr::from(spec.function),
    arg_li: Vec::new(),
    enable: Enable::Origin,
    transition: TransitionName {
      old: spec.old_table.map(|name| LocalHipStr::from(name.as_str())),
      new: spec.new_table.map(|name| LocalHipStr::from(name.as_str())),
    },
  };
  meta
    .validate()
    .map_err(|err: EngineError| err.to_string())?;
  Ok(meta)
}

/// Trigger constructor used by `CREATE TRIGGER`.
///
/// # Errors
///
/// Returns the descriptor validation failure.
pub fn build_trigger(
  name: &str,
  timing: Timing,
  level: Level,
  event_li: &[Event],
  function: &str,
) -> Result<TriggerMeta, String> {
  build_trigger_spec(TriggerSpec {
    name,
    timing,
    level,
    event_li,
    function,
    when_expr: None,
    old_table: None,
    new_table: None,
  })
}

/// Type alias kept for call sites that map a trigger failure to a string.
pub type TriggerResult<T> = Result<T, TriggerError<Tier2Error>>;

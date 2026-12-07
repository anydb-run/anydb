//! Trigger descriptors and trigger firing entry points.

use super::*;

impl Tier2State {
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
  async fn fire_statement_once(&self, fire: StatementFire<'_>) -> Result<u64, Tier2Error> {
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
    let mut trig_host = TriggerHostImpl {
      func_li: &self.func_map,
      host,
      part_map: &self.part_map,
      meta,
      fired: 0,
      abort: Some(abort.clone()),
      budget,
    };
    let stack = StackGuard::new(DEFAULT_MAX_STACK_DEPTH);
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
    req: StmtTriggerReq<'_>,
  ) -> Result<u64, String> {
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
    let set = TriggerSet::new(trigger_li).map_err(|err| err.to_string())?;
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&engine.sequence));
    let outcome = loop {
      let notice_cnt = host.notice_li.len();
      host.push_savepoint().map_err(|err| err.to_string())?;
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
          host.release_savepoint().map_err(|err| err.to_string())?;
          break Ok(fired);
        }
        Err(err) => {
          host
            .rollback_savepoint()
            .map_err(|rollback| rollback.to_string())?;
          host.notice_li.truncate(notice_cnt);
          if !matches!(err, Tier2Error::SequenceRefill) {
            break Err(err);
          }
          if let Err(refill) = engine.refill_sequence_pending(budget).await {
            break Err(Tier2Error::message(refill.to_string()));
          }
          engine.sequence.borrow_mut().reset_eval_cursor();
        }
      }
    };
    outcome.map_err(|err| err.to_string())
  }

  /// Fires `BEFORE INSERT` / `BEFORE UPDATE` row triggers and returns the [`RowAction`].
  pub(crate) async fn fire_before_row(&self, req: BeforeRowReq<'_>) -> Result<RowAction, String> {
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
    let set = TriggerSet::new(trigger_li).map_err(|err| err.to_string())?;
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&engine.sequence));
    let outcome = loop {
      let notice_cnt = host.notice_li.len();
      host.push_savepoint().map_err(|err| err.to_string())?;
      let attempt = if !has_trigger {
        let mut img = new.clone();
        recompute_generated_with_host(meta, &mut img, host)
          .map(|()| RowAction::proceed(img, target_col_li.to_vec(), Vec::new(), None))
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
        let stack = StackGuard::new(DEFAULT_MAX_STACK_DEPTH);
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
          host.release_savepoint().map_err(|err| err.to_string())?;
          break Ok(action);
        }
        Err(err) => {
          host
            .rollback_savepoint()
            .map_err(|rollback| rollback.to_string())?;
          host.notice_li.truncate(notice_cnt);
          if !matches!(err, Tier2Error::SequenceRefill) {
            break Err(err);
          }
          if let Err(refill) = engine.refill_sequence_pending(budget).await {
            break Err(Tier2Error::message(refill.to_string()));
          }
          engine.sequence.borrow_mut().reset_eval_cursor();
        }
      }
    };
    outcome.map_err(|err| err.to_string())
  }

  /// Fires `AFTER` row triggers for an affected tuple.
  pub(crate) async fn fire_after_row(&self, req: AfterRowReq<'_>) -> Result<(), String> {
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
    let set = TriggerSet::new(trigger_li).map_err(|err| err.to_string())?;
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&engine.sequence));
    let outcome = loop {
      let notice_cnt = host.notice_li.len();
      host.push_savepoint().map_err(|err| err.to_string())?;
      let attempt = {
        let mut trig_host = TriggerHostImpl {
          func_li: &self.func_map,
          host,
          part_map: &self.part_map,
          meta,
          fired: 0,
          abort: Some(abort.clone()),
          budget,
        };
        let stack = StackGuard::new(DEFAULT_MAX_STACK_DEPTH);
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
          host.release_savepoint().map_err(|err| err.to_string())?;
          break Ok(());
        }
        Err(err) => {
          host
            .rollback_savepoint()
            .map_err(|rollback| rollback.to_string())?;
          host.notice_li.truncate(notice_cnt);
          if !matches!(err, Tier2Error::SequenceRefill) {
            break Err(err);
          }
          if let Err(refill) = engine.refill_sequence_pending(budget).await {
            break Err(Tier2Error::message(refill.to_string()));
          }
          engine.sequence.borrow_mut().reset_eval_cursor();
        }
      }
    };
    outcome.map_err(|err| err.to_string())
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

  /// Fires the statement triggers of one event and timing.
  ///
  /// The caller passes [`Timing::Before`] before executing the DML and
  /// [`Timing::After`] only after it succeeded, so each phase fires once.
  ///
  /// # Errors
  ///
  /// Returns the trigger-engine failure or a function-body failure.
  pub async fn fire_statement(
    &self,
    table_id: u64,
    meta: &TableMeta,
    event: Event,
    timing: Timing,
  ) -> Result<u64, String> {
    let trigger_li = self
      .trigger_map
      .borrow()
      .get(&table_id)
      .cloned()
      .unwrap_or_default();
    if trigger_li.is_empty() {
      return Ok(0);
    }
    let set = TriggerSet::new(trigger_li).map_err(|err| err.to_string())?;
    let mut host = PlSessionHost::empty();
    let mut spill = HioSpill::default();
    let abort = AbortSource::new().token();
    self
      .fire_statement_once(StatementFire {
        set: &set,
        meta,
        event,
        timing,
        host: &mut host,
        capture: None,
        spill: &mut spill,
        abort: &abort,
        budget: TimeoutBudget::empty(),
      })
      .await
      .map_err(|err| err.to_string())
  }
}

impl Tier2State {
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

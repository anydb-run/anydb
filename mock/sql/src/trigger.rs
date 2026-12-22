//! Deterministic in-memory mock implementation of [`TriggerHost`].

use anydb_spi_sql::{
  DEFAULT_MAX_TRIGGER_DEPTH, SqlErr, SqlResult, TriggerAction, TriggerEvent, TriggerHost,
  TriggerReplRole, TriggerRowCtx, TriggerTiming,
};
use anydb_spi_type::{OwnedDatum, TableId};
use ihash::{HashMap, HashMapExt};

/// Configured behavior for one named mock trigger.
#[derive(Debug, Clone, PartialEq)]
pub struct MockTriggerRule {
  /// Result returned by [`TriggerHost::eval_when`].
  pub when_result: bool,
  /// Row trigger action returned by [`TriggerHost::invoke_row`].
  pub action: TriggerAction,
  /// Optional nested row context dispatched to exercise the recursion depth guard.
  pub recurse_ctx: Option<Box<TriggerRowCtx>>,
  /// Optional error injected on invocation.
  pub error: Option<SqlErr>,
}

impl Default for MockTriggerRule {
  fn default() -> Self {
    Self {
      when_result: true,
      action: TriggerAction::Continue,
      recurse_ctx: None,
      error: None,
    }
  }
}

/// Recorded statement-level trigger invocation tuple.
pub type StmtTriggerRecord = (TableId, Box<str>, TriggerTiming, TriggerEvent, TriggerReplRole);

/// Deterministic per-core `!Send` mock trigger host with recursion depth guard.
#[derive(Debug)]
pub struct MockTriggerHost {
  rule_map: HashMap<Box<str>, MockTriggerRule>,
  max_depth: u32,
  /// Recorded `AFTER` row trigger invocations in firing order.
  pub after_record_li: Vec<TriggerRowCtx>,
  /// Recorded statement-level trigger invocations in firing order.
  pub stmt_record_li: Vec<StmtTriggerRecord>,
  /// Count of cooperative checkpoints executed.
  pub checkpoint_cnt: u64,
  /// Fault injection knob forcing [`TriggerHost::checkpoint`] to fail.
  pub fail_checkpoint: bool,
}

impl Default for MockTriggerHost {
  fn default() -> Self {
    Self::new(DEFAULT_MAX_TRIGGER_DEPTH)
  }
}

impl MockTriggerHost {
  /// Builds a mock trigger host enforcing `max_depth`.
  pub fn new(max_depth: u32) -> Self {
    Self {
      rule_map: HashMap::new(),
      max_depth,
      after_record_li: Vec::new(),
      stmt_record_li: Vec::new(),
      checkpoint_cnt: 0,
      fail_checkpoint: false,
    }
  }

  /// Registers or replaces a rule keyed by trigger name.
  pub fn register(&mut self, trigger_name: impl Into<Box<str>>, rule: MockTriggerRule) {
    self.rule_map.insert(trigger_name.into(), rule);
  }

  /// Dispatches a row trigger and follows any configured `recurse_ctx` chain with depth guarding.
  pub async fn dispatch_row(&mut self, initial: &TriggerRowCtx) -> SqlResult<TriggerAction> {
    let mut current = initial.clone();
    loop {
      let action = self.invoke_row(&current).await?;
      let next_ctx = self
        .rule_map
        .get(&current.trigger_name)
        .and_then(|rule| rule.recurse_ctx.clone());
      let Some(mut nested) = next_ctx else {
        return Ok(action);
      };
      nested.depth = current.depth.saturating_add(1);
      current = *nested;
    }
  }
}

impl TriggerHost for MockTriggerHost {
  fn max_depth(&self) -> u32 {
    self.max_depth
  }

  async fn eval_when(
    &mut self,
    expr: &str,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: Option<&[OwnedDatum]>,
  ) -> SqlResult<bool> {
    let trimmed = expr.trim();
    if trimmed.eq_ignore_ascii_case("false") {
      return Ok(false);
    }
    if trimmed.eq_ignore_ascii_case("true") {
      return Ok(true);
    }
    if let Some(rule) = self.rule_map.get(trimmed) {
      return Ok(rule.when_result);
    }
    Ok(true)
  }

  async fn invoke_row(&mut self, ctx: &TriggerRowCtx) -> SqlResult<TriggerAction> {
    if ctx.depth >= self.max_depth {
      return Err(SqlErr::TriggerDepth {
        depth: ctx.depth,
        limit: self.max_depth,
      });
    }

    let (action, injected_err) = match self.rule_map.get(&ctx.trigger_name) {
      Some(rule) => (rule.action.clone(), rule.error.clone()),
      None => (TriggerAction::Continue, None),
    };

    if let Some(err) = injected_err {
      return Err(err);
    }

    if ctx.timing == TriggerTiming::After {
      self.after_record_li.push(ctx.clone());
      return Ok(TriggerAction::Continue);
    }

    Ok(action)
  }

  async fn invoke_stmt(
    &mut self,
    table_id: TableId,
    trigger_name: &str,
    timing: TriggerTiming,
    event: TriggerEvent,
    role: TriggerReplRole,
  ) -> SqlResult<()> {
    if let Some(rule) = self.rule_map.get(trigger_name)
      && let Some(err) = &rule.error
    {
      return Err(err.clone());
    }
    self
      .stmt_record_li
      .push((table_id, trigger_name.into(), timing, event, role));
    Ok(())
  }

  async fn checkpoint(&mut self) -> SqlResult<()> {
    self.checkpoint_cnt += 1;
    if self.fail_checkpoint {
      return Err(SqlErr::TriggerFail("injected checkpoint failure".into()));
    }
    Ok(())
  }
}

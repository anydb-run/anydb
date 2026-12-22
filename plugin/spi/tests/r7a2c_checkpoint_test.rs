//! r7a2c: local plugin contexts observe abort and deadline state.

use std::time::{Duration, Instant};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_engine_spi::{PluginAbort, PluginHost};
use anydb_plugin_spi::LocalPluginCallCtx;
use hio_sync::AbortSource;

#[test]
fn local_plugin_context_observes_abort_token() {
  let source = AbortSource::new();
  let token = source.token();
  let ctx = LocalPluginCallCtx::new(None, Some(&token));
  assert!(!ctx.is_aborted());
  source.abort();
  assert!(ctx.is_aborted());
  assert!(ctx.is_request_aborted());
  assert_eq!(ctx.abort_reason(), Some(PluginAbort::User));
}

#[test]
fn local_plugin_context_observes_expired_deadline() {
  let past = Instant::now() - Duration::from_millis(1);
  let budget = TimeoutBudget::new(Some(past), None, None);
  let ctx = LocalPluginCallCtx::new(None, None).with_budget(budget);
  assert!(ctx.is_aborted());
  assert!(ctx.is_request_aborted());
  assert_eq!(
    ctx.abort_reason(),
    Some(PluginAbort::Timeout(TimeoutKind::Statement))
  );
  let kind = budget.expired_kind(Instant::now());
  assert_eq!(kind, Some(TimeoutKind::Statement));
}

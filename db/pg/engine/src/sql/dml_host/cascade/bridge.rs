use anydb_spi_tenant::TenantPlaneSpi;
use anydb_store::SqlTxnHandle;

use super::*;
use crate::sql::plane::IndexOverlayHandle;

/// Owned snapshot of `BridgeCtx` so trampoline-boxed cascade steps are `'static`
/// and execute at O(1) native stack depth.
pub(super) struct OwnedCascadeBridge<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  engine: Rc<EngineCtx<B, P>>,
  auth: SessionIdentity,
  outer_superuser: bool,
  login_role_name: Rc<str>,
  bypass_rls: bool,
  txn: SqlTxnHandle<B>,
  index_overlay: IndexOverlayHandle,
  overlay_empty: bool,
  explicit_txn: bool,
  txn_start_ts: u64,
  stmt_now_micro: i64,
  gin_pending: Rc<RefCell<GinPending>>,
  hnsw_pending: Rc<RefCell<HnswBuffer>>,
  fk_ref_cache: Rc<RefCell<FkRefCache>>,
  sequence: Rc<RefCell<SequenceState>>,
  catalog: Option<Rc<EmbedCatalog>>,
  after_trigger: Rc<RefCell<AfterTriggerState>>,
  guc: HashMap<String, String>,
  guc_update_li: Rc<RefCell<Vec<GucWrite>>>,
  budget: TimeoutBudget,
  lock_timeout_ms: u64,
  abort: AbortToken,
  backend_pid: i32,
  effect: Rc<RefCell<EvalEffect>>,
  listening_channel_li: Vec<String>,
  tier2_id: u64,
  trampoline: RoutineTrampoline,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> OwnedCascadeBridge<B, P> {
  pub(super) fn from_bridge(ctx: &BridgeCtx<'_, B, P>) -> Self {
    Self {
      engine: Rc::clone(&ctx.engine_rc),
      auth: ctx.auth.clone(),
      outer_superuser: ctx.outer_superuser,
      login_role_name: Rc::from(ctx.login_role_name),
      bypass_rls: ctx.bypass_rls,
      txn: ctx.txn.clone(),
      index_overlay: Rc::clone(ctx.index_overlay),
      overlay_empty: ctx.overlay_empty,
      explicit_txn: ctx.explicit_txn,
      txn_start_ts: ctx.txn_start_ts,
      stmt_now_micro: ctx.stmt_now_micro,
      gin_pending: Rc::clone(&ctx.gin_pending),
      hnsw_pending: Rc::clone(&ctx.hnsw_pending),
      fk_ref_cache: Rc::clone(&ctx.fk_ref_cache),
      sequence: Rc::clone(&ctx.sequence),
      catalog: ctx.catalog.clone(),
      after_trigger: Rc::clone(&ctx.after_trigger),
      guc: ctx.guc.clone(),
      guc_update_li: Rc::clone(&ctx.guc_update_li),
      budget: ctx.budget,
      lock_timeout_ms: ctx.lock_timeout_ms,
      abort: ctx.abort.clone(),
      backend_pid: ctx.backend_pid,
      effect: Rc::clone(&ctx.effect),
      listening_channel_li: ctx.listening_channel_li.clone(),
      tier2_id: ctx.tier2_id,
      trampoline: ctx.trampoline.clone(),
    }
  }

  pub(super) fn as_bridge(&self) -> BridgeCtx<'_, B, P> {
    BridgeCtx {
      engine: self.engine.as_ref(),
      engine_rc: Rc::clone(&self.engine),
      auth: &self.auth,
      outer_superuser: self.outer_superuser,
      login_role_name: &self.login_role_name,
      bypass_rls: self.bypass_rls,
      txn: self.txn.clone(),
      index_overlay: &self.index_overlay,
      overlay_empty: self.overlay_empty,
      explicit_txn: self.explicit_txn,
      txn_start_ts: self.txn_start_ts,
      stmt_now_micro: self.stmt_now_micro,
      gin_pending: Rc::clone(&self.gin_pending),
      hnsw_pending: Rc::clone(&self.hnsw_pending),
      fk_ref_cache: Rc::clone(&self.fk_ref_cache),
      sequence: Rc::clone(&self.sequence),
      gin_pushdown_ok: false,
      catalog: self.catalog.clone(),
      transition_table_map: None,
      after_trigger: Rc::clone(&self.after_trigger),
      guc: &self.guc,
      guc_update_li: Rc::clone(&self.guc_update_li),
      budget: self.budget,
      lock_timeout_ms: self.lock_timeout_ms,
      abort: &self.abort,
      backend_pid: self.backend_pid,
      usage_snapshot: OnceCell::new(),
      effect: Rc::clone(&self.effect),
      stale_schema: Cell::new(false),
      listening_channel_li: self.listening_channel_li.clone(),
      tier2_id: self.tier2_id,
      trampoline: self.trampoline.clone(),
    }
  }
}

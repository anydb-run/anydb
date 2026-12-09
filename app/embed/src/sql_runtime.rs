//! Protocol-neutral SQL runtime assembly shared by PG, MariaDB and Oracle.
//!
//! The three SQL front ends disagree on syntax and wire formats but share one
//! execution stack: dialect policy, expression evaluation, planning, code
//! generation, the routine VM, triggers, FTS, partitioning, index maintenance,
//! tuple keys and KV protocol assertions. [`SqlRuntimeEnv`] owns one handle of
//! each family, so enabling `mariadb` or `oracle` without PostgreSQL still
//! compiles the whole shared stack instead of a ghost dependency set.

use anydb_base::{ColId, EngineKind, IndexId, TenantId, TimeoutBudget};
use anydb_exec::{ExecContext, NoSysViewProvider};
use anydb_expr::CastContext;
use anydb_fts::DocStat;
use anydb_fts_core::{TsConfig, to_tsvector};
use anydb_gen::SqlWriter;
use anydb_index::IndexSpec;
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_partition::PartitionStrategy;
use anydb_plan::PlanCache;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::Ident;
use anydb_sql_vm::VarScope;
use anydb_trigger::{Event, Level, Timing};
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;
use ihash::{HashSet, HashSetExt};
use itoa::Buffer as ItoaBuffer;
use zmij::Buffer as ZmijBuffer;

/// Per-core SQL handles of one engine front end.
pub struct SqlRuntimeEnv<D: SqlDialect> {
  /// Execution context carrying deadlines, cancellation and spill budgets.
  pub exec: ExecContext<D, NoSysViewProvider>,
  /// Bounded prepared-plan cache.
  pub plan_cache: PlanCache<()>,
  /// SQL writer of the dialect.
  pub writer: SqlWriter<D>,
  /// Cast context used by shared expression rewriting.
  pub cast: CastContext,
  /// Text-search configuration.
  pub fts_cfg: TsConfig,
  /// Latest document statistics derived from the active text configuration.
  pub fts_stat: DocStat,
  /// Partition strategies declared by the current database.
  pub partition_li: Vec<PartitionStrategy>,
  /// Index descriptors maintained by the shared online maintainer.
  pub index_li: Vec<IndexSpec>,
  /// Routine variable scope of the active frame.
  pub routine_scope: VarScope,
  /// Trigger firing order of the current database.
  pub trigger_li: Vec<(Timing, Level, Event)>,
  /// Order-preserving tuple key buffer.
  pub key_buf: KeyBuf,
  /// KV assertion used by shared DML.
  pub assertion: Assertion,
  /// Identifier used by shared DDL rewriting.
  pub ident: Ident,
}

impl<D: SqlDialect> SqlRuntimeEnv<D> {
  /// Builds one idle SQL runtime for a worker core.
  #[must_use]
  pub fn new(work_mem: usize) -> Self {
    Self {
      exec: ExecContext::<D, NoSysViewProvider>::new_in(TimeoutBudget::empty())
        .with_work_mem(work_mem),
      plan_cache: PlanCache::new(64),
      writer: SqlWriter::new(),
      cast: CastContext::Explicit,
      fts_cfg: TsConfig::Auto,
      fts_stat: DocStat::default(),
      partition_li: vec![PartitionStrategy::Hash { modulus: 16 }],
      index_li: Vec::new(),
      routine_scope: VarScope::new(),
      trigger_li: vec![(Timing::After, Level::Row, Event::Insert)],
      key_buf: KeyBuf::new(),
      assertion: Assertion::None,
      ident: Ident::new("shared"),
    }
  }

  /// Registers one index descriptor for the shared maintainer.
  pub fn add_index(&mut self, tenant_id: TenantId, index_id: IndexId) {
    self.index_li.push(IndexSpec::new(
      tenant_id,
      0,
      None,
      index_id,
      Vec::<ColId>::new(),
    ));
  }

  /// Tokenizes `text` and refreshes the resident document statistics.
  pub fn refresh_fts(&mut self, text: &str) -> &DocStat {
    self.fts_stat = DocStat::from_vector(&to_tsvector(text, self.fts_cfg));
    &self.fts_stat
  }

  /// Renders one integer and one finite float through the shared formatters.
  #[must_use]
  pub fn render_number_li(&self, int: i64, float: f64) -> (String, String) {
    let mut int_buffer = ItoaBuffer::new();
    let int_text = String::from(int_buffer.format(int));
    let mut float_buffer = ZmijBuffer::new();
    let float_text = String::from(float_buffer.format_finite(float));
    (int_text, float_text)
  }

  /// Canonical dialect name used by diagnostics.
  #[must_use]
  pub fn dialect_name(&self) -> LocalHipStr<'static> {
    LocalHipStr::from(D::KIND.as_str())
  }

  /// Deduplicated set of engines enabled for one deployment.
  #[must_use]
  pub fn enabled_engine_set(kind_li: &[EngineKind]) -> HashSet<EngineKind> {
    let mut out = HashSet::new();
    for &kind in kind_li {
      out.insert(kind);
    }
    out
  }
}

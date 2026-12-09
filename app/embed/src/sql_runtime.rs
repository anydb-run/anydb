//! Protocol-neutral SQL runtime assembly shared by PG, MariaDB and Oracle.
//!
//! The three SQL front ends disagree on syntax and wire formats but share one
//! protocol-independent base: the execution context, text-search configuration
//! and order-preserving tuple key buffer. [`SqlRuntimeEnv`] owns exactly those
//! handles and exposes the FTS and partition utilities every dialect needs, so
//! enabling `mariadb` or `oracle` without PostgreSQL still compiles a real
//! runtime instead of a ghost dependency set.

use core::num::NonZeroU32;

use anydb_base::TimeoutBudget;
use anydb_exec::{ExecContext, NoSysViewProvider};
use anydb_fts::DocStat;
use anydb_fts_core::{TsConfig, to_tsvector};
use anydb_partition::{PartBound, PartValue, PartitionStrategy, hash_remainder};
use anydb_sql_dialect::SqlDialect;
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;

/// Per-core SQL handles of one engine front end.
pub struct SqlRuntimeEnv<D: SqlDialect> {
  /// Execution context carrying deadlines, cancellation and spill budgets.
  pub exec: ExecContext<D, NoSysViewProvider>,
  /// Text-search configuration of the active database.
  pub fts_cfg: TsConfig,
  /// Order-preserving tuple key buffer.
  pub key_buf: KeyBuf,
}

impl<D: SqlDialect> SqlRuntimeEnv<D> {
  /// Builds one idle SQL runtime for a worker core.
  ///
  /// No statement, plan or catalog state is fabricated here: the context starts
  /// empty and every dialect fills it from its own catalog snapshot.
  #[must_use]
  pub fn new(work_mem: usize) -> Self {
    Self {
      exec: ExecContext::<D, NoSysViewProvider>::new_in(TimeoutBudget::empty())
        .with_work_mem(work_mem),
      fts_cfg: TsConfig::Auto,
      key_buf: KeyBuf::new(),
    }
  }

  /// Canonical dialect name used by diagnostics.
  #[must_use]
  pub fn dialect_name(&self) -> LocalHipStr<'static> {
    LocalHipStr::from(D::KIND.as_str())
  }

  /// Tokenizes `text` and returns the document statistics of the active config.
  #[must_use]
  pub fn fts_stat(&self, text: &str) -> DocStat {
    DocStat::from_vector(&to_tsvector(text, self.fts_cfg))
  }

  /// Remainder of the canonical tuple hash of `key` under one hash strategy.
  ///
  /// Returns `None` for range and list strategies, and for a hash strategy with
  /// a zero modulus, so a caller hashes only when the declaration really
  /// partitions by a non-empty hash space.
  #[must_use]
  pub fn hash_partition(strategy: PartitionStrategy, key: &[PartValue]) -> Option<u32> {
    match strategy {
      PartitionStrategy::Hash { modulus } => {
        NonZeroU32::new(modulus).map(|modulus| hash_remainder(key, modulus))
      }
      PartitionStrategy::Range | PartitionStrategy::List => None,
    }
  }

  /// Short protocol-neutral name of one partition strategy.
  #[must_use]
  pub fn strategy_name(strategy: PartitionStrategy) -> &'static str {
    strategy.name()
  }

  /// Whether `bound` captures `key`.
  #[must_use]
  pub fn bound_matches(bound: &PartBound, key: &[PartValue]) -> bool {
    bound.matches(key)
  }
}

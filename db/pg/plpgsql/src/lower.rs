//! Frozen lowering boundary from the PL/pgSQL front end to the shared VM.
//!
//! The Stage 6A seal deletes the crate-local interpreter. From then on every
//! PL/pgSQL entry produces a [`LoweredRoutine`] whose [`RoutineBlock`] runs on
//! [`RoutineVm`] with [`PgDialect`] expression semantics. Keeping the artifact
//! and its execution entry here lets the compiler change representation while
//! callers stay on one signature.
//!
//! ## Frozen lowering contract
//!
//! [`anydb_sql_vm`] is dialect-neutral, so it addresses record fields by exact
//! name and never invents fields: a field absent from
//! [`anydb_sql_vm::RecordValue::name_li`] cannot be read or written, and both
//! operations fail with [`anydb_sql_vm::Error::BadPlace`]. Field lookup is
//! case-sensitive; there is no case-insensitive fallback.
//!
//! An unassigned record lowers to `VarKind::Record { field_li: vec![] }` and
//! the VM materializes it as an empty [`anydb_sql_vm::RecordValue`]. That
//! declaration is accepted, but the record has no writable fields: lowering is
//! responsible for installing the schema up front. A declared record or
//! `%ROWTYPE` must lower with its full field list in declaration order before
//! any field place is emitted.
//!
//! The VM has no operation that replaces a record's schema after declaration,
//! so a record whose fields are only known after execution (for example
//! `SELECT ... INTO rec` or `EXECUTE ... INTO rec`) cannot receive field
//! places until lowering can resolve that field list.
//!
//! Field names that were unquoted in the PL/pgSQL source are folded to lower
//! case before lowering, matching PostgreSQL identifier rules, while quoted
//! names keep their exact spelling. Lowering must hand the VM the canonical,
//! already folded spelling; it cannot delegate normalization to the VM.

use anydb_sql_dialect::PgDialect;
use anydb_sql_vm::{CallCfg, RoutineBlock, RoutineHostSpi, RoutineOutput, RoutineVm};
use hipstr::LocalHipStr;

/// One compiled PL/pgSQL routine lowered to the shared procedural VM.
#[derive(Debug, Clone, PartialEq)]
pub struct LoweredRoutine {
  /// Schema-qualified routine name.
  pub name: LocalHipStr<'static>,
  /// Entry block executed by the shared VM.
  pub block: RoutineBlock,
}

impl LoweredRoutine {
  /// Wraps one lowered entry block.
  pub fn new(name: impl Into<LocalHipStr<'static>>, block: RoutineBlock) -> Self {
    Self {
      name: name.into(),
      block,
    }
  }

  /// Executes the routine on the calling core with PostgreSQL semantics.
  ///
  /// The host is `!Send`, so the block runs on the `hio` reactor that owns the
  /// session and every storage handle.
  ///
  /// # Errors
  ///
  /// Returns the diagnostic, control-flow, budget or host failure of the VM.
  pub async fn run<H: RoutineHostSpi>(
    &self,
    host: H,
    cfg: CallCfg,
  ) -> anydb_sql_vm::Result<RoutineOutput> {
    let mut vm: RoutineVm<H, PgDialect> = RoutineVm::with_dialect(host).with_call_cfg(cfg);
    vm.run(&self.block).await
  }
}

//! Frozen lowering boundary from the PL/pgSQL front end to the shared VM.
//!
//! The Stage 6A seal deletes the crate-local interpreter. From then on every
//! PL/pgSQL entry produces a [`LoweredRoutine`] whose [`RoutineBlock`] runs on
//! [`RoutineVm`] with [`PgDialect`] expression semantics. Keeping the artifact
//! and its execution entry here lets the compiler change representation while
//! callers stay on one signature.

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

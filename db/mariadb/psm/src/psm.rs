use anydb_base::EngineKind;
use anydb_sql_dialect::MariaDbDialect;
use anydb_sql_ir::IrStmt;
use anydb_sql_vm::{RoutineBlock, RoutineHostSpi, RoutineVm};
use anydb_trigger::TriggerMask;

use crate::{Result, compile::compile as lower};

/// Engine owning these routines.
pub const ENGINE: EngineKind = EngineKind::MariaDb;

/// MariaDB PSM specialisation of the shared routine VM.
pub type MariaDbRoutineVm<H> = RoutineVm<H, MariaDbDialect>;

/// MariaDB PSM front-end marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MariaDbPsm;

/// Builds a MariaDB-dialect routine VM over `host`.
pub fn routine_vm<H: RoutineHostSpi>(host: H) -> MariaDbRoutineVm<H> {
  RoutineVm::with_dialect(host)
}

/// Whether `stmt` may appear as the SQL body of a MariaDB routine.
#[must_use]
pub fn is_routine_sql(stmt: &IrStmt) -> bool {
  matches!(
    stmt,
    IrStmt::Select(_)
      | IrStmt::Insert(_)
      | IrStmt::Update(_)
      | IrStmt::Delete(_)
      | IrStmt::Transaction(_)
      | IrStmt::Call(_)
  )
}

/// Whether `mask` asks for MariaDB trigger dispatch.
#[must_use]
pub const fn trigger_dispatch(mask: TriggerMask) -> bool {
  !mask.is_empty()
}

/// Compiles a MariaDB routine or trigger body into the shared VM model.
///
/// # Errors
///
/// Returns [`crate::Error`] when the statement is not a stored-program
/// definition or the body uses a construct with no VM lowering.
pub fn compile(stmt: &IrStmt) -> Result<RoutineBlock> {
  lower(stmt)
}

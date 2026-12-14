//! Shared test doubles of the dialect integration suites.
//!
//! [`MockCursor`], [`MockOutcome`] and [`MockHost`] back the routine-host
//! doubles: each suite parameterizes the shared core with its own SPI trait
//! (`RoutineHostSpi` for the PL/pgSQL and PL/SQL suites and `ScalarCursorSpi`
//! for the Oracle scalar cursor), and [`MockPacketIo`] backs the MariaDB
//! replication connection double. The sql/trigger suite keeps its local
//! `TriggerHost` double: its state domain shares no behavior with these cores.

pub mod cursor;
pub mod host;
pub mod io;

pub use cursor::{MockCursor, MockOutcome, MockRowSet};
pub use host::{MockFailure, MockHost};
pub use io::{MockPacketIo, MockWriteLog};

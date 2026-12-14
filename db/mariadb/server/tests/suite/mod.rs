//! Wire-level test modules of the MariaDB listener.

pub mod auth;
pub mod bootstrap;
pub mod coerce;
pub mod command;
pub mod control_plane;
pub mod host;
pub mod idle;
pub mod lease;
pub mod module;
pub mod overlay;
pub mod privilege;
pub mod program;
pub mod r4g1_repl;
pub mod r4g1r_repl;
pub mod r4g3a_status;
pub mod r4g3b_sysview;
pub mod r5c3_database_name;
pub mod shared_catalog;
pub mod sql_exec;
pub mod stored_view;
pub mod streaming;
pub mod sysview;
pub mod tls;
pub mod usage;

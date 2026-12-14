//! `SHOW [FULL] PROCESSLIST` rendering over the live process registry.
//!
//! Rows are aggregated from every registered connection of the listener. The
//! running statement text is clamped to `PROCESS_LIST_WIDTH` characters unless
//! `FULL` is given, and a non-administrative caller only sees its own sessions.

use anydb_kv::KvClient;

use super::ShowTable;
use crate::{acl::is_admin, error::Result, session::MariaDbSession};

/// Width cap of the non-`FULL` `Info` column (`PROCESS_LIST_WIDTH`).
const PROCESS_LIST_WIDTH: usize = 100;

/// Renders `SHOW [FULL] PROCESSLIST`.
pub(super) fn show_processlist<B: KvClient>(
  session: &MariaDbSession<B>,
  full: bool,
) -> Result<ShowTable> {
  let engine = session.engine()?;
  let admin = is_admin(&session.identity);
  let caller = session.identity.role_name.as_str();
  let mut table = ShowTable::new(&[
    "Id", "User", "Host", "db", "Command", "Time", "State", "Info",
  ]);
  for row in engine.process_row_li() {
    if !admin && row.user != caller {
      continue;
    }
    table.push(vec![
      Some(row.conn_id.to_string()),
      Some(row.user.clone()),
      Some(row.host.clone()),
      (!row.db.is_empty()).then(|| row.db.clone()),
      Some(row.command.to_owned()),
      Some(row.state_secs().to_string()),
      row.state.clone(),
      clip_info(row.info.as_deref(), full),
    ]);
  }
  Ok(table)
}

/// Clamps the statement text to `PROCESS_LIST_WIDTH` characters without `FULL`.
fn clip_info(info: Option<&str>, full: bool) -> Option<String> {
  match info {
    None => None,
    Some(text) if full => Some(text.to_owned()),
    Some(text) => Some(text.chars().take(PROCESS_LIST_WIDTH).collect()),
  }
}

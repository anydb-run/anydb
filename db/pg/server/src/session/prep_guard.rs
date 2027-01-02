//! Pre-parse capacity validation and post-parse LRU eviction for session prepared statements.

use anydb_base::SQLSTATE_PROGRAM_LIMIT_EXCEEDED;

use super::{extended::PortalTable, text::PREP_BYTE_CAP, *};

pub(super) struct ParsedStmt<'a> {
  pub(super) stmt: &'a str,
  pub(super) sql: &'a str,
  pub(super) param_oid_li: &'a [Oid],
}

fn too_many_prepared_diag() -> Box<PgDiag> {
  Box::new(PgDiag::new(
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    "too many prepared statements in this session",
  ))
}

/// Read-only capacity check executed before `session.parse` so a failing or
/// oversized `Parse` never evicts existing statements or active portals.
pub(super) fn check_prep_for_parse(
  prep: &PrepTable,
  portals: &PortalTable,
  stmt: &str,
  incoming_bytes: usize,
) -> PgResult<()> {
  if incoming_bytes > PREP_BYTE_CAP {
    return Err(too_many_prepared_diag());
  }
  let old_bytes = prep.slot_bytes(stmt).unwrap_or(0);
  let projected_bytes = prep
    .total_bytes()
    .saturating_sub(old_bytes)
    .saturating_add(incoming_bytes);
  let need_slot = !prep.contains_key(stmt);
  if (!need_slot || prep.len() < PREP_CAP) && projected_bytes <= PREP_BYTE_CAP {
    return Ok(());
  }
  let mut evictable_cnt = 0_usize;
  let mut evictable_bytes = 0_usize;
  for (name, _) in prep.iter() {
    let key = name.as_str();
    if key != stmt && !portals.has_stmt(key) {
      evictable_cnt += 1;
      evictable_bytes = evictable_bytes.saturating_add(prep.slot_bytes(key).unwrap_or(0));
    }
  }
  if need_slot && prep.len().saturating_sub(evictable_cnt) >= PREP_CAP {
    return Err(too_many_prepared_diag());
  }
  if projected_bytes.saturating_sub(evictable_bytes) > PREP_BYTE_CAP {
    return Err(too_many_prepared_diag());
  }
  Ok(())
}

/// Stores `parsed` into `prep` after `session.parse` succeeds and evicts only
/// unpinned LRU entries if `PREP_CAP` or `PREP_BYTE_CAP` was exceeded.
pub(super) async fn commit_prep_after_parse<S: SqlSessionSpi>(
  session: &mut S,
  prep: &mut PrepTable,
  pending_parse: &mut HashSet<LocalHipStr<'static>>,
  portals: &PortalTable,
  parsed: ParsedStmt<'_>,
) -> PgResult<()> {
  prep_upsert(prep, parsed.stmt, parsed.sql, parsed.param_oid_li);
  pending_parse.remove(parsed.stmt);
  while prep.len() > PREP_CAP || (prep.len() > 1 && prep.total_bytes() > PREP_BYTE_CAP) {
    let Some((evicted, _)) =
      prep.pop_lru_where(|candidate| candidate != parsed.stmt && !portals.has_stmt(candidate))
    else {
      break;
    };
    pending_parse.remove(evicted.as_str());
    session.close_stmt(evicted.as_str()).await?;
  }
  Ok(())
}

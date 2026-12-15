//! Multi-database server commands: `FLUSHDB`, `FLUSHALL` and `SWAPDB`.
//!
//! Every command here spans the sparse logical database map rather than one
//! key, so it validates the database ACL itself and never falls back to the
//! selected-database check of the data-command gate.

use anydb_base::DatabaseId;
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{SelectDb, parse_select_db};
use anydb_valkey_store::GcPermitCtx;

use crate::{
  command_store::{DB_INDEX_RANGE, arity_err, store_err, syntax_err},
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Reply of one command denied on a destination database.
const NOPERM_DB: &[u8] = b"NOPERM this user has no permissions to access the selected database";
/// Reply of a non-integer first `SWAPDB` index.
const INVALID_FIRST_DB: &[u8] = b"ERR invalid first DB index";
/// Reply of a non-integer second `SWAPDB` index.
const INVALID_SECOND_DB: &[u8] = b"ERR invalid second DB index";

/// Parsed database argument of `SWAPDB`.
enum DbArg {
  /// A non-negative database identifier.
  Index(u64),
  /// A well-formed negative integer.
  OutOfRange,
  /// Text that is not an integer at all.
  Invalid,
}

/// Parses one strict signed `SWAPDB` database argument.
///
/// The wire parser owns the integer rules of `SELECT`, so `SWAPDB` shares them
/// instead of accepting `-0` or an unrepresentable magnitude. A well-formed
/// negative index is out of range, while text that is not a representable
/// integer at all is an invalid index.
fn parse_db_arg(raw: &[u8]) -> DbArg {
  match parse_select_db(raw) {
    Ok(SelectDb::Index(db)) => DbArg::Index(db),
    Ok(SelectDb::OutOfRange) => DbArg::OutOfRange,
    Err(_) => DbArg::Invalid,
  }
}

/// Executes one multi-database command or returns `false` when `name` is not one.
pub(crate) async fn exec_db_cmd<B: KvClient + 'static, P: GcPd>(
  ctx: &StoreCtx<'_, B>,
  pd: &P,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"FLUSHDB") {
    return cmd_flushdb(ctx, pd, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"FLUSHALL") {
    return cmd_flushall(ctx, pd, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"SWAPDB") {
    return cmd_swapdb(ctx, arg_li, sink).await;
  }
  Ok(false)
}

/// Parses the optional `ASYNC` or `SYNC` mode as one `sync` flag.
fn flush_sync(raw: Option<&Vec<u8>>, sink: &mut ReplySink<'_>) -> Result<Option<bool>> {
  match raw.map(Vec::as_slice) {
    None => Ok(Some(false)),
    Some(mode) if mode.eq_ignore_ascii_case(b"ASYNC") => Ok(Some(false)),
    Some(mode) if mode.eq_ignore_ascii_case(b"SYNC") => Ok(Some(true)),
    Some(_) => {
      syntax_err(sink)?;
      Ok(None)
    }
  }
}

/// Serves `FLUSHDB [ASYNC | SYNC]`.
async fn cmd_flushdb<B: KvClient + 'static, P: GcPd>(
  ctx: &StoreCtx<'_, B>,
  pd: &P,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.len() > 1 {
    return arity_err(sink, b"FLUSHDB");
  }
  let Some(sync) = flush_sync(arg_li.first(), sink)? else {
    return Ok(true);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let permit_ctx = GcPermitCtx {
    pd: Some(pd),
    remote_read_floor: None,
    lock_proof: None,
    require_proof: false,
  };
  let result = if sync {
    handle.flush_db_sync_with_pd(&permit_ctx).await
  } else {
    handle.flush_db().await
  };
  if let Err(err) = result {
    return store_err(sink, err);
  }
  // The rotation already moved every user, search and GC row to the new
  // physical database; only the per-core caches, watch stamps and the blocked
  // consumers parked on the retired range remain.
  ctx.backend.invalidate_db(ctx.tenant_id, ctx.db_id);
  ctx.touch_watch_db(ctx.db_id);
  sink.status(b"OK")?;
  Ok(true)
}

/// Serves `FLUSHALL [ASYNC | SYNC]`.
///
/// The whole tenant rotates in one transaction, so the background or
/// synchronous destroy covers every registered database at once.
async fn cmd_flushall<B: KvClient + 'static, P: GcPd>(
  ctx: &StoreCtx<'_, B>,
  pd: &P,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.len() > 1 {
    return arity_err(sink, b"FLUSHALL");
  }
  let Some(sync) = flush_sync(arg_li.first(), sink)? else {
    return Ok(true);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let permit_ctx = GcPermitCtx {
    pd: Some(pd),
    remote_read_floor: None,
    lock_proof: None,
    require_proof: false,
  };
  let result = if sync {
    handle.flush_all_db_sync_with_pd(&permit_ctx).await.map(|_| ())
  } else {
    handle.flush_all_db().await.map(|_| ())
  };
  if let Err(err) = result {
    return store_err(sink, err);
  }
  ctx.backend.invalidate_tenant(ctx.tenant_id);
  ctx.touch_watch_tenant();
  sink.status(b"OK")?;
  Ok(true)
}

/// Serves `SWAPDB index1 index2`.
async fn cmd_swapdb<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [raw_first, raw_second] = arg_li else {
    return arity_err(sink, b"SWAPDB");
  };
  let Some(first) = parse_swap_index(raw_first, INVALID_FIRST_DB, sink)? else {
    return Ok(true);
  };
  let Some(second) = parse_swap_index(raw_second, INVALID_SECOND_DB, sink)? else {
    return Ok(true);
  };
  if !ctx.backend.db_in_range(first) || !ctx.backend.db_in_range(second) {
    sink.error_body(DB_INDEX_RANGE)?;
    return Ok(true);
  }
  // The handler validates both databases explicitly because the command is
  // database independent and the generic gate only checks the selected one.
  if !ctx.policy.allows_db(first) || !ctx.policy.allows_db(second) {
    sink.error_body(NOPERM_DB)?;
    return Ok(true);
  }
  if first == second {
    // Swapping a database with itself changes no map row, engine or watch.
    sink.status(b"OK")?;
    return Ok(true);
  }
  let db1 = DatabaseId::new(first);
  let db2 = DatabaseId::new(second);
  for db_id in [db1, db2] {
    if let Err(err) = ctx.backend.ensure_db(ctx.tenant_id, db_id, false).await {
      return store_err(sink, err);
    }
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  if let Err(err) = handle.swap_db(db1, db2).await {
    return store_err(sink, err);
  }
  ctx.backend.invalidate_db(ctx.tenant_id, db1);
  ctx.backend.invalidate_db(ctx.tenant_id, db2);
  ctx.touch_watch_db(db1);
  ctx.touch_watch_db(db2);
  sink.status(b"OK")?;
  Ok(true)
}

/// Parses one `SWAPDB` index, writing its error and returning `None` on failure.
fn parse_swap_index(
  raw: &[u8],
  invalid_msg: &[u8],
  sink: &mut ReplySink<'_>,
) -> Result<Option<u64>> {
  match parse_db_arg(raw) {
    DbArg::Index(first) => Ok(Some(first)),
    DbArg::OutOfRange => {
      sink.error_body(DB_INDEX_RANGE)?;
      Ok(None)
    }
    DbArg::Invalid => {
      sink.error_body(invalid_msg)?;
      Ok(None)
    }
  }
}

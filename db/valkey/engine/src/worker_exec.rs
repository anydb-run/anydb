//! Direct in-process command execution entrypoints for embedded worker hosts.

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead};
use anydb_spi_kv::KvStore;
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::{self as proto, CmdArg, CmdArgLi, RespVersion};
use hio_sync::AbortToken;

use crate::{
  Access, METERING_ENABLED, Meter, PipelineOutcome, ReplySink, Result, ScanCursors, Session,
  cmd::{ResolveErr, WireRoute, resolve_wire},
  resolve_db_head,
  session_exec::{ExecIo, NoRefresh},
  tx::{TxLimits, TxState},
};

/// Resolves the active physical generation for `(org, resource, db)` in primary space.
pub async fn resolve_active_gen<K: KvStore>(
  store: &K,
  org: OrgId,
  resource: u64,
  db: u64,
) -> Result<u64> {
  let base = ValkeyDbHead::new(org, resource, VALKEY_SPACE_IDENTITY, db);
  let resolved = resolve_db_head(store, base, resource).await?;
  Ok(resolved.org_gen)
}

impl Session {
  /// Constructs an authenticated in-process session with fresh script and dialect state.
  #[must_use]
  pub fn new(
    org: OrgId,
    resource: DatabaseId,
    user: UserId,
    generation: u64,
    db: u64,
    access: Access,
  ) -> Self {
    Self {
      org,
      resource,
      user,
      generation,
      db,
      access,
      scripts: ScriptStore::new(),
      version: RespVersion::Resp2,
    }
  }

  /// Executes a pre-split `argv` command batch directly without RESP request framing.
  ///
  /// Each command in `argv_li` produces one RESP reply frame inside `sink.out`,
  /// reusing the single-key `VK2_02` fast paths, `Access` prefix/mode checks,
  /// Lua script cache, `MULTI`/`EXEC` transaction state, and `Meter` accounting.
  pub async fn exec_argv_batch<K: KvStore, const MANUAL: bool>(
    &mut self,
    store: &K,
    meter: &Meter<MANUAL>,
    argv_li: &[&[Vec<u8>]],
    sink: &mut ReplySink<'_>,
    abort: &AbortToken,
  ) -> proto::Result<PipelineOutcome> {
    self
      .exec_borrowed_argv_batch(
        store,
        meter,
        argv_li.iter().map(|argv| argv.iter().map(Vec::as_slice)),
        sink,
        abort,
      )
      .await
  }

  /// Executes a batch of borrowed command argument sequences while reusing a single [`CmdArgLi`].
  ///
  /// Zero per-command `Vec<CmdArg<'_>>` allocations occur when each command fits within the
  /// inline arity slots, and larger commands reuse the single overflow buffer retained by
  /// [`CmdArgLi`].
  pub async fn exec_borrowed_argv_batch<'a, K, const MANUAL: bool, I, A>(
    &mut self,
    store: &K,
    meter: &Meter<MANUAL>,
    argv_li: I,
    sink: &mut ReplySink<'_>,
    abort: &AbortToken,
  ) -> proto::Result<PipelineOutcome>
  where
    K: KvStore,
    I: IntoIterator<Item = A>,
    A: IntoIterator<Item = &'a [u8]>,
  {
    let start = sink.out.len();
    let now = if METERING_ENABLED { now_ms() } else { 0 };
    let mut batch_now = METERING_ENABLED.then_some(now);
    let mut key_scratch = Vec::new();
    let mut delta = RawUsageDelta::default();
    let mut cursors = ScanCursors::new();
    let mut tx_state = TxState::new();
    let limits = TxLimits::default();
    let mut read_bytes = 0_u64;
    let mut done_cnt = 0_usize;
    let mut cmd = CmdArgLi::new();

    for argv in argv_li {
      if abort.check().is_err() {
        break;
      }
      let args_iter = argv.into_iter();
      cmd.prepare_slots(args_iter.size_hint().0);
      for arg in args_iter {
        read_bytes = read_bytes.saturating_add(arg.len() as u64);
        cmd.push(CmdArg::Borrowed(arg));
      }
      if cmd.is_empty() {
        continue;
      }
      let args = cmd.rest();
      let sub = args.first().map(CmdArg::as_bytes);
      let pre_resolved = match resolve_wire(cmd.name().unwrap_or_default(), sub, args.len()) {
        WireRoute::Conn(_) => Err(ResolveErr::NotAllowed),
        WireRoute::Session(res) => res,
      };
      let mut io = ExecIo {
        sink,
        cursors: &mut cursors,
        tx: &mut tx_state,
        tx_limits: &limits,
        tracking: None,
        client_id: 0,
        abort,
        usage: &mut delta,
        batch_now: &mut batch_now,
        key_scratch: &mut key_scratch,
      };
      if !self
        .execute_into_with(store, &cmd, pre_resolved, &mut io, &mut NoRefresh)
        .await?
      {
        if read_bytes != 0 && METERING_ENABLED {
          delta.read_byte = read_bytes;
          delta.write_byte = sink.out.len().saturating_sub(start) as u64;
          meter.record(self.org, self.resource, self.user, now, delta);
        }
        return Ok(PipelineOutcome::Oversize);
      }
      done_cnt += 1;
    }

    if read_bytes != 0 && METERING_ENABLED {
      delta.read_byte = read_bytes;
      delta.write_byte = sink.out.len().saturating_sub(start) as u64;
      meter.record(self.org, self.resource, self.user, now, delta);
    }
    Ok(PipelineOutcome::Consumed(done_cnt))
  }
}

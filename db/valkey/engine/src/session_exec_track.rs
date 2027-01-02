//! Client-tracking and post-commit hook helpers for session command execution.

use anydb_ddl::ValkeyDbHead;
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;

use crate::{
  cmd::{self, CmdDesc, CmdId, EntryFlags, KeyExtract},
  storage::{self, blocking, notify_post_commit},
  tracking::{CommitInvalidator, KeyScope, TrackingHandle},
  tx,
};

fn for_each_extracted_key<'a>(
  keys: KeyExtract,
  args: &'a [CmdArg<'_>],
  mut f: impl FnMut(&'a [u8]),
) {
  match keys {
    KeyExtract::First => {
      if let Some(first) = args.first() {
        f(first.as_bytes());
      }
    }
    KeyExtract::All { step } => {
      for arg in args.iter().step_by(step.max(1) as usize) {
        f(arg.as_bytes());
      }
    }
    KeyExtract::NumKeys {
      count_idx,
      first_key,
    } => {
      if let Some(cnt_arg) = args.get(count_idx as usize)
        && let Ok(cnt) = storage::number::<usize>(cnt_arg.as_bytes())
      {
        let start = first_key as usize;
        let end = start.saturating_add(cnt).min(args.len());
        for arg in &args[start..end] {
          f(arg.as_bytes());
        }
      }
    }
    KeyExtract::None => {}
  }
}

/// Records logical keys read by `desc` when tracking is active, or clears the
/// one-shot `CLIENT CACHING` flag for non-read commands.
pub(crate) fn record_read_tracking(
  tracking: &TrackingHandle,
  head: ValkeyDbHead,
  desc: &CmdDesc,
  args: &[CmdArg<'_>],
) {
  if !desc.flags.contains(EntryFlags::READ) || desc.flags.is_write() {
    tracking.consume_caching_flag();
    return;
  }
  if !tracking.begin_read_cmd() {
    return;
  }
  let scope = KeyScope::from_head(head);
  if desc.keys == KeyExtract::First {
    if let Some(first) = args.first() {
      tracking.record_read_keys(&scope, &[first.as_bytes()]);
    }
    return;
  }
  let mut stack: [&[u8]; 8] = [b""; 8];
  let mut stack_len = 0_usize;
  let mut overflow: Vec<&[u8]> = Vec::new();
  cmd::info::extract_cmd_keys(desc, args, |k, _| {
    if desc.id == CmdId::SortRo && k.contains(&b'*') {
      return;
    }
    if overflow.is_empty() && stack_len < stack.len() {
      stack[stack_len] = k;
      stack_len += 1;
    } else {
      if overflow.is_empty() {
        overflow.extend_from_slice(&stack[..stack_len]);
      }
      overflow.push(k);
    }
  });
  if !overflow.is_empty() {
    tracking.record_read_keys(&scope, &overflow);
  } else if stack_len > 0 {
    tracking.record_read_keys(&scope, &stack[..stack_len]);
  }
}

/// Records mutated logical keys of one committed command into `inv`.
pub(crate) fn record_write_tracking(
  inv: &mut CommitInvalidator,
  desc: &CmdDesc,
  args: &[CmdArg<'_>],
) {
  if !inv.is_active() || !desc.flags.is_write() {
    return;
  }
  match desc.id {
    CmdId::FlushDb | CmdId::Eval | CmdId::EvalSha | CmdId::Fcall => {
      inv.record_flush_scope();
    }
    CmdId::Copy
    | CmdId::Rename
    | CmdId::RenameNx
    | CmdId::Lmove
    | CmdId::Rpoplpush
    | CmdId::Blmove
    | CmdId::Brpoplpush => {
      if desc.id != CmdId::Copy
        && let Some(src) = args.first()
      {
        inv.record_key(src.as_bytes());
      }
      if let Some(dst) = args.get(1) {
        inv.record_key(dst.as_bytes());
      }
    }
    CmdId::MsetNx => {
      for arg in args.iter().step_by(2) {
        inv.record_key(arg.as_bytes());
      }
    }
    CmdId::Sort => {
      if let Some(dst) = blocking::find_sort_store_dest(args) {
        inv.record_key(dst);
      }
    }
    CmdId::SinterStore
    | CmdId::SunionStore
    | CmdId::SdiffStore
    | CmdId::ZinterStore
    | CmdId::ZunionStore
    | CmdId::ZdiffStore
    | CmdId::ZrangeStore
    | CmdId::GeoSearchStore => {
      if let Some(dst) = args.first() {
        inv.record_key(dst.as_bytes());
      }
    }
    _ => match desc.keys {
      KeyExtract::None => {
        let mut saw = false;
        cmd::info::extract_cmd_keys(desc, args, |k, is_write| {
          if is_write {
            inv.record_key(k);
          }
          saw = true;
        });
        if !saw {
          inv.record_flush_scope();
        }
      }
      KeyExtract::First => {
        if let Some(first) = args.first() {
          inv.record_key(first.as_bytes());
        }
      }
      KeyExtract::All { .. } | KeyExtract::NumKeys { .. } => {
        for_each_extracted_key(desc.keys, args, |k| inv.record_key(k));
      }
    },
  }
}

/// Records read keys (including conditional `EXEC` guard keys) and consumes
/// one-shot `CLIENT CACHING` flags for all commands of a successful `EXEC`.
pub(crate) fn record_tx_reads(
  handle: &TrackingHandle,
  head: ValkeyDbHead,
  taken: &tx::TxState,
  conds: &[tx::ExecCond],
) {
  let mut borrowed = Vec::new();
  for item in taken.queue.iter() {
    let tx::QueuedItem::Cmd { desc, args } = item else {
      handle.consume_caching_flag();
      continue;
    };
    borrowed.clear();
    borrowed.extend(args.iter().map(|a| CmdArg::Borrowed(a.as_slice())));
    record_read_tracking(handle, head, desc, &borrowed);
  }
  if !conds.is_empty() && handle.begin_read_cmd() {
    let keys: Vec<&[u8]> = conds.iter().map(tx::ExecCond::key).collect();
    handle.record_read_keys(&KeyScope::from_head(head), &keys);
  }
}

/// Fires post-commit blocking wakeups, stream wakeups, and cache invalidations
/// strictly after `EXEC` commits successfully.
pub(crate) fn post_commit_tx(
  head: ValkeyDbHead,
  taken: &tx::TxState,
  conds: &[tx::ExecCond],
  replies: &[Reply],
  tracking: Option<&TrackingHandle>,
) {
  if let Some(handle) = tracking {
    record_tx_reads(handle, head, taken, conds);
  }
  let mut invalidator = tracking.map(TrackingHandle::begin_commit);
  let mut borrowed = Vec::new();
  for (item, reply) in taken.queue.iter().zip(replies.iter()) {
    let tx::QueuedItem::Cmd { desc, args } = item else {
      continue;
    };
    if matches!(reply, Reply::Error(_)) {
      continue;
    }
    borrowed.clear();
    borrowed.extend(args.iter().map(|a| CmdArg::Borrowed(a.as_slice())));
    notify_post_commit(head, desc.id, &borrowed, reply);
    if let Some(ref mut inv) = invalidator {
      record_write_tracking(inv, desc, &borrowed);
    }
  }
  if let Some(inv) = invalidator {
    inv.commit();
  }
}

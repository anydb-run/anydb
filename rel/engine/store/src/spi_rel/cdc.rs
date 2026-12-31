//! `RelCdc` implementation (`poll_into` with resumable `CdcCursor` and `CdcMode`
//! filtering/gate collapse) for [`KvRelEngine`].

use anydb_spi_kv::{CdcCursor, CdcOp, CdcSource, KvStore};
use anydb_spi_rel::{COLOCATED_TAG, CdcBuf, CdcMode, RelCdc, RelErr, RelResult, TABLE_TAG};
use anydb_spi_type::{IndexId, TableId};
use ihash::{HashMap, HashMapExt};

use super::{
  KvRelEngine,
  key::{DecodedKey, decode_kv_key},
};

enum PendingOp {
  Put(Vec<u8>),
  Delete,
}

impl PendingOp {
  fn from_kv(op: CdcOp, val: Option<Vec<u8>>) -> RelResult<Self> {
    match (op, val) {
      (CdcOp::Put, Some(bytes)) => Ok(Self::Put(bytes)),
      (CdcOp::Put, None) => Err(RelErr::Internal(Box::from("cdc put event missing value"))),
      (CdcOp::Delete, _) => Ok(Self::Delete),
    }
  }
}

enum PendingEvent {
  Row {
    table: TableId,
    shard: Vec<u8>,
    handle: Vec<u8>,
    op: PendingOp,
  },
  Index {
    table: TableId,
    index: IndexId,
    key: Vec<u8>,
    handle: Vec<u8>,
    op: PendingOp,
  },
}

/// Extracts `(colocated, table_id)` from the leading `b's'` or `b't'` prefix
/// without validating record kind or payload, so foreign-engine keys are
/// skipped before strict R03 layout decoding.
fn key_table_identity(key: &[u8]) -> Option<(bool, TableId)> {
  match key.first().copied()? {
    COLOCATED_TAG => {
      let shard_len = usize::from(*key.get(1)?);
      let table_off = 2usize.checked_add(shard_len)?;
      let table_end = table_off.checked_add(8)?;
      let raw: [u8; 8] = key.get(table_off..table_end)?.try_into().ok()?;
      Some((true, TableId::new(u64::from_be_bytes(raw))))
    }
    TABLE_TAG => {
      let raw: [u8; 8] = key.get(1..9)?.try_into().ok()?;
      Some((false, TableId::new(u64::from_be_bytes(raw))))
    }
    _ => None,
  }
}

impl<S: KvStore + Clone> KvRelEngine<S> {
  /// Returns the active CDC mode when `table` belongs to this engine and
  /// matches `colocated`, or `None` to ignore foreign/mismatched keys.
  fn cdc_mode_for_key(&self, colocated: bool, table: TableId) -> Option<CdcMode> {
    let state = self.state.borrow();
    let meta = state.meta.table_map.get(&table)?;
    if meta.is_colocated() != colocated {
      return None;
    }
    let mode = state
      .meta
      .static_map
      .get(&table)
      .map_or(CdcMode::Row, |schema| schema.cdc_mode);
    (mode != CdcMode::None).then_some(mode)
  }
}

impl<S: KvStore + Clone + CdcSource> RelCdc for KvRelEngine<S> {
  async fn poll_into(&self, after: CdcCursor, limit: usize, out: &mut CdcBuf) -> RelResult<usize> {
    out.clear();
    if limit == 0 {
      out.set_next_cursor(after);
      out.set_has_more(false);
      return Ok(0);
    }
    let page = self.kv.poll_cdc(after, limit, None).await?;
    let mut gate_slot: HashMap<(TableId, Vec<u8>), usize> = HashMap::new();
    let mut pending_li: Vec<Option<PendingEvent>> = Vec::new();
    let mut total_emitted = 0usize;
    let mut last_delivered_cursor = after;
    let mut broke_early = false;

    for ev in page.event_li {
      let ev_cursor = ev.cursor();
      let Some((colocated, table)) = key_table_identity(&ev.key) else {
        continue;
      };
      let Some(mode) = self.cdc_mode_for_key(colocated, table) else {
        continue;
      };
      let Some(decoded) = decode_kv_key(&ev.key)? else {
        continue;
      };
      match decoded {
        DecodedKey::Row {
          table,
          shard,
          handle,
        } => match mode {
          CdcMode::None => {}
          CdcMode::Gate => {
            let gate_key = (table, shard.to_vec());
            let existing_idx = gate_slot.get(&gate_key).copied();
            if existing_idx.is_none() && total_emitted >= limit {
              broke_early = true;
              break;
            }
            let op = PendingOp::from_kv(ev.op, ev.val)?;
            if let Some(prev_idx) = existing_idx {
              pending_li[prev_idx] = None;
            } else {
              total_emitted += 1;
            }
            let new_idx = pending_li.len();
            pending_li.push(Some(PendingEvent::Row {
              table,
              shard: shard.to_vec(),
              handle: handle.to_vec(),
              op,
            }));
            gate_slot.insert(gate_key, new_idx);
            last_delivered_cursor = ev_cursor;
          }
          CdcMode::Row => {
            if total_emitted >= limit {
              broke_early = true;
              break;
            }
            let op = PendingOp::from_kv(ev.op, ev.val)?;
            pending_li.push(Some(PendingEvent::Row {
              table,
              shard: shard.to_vec(),
              handle: handle.to_vec(),
              op,
            }));
            total_emitted += 1;
            last_delivered_cursor = ev_cursor;
          }
        },
        DecodedKey::Index {
          table,
          index,
          key,
          handle,
          ..
        } => {
          if mode != CdcMode::Row {
            continue;
          }
          if total_emitted >= limit {
            broke_early = true;
            break;
          }
          let op = PendingOp::from_kv(ev.op, ev.val)?;
          pending_li.push(Some(PendingEvent::Index {
            table,
            index,
            key: key.to_vec(),
            handle: handle.to_vec(),
            op,
          }));
          total_emitted += 1;
          last_delivered_cursor = ev_cursor;
        }
        DecodedKey::Fts { .. } => {}
      }
    }

    let mut written = 0usize;
    for pending in pending_li.into_iter().flatten() {
      match pending {
        PendingEvent::Row {
          table,
          shard,
          handle,
          op,
        } => match op {
          PendingOp::Put(v) => out.push_row_put(table, &shard, &handle, &v)?,
          PendingOp::Delete => out.push_row_delete(table, &shard, &handle)?,
        },
        PendingEvent::Index {
          table,
          index,
          key,
          handle,
          op,
        } => match op {
          PendingOp::Put(v) => {
            let effective_handle = if handle.is_empty() {
              v.as_slice()
            } else {
              handle.as_slice()
            };
            out.push_index_put(table, index, &key, effective_handle, &v)?;
          }
          PendingOp::Delete => {
            out.push_index_delete(table, index, &key, &handle)?;
          }
        },
      }
      written += 1;
    }

    let (next_cursor, has_more) = if broke_early {
      (last_delivered_cursor, true)
    } else {
      (page.next_cursor, page.has_more)
    };
    out.set_next_cursor(next_cursor);
    out.set_has_more(has_more);
    out.set_commit_ts(next_cursor.commit_ts.into());
    Ok(written)
  }
}

//! `RelCdc` implementation (`poll_into` with resumable `CdcCursor` and `CdcMode`
//! filtering/gate collapse) for [`KvRelEngine`].

use anydb_spi_kv::{CdcCursor, CdcOp, CdcSource, KvStore};
use anydb_spi_rel::{CdcBuf, CdcMode, RelCdc, RelResult};
use anydb_spi_type::{IndexId, TableId};
use ihash::{HashMap, HashMapExt};

use super::{
  KvRelEngine,
  key::{DecodedKey, decode_kv_key},
};

enum PendingRowEvent {
  Row {
    table: TableId,
    shard: Vec<u8>,
    handle: Vec<u8>,
    op: CdcOp,
    val: Option<Vec<u8>>,
  },
  Index {
    table: TableId,
    index: IndexId,
    key: Vec<u8>,
    handle: Vec<u8>,
    op: CdcOp,
    val: Option<Vec<u8>>,
  },
}

struct GatePending {
  table: TableId,
  shard: Vec<u8>,
  handle: Vec<u8>,
  op: CdcOp,
  val: Option<Vec<u8>>,
}

impl<S: KvStore + Clone + CdcSource> RelCdc for KvRelEngine<S> {
  async fn poll_into(
    &self,
    after: CdcCursor,
    limit: usize,
    out: &mut CdcBuf,
  ) -> RelResult<usize> {
    out.clear();
    if limit == 0 {
      out.set_next_cursor(after);
      out.set_has_more(false);
      return Ok(0);
    }
    let page = self.kv.poll_cdc(after, limit, None).await?;
    let mut gate_map: HashMap<(TableId, Vec<u8>), GatePending> = HashMap::new();
    let mut gate_order: Vec<(TableId, Vec<u8>)> = Vec::new();
    let mut row_li: Vec<PendingRowEvent> = Vec::new();
    let mut total_emitted = 0usize;

    for ev in page.event_li {
      match decode_kv_key(&ev.key)? {
        Some(DecodedKey::Row {
          table,
          shard,
          handle,
        }) => {
          let mode = self.cdc_mode_of(table);
          match mode {
            CdcMode::None => {}
            CdcMode::Gate => {
              let gate_key = (table, shard.to_vec());
              if let Some(existing) = gate_map.get_mut(&gate_key) {
                existing.handle = handle.to_vec();
                existing.op = ev.op;
                existing.val = ev.val;
              } else {
                if total_emitted >= limit {
                  break;
                }
                gate_order.push(gate_key.clone());
                gate_map.insert(
                  gate_key,
                  GatePending {
                    table,
                    shard: shard.to_vec(),
                    handle: handle.to_vec(),
                    op: ev.op,
                    val: ev.val,
                  },
                );
                total_emitted += 1;
              }
            }
            CdcMode::Row => {
              if total_emitted >= limit {
                break;
              }
              row_li.push(PendingRowEvent::Row {
                table,
                shard: shard.to_vec(),
                handle: handle.to_vec(),
                op: ev.op,
                val: ev.val,
              });
              total_emitted += 1;
            }
          }
        }
        Some(DecodedKey::Index {
          table,
          index,
          key,
          handle,
          ..
        }) => {
          let mode = self.cdc_mode_of(table);
          if mode != CdcMode::Row {
            continue;
          }
          if total_emitted >= limit {
            break;
          }
          row_li.push(PendingRowEvent::Index {
            table,
            index,
            key: key.to_vec(),
            handle: handle.to_vec(),
            op: ev.op,
            val: ev.val,
          });
          total_emitted += 1;
        }
        Some(DecodedKey::Fts { .. }) | None => {}
      }
    }

    let mut written = 0usize;
    for gate_key in gate_order {
      if let Some(gate) = gate_map.remove(&gate_key) {
        match (gate.op, gate.val) {
          (CdcOp::Put, Some(val)) => {
            out.push_row_put(gate.table, &gate.shard, &gate.handle, &val)?;
          }
          (CdcOp::Delete, _) | (CdcOp::Put, None) => {
            out.push_row_delete(gate.table, &gate.shard, &gate.handle)?;
          }
        }
        written += 1;
      }
    }
    for pending in row_li {
      match pending {
        PendingRowEvent::Row {
          table,
          shard,
          handle,
          op,
          val,
        } => match (op, val) {
          (CdcOp::Put, Some(v)) => out.push_row_put(table, &shard, &handle, &v)?,
          (CdcOp::Delete, _) | (CdcOp::Put, None) => out.push_row_delete(table, &shard, &handle)?,
        },
        PendingRowEvent::Index {
          table,
          index,
          key,
          handle,
          op,
          val,
        } => match (op, val) {
          (CdcOp::Put, Some(v)) => {
            let effective_handle = if handle.is_empty() {
              v.as_slice()
            } else {
              handle.as_slice()
            };
            out.push_index_put(table, index, &key, effective_handle, &v)?;
          }
          (CdcOp::Delete, _) | (CdcOp::Put, None) => {
            out.push_index_delete(table, index, &key, &handle)?;
          }
        },
      }
      written += 1;
    }
    out.set_next_cursor(page.next_cursor);
    out.set_has_more(page.has_more);
    out.set_commit_ts(page.next_cursor.commit_ts.into());
    Ok(written)
  }
}

//! Row-level change projection into `pgoutput` insert, update and delete
//! messages.

use anydb_catalog::{ReplicaIdentity, TableMeta};
use anydb_pg_proto::{OldTuple, PgOutputMsg};
use anydb_spi_type::KeyspaceId;
use anydb_store::decode_row;
use anydb_tuple::RowKeyAad;

use crate::{
  backend::{in_scope, parse_event_key},
  command::Origin,
  pgoutput,
  sink::{Error, PgReplSink, ReplBackend, Result, RowChange, RowOp},
};

impl<B: ReplBackend + 'static> PgReplSink<B> {
  /// Applies one row-level change.
  pub async fn apply_row(&mut self, commit_ts: u64, change: &RowChange<'_>) -> Result<()> {
    if self.origin == Origin::None && change.origin.is_replica() {
      return Ok(());
    }
    let Some(event_key) = parse_event_key(change.key) else {
      return Ok(());
    };
    let Some(relation) = self.resolve_event(event_key.phys_table_id).await? else {
      return Ok(());
    };
    let meta = &relation.meta;
    if !in_scope(meta, self.cfg.org_id, self.cfg.db_id) || !self.is_published(meta.pg_oid) {
      return Ok(());
    }
    match change.op {
      RowOp::Insert => {}
      RowOp::Update | RowOp::Delete if !has_identity(meta) => {
        return Err(Error::Protocol(format!(
          "cannot replicate {} on a table without a replica identity",
          if change.op == RowOp::Delete {
            "DELETE"
          } else {
            "UPDATE"
          }
        )));
      }
      RowOp::Update | RowOp::Delete => {}
    }
    let keyspace_id =
      KeyspaceId::new(self.backend.keyspace_id()).map_err(|err| Error::Backend(err.to_string()))?;
    let aad = RowKeyAad::new(keyspace_id, change.key);
    let projection = &relation.projection_li;
    let new_payload = if change.op == RowOp::Delete {
      None
    } else {
      let raw = change
        .value
        .ok_or_else(|| Error::Protocol("insert or update carries no after-image".into()))?;
      let value_li =
        decode_row(raw, projection, meta, aad).map_err(|err| Error::Backend(err.to_string()))?;
      Some(pgoutput::encode_row_cell_with(
        &value_li,
        &relation.enc_type_li,
        self.binary,
        &relation.ext_array_li,
      )?)
    };
    let old_payload = match change.op {
      RowOp::Insert => None,
      RowOp::Update | RowOp::Delete => {
        // `engine/cdc` already resolved the previous row at the change source;
        // a missing image is a hard failure rather than an insert fallback.
        let raw = change
          .old_value
          .ok_or_else(|| Error::Protocol("row change is missing its previous row".into()))?;
        let value_li =
          decode_row(raw, projection, meta, aad).map_err(|err| Error::Backend(err.to_string()))?;
        Some(pgoutput::encode_row_cell_with(
          &value_li,
          &relation.enc_type_li,
          self.binary,
          &relation.ext_array_li,
        )?)
      }
    };
    self.ensure_begin(commit_ts)?;
    self.ensure_relation(commit_ts, event_key.phys_table_id, &relation)?;
    let old_payload = old_payload.unwrap_or_default();
    let new_payload = new_payload.unwrap_or_default();
    // Key payloads are kept alive here because the wire view borrows them for
    // as long as the message exists. PostgreSQL only needs a `'K'` old tuple
    // when an `UPDATE` changes a replica-identity key; an unchanged key is
    // omitted, while `REPLICA IDENTITY FULL` always sends the whole old row.
    let mut old_key_store: Option<Vec<pgoutput::EncodedCell>> = None;
    let message = match change.op {
      RowOp::Insert => PgOutputMsg::Insert {
        stream_xid: None,
        rel_id: meta.pg_oid,
        tuple: pgoutput::tuple_data_mixed(&new_payload),
      },
      RowOp::Update => {
        let old = if meta.replica_identity == ReplicaIdentity::Full {
          Some(OldTuple::Full(pgoutput::tuple_data_mixed(&old_payload)))
        } else {
          // Compare only the replica-identity columns before materializing a
          // key tuple: an unchanged key needs no `'K'` message, and the check
          // itself allocates nothing.
          let mut key_unchanged = true;
          for &index in &relation.key_index_li {
            let old_cell = old_payload.get(index).ok_or_else(|| {
              Error::Protocol(format!(
                "replica-identity key index {index} out of bounds for {}-column old payload",
                old_payload.len()
              ))
            })?;
            let new_cell = new_payload.get(index).ok_or_else(|| {
              Error::Protocol(format!(
                "replica-identity key index {index} out of bounds for {}-column new payload",
                new_payload.len()
              ))
            })?;
            if old_cell != new_cell {
              key_unchanged = false;
              break;
            }
          }
          if key_unchanged {
            None
          } else {
            let key_cells =
              old_key_store.insert(key_payload(&relation.key_index_li, &old_payload)?);
            Some(OldTuple::Key(pgoutput::tuple_data_mixed(key_cells)))
          }
        };
        PgOutputMsg::Update {
          stream_xid: None,
          rel_id: meta.pg_oid,
          old,
          tuple: pgoutput::tuple_data_mixed(&new_payload),
        }
      }
      RowOp::Delete => {
        let old = if meta.replica_identity == ReplicaIdentity::Full {
          OldTuple::Full(pgoutput::tuple_data_mixed(&old_payload))
        } else {
          let key_cells = old_key_store.insert(key_payload(&relation.key_index_li, &old_payload)?);
          OldTuple::Key(pgoutput::tuple_data_mixed(key_cells))
        };
        PgOutputMsg::Delete {
          stream_xid: None,
          rel_id: meta.pg_oid,
          old,
        }
      }
    };
    self.queue_msg(commit_ts, message)
  }
}

/// Whether a table exposes any replica identity column.
fn has_identity(meta: &TableMeta) -> bool {
  meta.replica_identity == ReplicaIdentity::Full || !pgoutput::key_col_li(meta).is_empty()
}

/// Selects the replica-identity key columns from a full row projection.
///
/// PostgreSQL 19 `logicalrep_read_tuple` requires a `'K'` tuple to carry one
/// entry per relation column, with `'n'` on every non-key column, so the key
/// payload keeps the full width instead of collapsing to the key columns.
fn key_payload<T: Clone>(
  key_index_li: &[usize],
  payload_li: &[Option<T>],
) -> Result<Vec<Option<T>>> {
  let mut out = vec![None; payload_li.len()];
  for &index in key_index_li {
    let value = payload_li.get(index).ok_or_else(|| {
      Error::Protocol(format!(
        "replica-identity key index {index} out of bounds for {}-column payload",
        payload_li.len()
      ))
    })?;
    out[index] = value.clone();
  }
  Ok(out)
}

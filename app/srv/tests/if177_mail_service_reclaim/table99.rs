use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::OutboxEntry;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_rel::{RelRow, RowBuilder, RowKeyAad};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{KeyspaceId, TenantId};

pub(super) fn table99_row_key(tenant_id: TenantId, next_attempt_ms: u64, event_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(34);
  key.push(b's');
  key.push(8);
  key.extend_from_slice(&tenant_id.get().to_be_bytes());
  key.extend_from_slice(&sys_table_id::OUTBOX.get().to_be_bytes());
  key.push(b'r');
  key.extend_from_slice(&next_attempt_ms.to_be_bytes());
  key.extend_from_slice(&event_id.to_be_bytes());
  key
}

pub(super) async fn put_table99_entry(kv: &MemKvStore, entry: &OutboxEntry) -> Vec<u8> {
  let tenant_id = TenantId::new(entry.tenant_id).expect("tenant id");
  let key = table99_row_key(tenant_id, entry.next_attempt_ms, entry.event_id);
  let mut val = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &key);
  let mut builder = RowBuilder::new_with_aad(&mut val, aad);
  entry.encode(&mut builder).expect("encode table 99 row");
  let fence = kv.shard_fence(&key).expect("table 99 shard fence");
  kv.write_batch(
    &[fence],
    &[WriteItem {
      key: key.clone(),
      op: WriteOp::Put(val),
      cond: WriteCond::None,
    }],
    None,
  )
  .await
  .expect("put table 99 row");
  key
}

pub(super) async fn delete_table99_entry(kv: &MemKvStore, key: &[u8]) {
  let fence = kv.shard_fence(key).expect("table 99 shard fence");
  kv.write_batch(
    &[fence],
    &[WriteItem {
      key: key.to_vec(),
      op: WriteOp::Delete,
      cond: WriteCond::None,
    }],
    None,
  )
  .await
  .expect("delete table 99 row");
}

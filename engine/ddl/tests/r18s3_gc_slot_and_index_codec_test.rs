//! Explicit `KeyspaceSlot` stamping and shared `IndexMeta` codec checks for `r18s3`.

use std::error;

use anydb_base::{ColId, IndexId};
use anydb_catalog::{
  IndexKeyAttr, IndexKind, IndexMeta, IndexState, decode_index, encode_index,
  wire::{Reader as CatalogReader, Writer as CatalogWriter},
};
use anydb_ddl::{GcTask, JobCheckpoint, table_range};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_type::{EngineId, KeyspaceSlot};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn stamp_keyspace_uses_explicit_slot_ignoring_name_suffix() -> TestResult {
  let cluster = MockKvCluster::new();
  let suffixed = cluster.register_keyspace("custom_pg")?;
  let plain = cluster.register_keyspace("plain")?;

  let mut sys_task = GcTask::new(1, 1, 1_000, 4096, vec![table_range(4096)]);
  sys_task.stamp_keyspace(&suffixed, KeyspaceSlot::Sys);
  assert_eq!(sys_task.keyspace_id, suffixed.id().get());
  assert_eq!(sys_task.slot, KeyspaceSlot::Sys);
  let decoded_sys = GcTask::decode(&sys_task.encode()?)?;
  assert_eq!(decoded_sys.slot, KeyspaceSlot::Sys);

  let mut pg_task = GcTask::new(2, 1, 1_000, 4096, vec![table_range(4096)]);
  pg_task.stamp_keyspace(&plain, KeyspaceSlot::Engine(EngineId::PG));
  assert_eq!(pg_task.keyspace_id, plain.id().get());
  assert_eq!(pg_task.slot, KeyspaceSlot::Engine(EngineId::PG));
  let decoded_pg = GcTask::decode(&pg_task.encode()?)?;
  assert_eq!(decoded_pg.slot, KeyspaceSlot::Engine(EngineId::PG));
  Ok(())
}

#[test]
fn job_checkpoint_reuses_catalog_index_codec() -> TestResult {
  let index = IndexMeta {
    index_id: IndexId::new(99),
    name: "idx_doc".into(),
    pg_oid: 30_001,
    key_col_li: vec![ColId::new(2), ColId::new(3)],
    key_attr_li: vec![
      IndexKeyAttr {
        collation: "C".into(),
        opclass: "text_ops".into(),
      },
      IndexKeyAttr {
        collation: String::new().into(),
        opclass: "int4_ops".into(),
      },
    ],
    include_col_li: vec![ColId::new(4)],
    unique: true,
    nulls_not_distinct: true,
    expr_raw: Some(vec![1, 2, 3]),
    pred_raw: Some(vec![4, 5]),
    state: IndexState::WriteReorg,
    kind: IndexKind::BTree,
  };

  let mut w = CatalogWriter::with_capacity(64);
  encode_index(&mut w, &index)?;
  let mut r = CatalogReader::new(&w.buf);
  let from_catalog = decode_index(&mut r)?;
  assert!(r.is_empty());
  assert_eq!(from_catalog, index);

  let checkpoint = JobCheckpoint {
    object_id: 99,
    cursor: vec![7, 8, 9],
    applied_n: 42,
    index: Some(index.clone()),
  };
  let encoded = checkpoint.encode()?;
  assert!(encoded.windows(w.buf.len()).any(|window| window == w.buf));
  let decoded = JobCheckpoint::decode(&encoded)?;
  assert_eq!(decoded.index, Some(index));
  Ok(())
}

//! GV7_67: RelAutoId watermark closed-interval interop and table registration checks.

use std::error::Error;

use anydb_catalog::{AUTOID_KIND_COLUMN, autoid_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_rel::{ColumnMeta, HandleLayout, RelAutoId, RelErr, TableKind, TableMeta};
use anydb_spi_type::{ColId, DatabaseId, OrgId, SchemaId, SchemaVer, SqlType, TableId};
use anydb_store::KvRelEngine;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn Error>>;

const ORG_ID: OrgId = OrgId::new(2);
const DB_ID: DatabaseId = DatabaseId::new(7);
const SCHEMA_ID: SchemaId = SchemaId::new(1);
const TBL_ID: TableId = TableId::new(41);

fn sample_meta() -> TableMeta {
  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TBL_ID,
    name: "gv7_67_seq".into(),
    kind: TableKind::User,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(1)),
    shard_by: vec![ColId::new(1)],
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    index_li: Vec::new(),
    partition: None,
    rls: false,
    force_rls: false,
  }
}

#[test]
fn gv7_67_autoid_requires_registered_table_and_uses_closed_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let engine = KvRelEngine::new(kv.clone());

    // Unregistered table must fail cleanly with NotFound instead of defaulting to (0, 0).
    let missing = engine.fetch_range(TBL_ID, ColId::new(1), 1).await;
    assert!(matches!(missing, Err(RelErr::NotFound(_))));

    engine.register_table(sample_meta());

    // Reserve [1, 4) via RelAutoId -> KV stores closed upper bound `3`.
    let rel_first = engine.fetch_range(TBL_ID, ColId::new(1), 3).await?;
    assert_eq!((rel_first.start(), rel_first.end()), (1, 4));
    let key = autoid_key(
      ORG_ID.get(),
      DB_ID.get(),
      AUTOID_KIND_COLUMN,
      TBL_ID.get(),
      1,
    );
    let raw = kv.get(&key, None, None).await?.ok_or("missing watermark")?;
    assert_eq!(raw, 3_i64.to_be_bytes());

    // Simulate external closed-interval allocator (e.g. KvAutoIdStore) advancing to `6`.
    let fence = kv.shard_fence(&key)?;
    let mut txn = kv.begin(None).await?;
    txn.put(key.clone(), 6_i64.to_be_bytes().to_vec())?;
    txn.commit(&[fence], None).await?;

    // RelAutoId resumes seamlessly at [7, 9) and writes `8`.
    let rel_next = engine.fetch_range(TBL_ID, ColId::new(1), 2).await?;
    assert_eq!((rel_next.start(), rel_next.end()), (7, 9));
    let raw_after = kv.get(&key, None, None).await?.ok_or("missing watermark")?;
    assert_eq!(raw_after, 8_i64.to_be_bytes());

    // Explicit `0` watermark (reset empty sequence) starts at 1 cleanly.
    let zero_col = ColId::new(2);
    let zero_key = autoid_key(
      ORG_ID.get(),
      DB_ID.get(),
      AUTOID_KIND_COLUMN,
      TBL_ID.get(),
      2,
    );
    let zero_fence = kv.shard_fence(&zero_key)?;
    let mut txn = kv.begin(None).await?;
    txn.put(zero_key, 0_i64.to_be_bytes().to_vec())?;
    txn.commit(&[zero_fence], None).await?;
    let reset_range = engine.fetch_range(TBL_ID, zero_col, 2).await?;
    assert_eq!((reset_range.start(), reset_range.end()), (1, 3));

    // Negative or malformed watermark fails with TypeMismatch.
    let neg_col = ColId::new(3);
    let neg_key = autoid_key(
      ORG_ID.get(),
      DB_ID.get(),
      AUTOID_KIND_COLUMN,
      TBL_ID.get(),
      3,
    );
    let neg_fence = kv.shard_fence(&neg_key)?;
    let mut txn = kv.begin(None).await?;
    txn.put(neg_key, (-1_i64).to_be_bytes().to_vec())?;
    txn.commit(&[neg_fence], None).await?;
    let neg_err = engine.fetch_range(TBL_ID, neg_col, 1).await;
    assert!(matches!(neg_err, Err(RelErr::TypeMismatch(_))));

    Ok(())
  }))
}

//! ST1_19 regression coverage for durable partition hash version persistence.

use std::{error, rc::Rc};

use anydb_base::{ColId, DatabaseId, OrgId, TimeoutBudget};
use anydb_catalog::{
  Error as CatalogError, OBJ_HEADER_LEN, ObjHeader, PartitionMeta as CatalogPartitionMeta,
  TableExt, TableExtList, TableMeta, obj_key,
};
use anydb_pg_engine::{EngineCtx, Error as EngineError};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{KeyspaceId, RowKeyAad, row_frame_crc32};
use ddl::new_session;
use ddl_error::run_err;
use ddl_query::{cell, run};
use hio::MockRuntime;

use crate::{ddl, ddl_error, ddl_query};

type TestResult = Result<(), Box<dyn error::Error>>;

fn hash_ext(algo: u16, layout: u16) -> TableExtList {
  TableExtList::new(vec![TableExt::Partition(CatalogPartitionMeta {
    strategy: CatalogPartitionMeta::STRATEGY_HASH,
    hash_modulus: 4,
    key_col_li: vec![ColId::new(1)],
    tree_raw: vec![1, 2, 3],
    schema_epoch: 1,
    hash_algo_version: algo,
    hash_layout_id: layout,
  })])
}

fn reseal_obj_header(raw: &mut [u8]) -> Result<(), Box<dyn error::Error>> {
  let mut header = ObjHeader::decode(raw)?;
  let payload_crc = row_frame_crc32(
    &raw[OBJ_HEADER_LEN - 4..],
    0,
    RowKeyAad::new(KeyspaceId::DEFAULT, b""),
  )
  .map_err(|e| format!("{e:?}"))?;
  header.payload_crc = payload_crc;
  raw[..OBJ_HEADER_LEN].copy_from_slice(&header.encode());
  Ok(())
}

fn patch_hash_version(
  raw: &[u8],
  new_algo: u16,
  new_layout: u16,
) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let (orig_meta, orig_ext) = TableMeta::decode_with_ext(raw)?;
  let orig_part = orig_ext
    .partition()
    .ok_or("descriptor has no partition extension")?
    .clone();
  if orig_part.hash_algo_version != CatalogPartitionMeta::HASH_ALGO_PG_V1
    || orig_part.hash_layout_id != CatalogPartitionMeta::HASH_LAYOUT_PG_V1
  {
    return Err("descriptor is not bound to the PG hash v1 layout".into());
  }
  let mut expected = orig_part.clone();
  expected.hash_algo_version = new_algo;
  expected.hash_layout_id = new_layout;

  let matches_expected = |candidate: &[u8]| -> bool {
    let Ok((meta, ext)) = TableMeta::decode_with_ext(candidate) else {
      return false;
    };
    meta == orig_meta && ext.partition() == Some(&expected)
  };

  let orig_le = orig_part.hash_algo_version.to_le_bytes();
  let new_le = new_algo.to_le_bytes();
  for offset in OBJ_HEADER_LEN..raw.len().saturating_sub(1) {
    if raw[offset..offset + 2] != orig_le {
      continue;
    }
    let mut candidate = raw.to_vec();
    candidate[offset..offset + 2].copy_from_slice(&new_le);
    if reseal_obj_header(&mut candidate).is_ok() && matches_expected(&candidate) {
      return Ok(candidate);
    }
  }
  if let (Ok(orig_u8), Ok(new_u8)) = (
    u8::try_from(orig_part.hash_algo_version),
    u8::try_from(new_algo),
  ) {
    for offset in OBJ_HEADER_LEN..raw.len() {
      if raw[offset] != orig_u8 {
        continue;
      }
      let mut candidate = raw.to_vec();
      candidate[offset] = new_u8;
      if reseal_obj_header(&mut candidate).is_ok() && matches_expected(&candidate) {
        return Ok(candidate);
      }
    }
  }
  Err("encoded hash partition version fields were not found".into())
}

fn single_diff_offset(left: &[u8], right: &[u8]) -> Result<usize, Box<dyn error::Error>> {
  if left.len() != right.len() || left.len() <= OBJ_HEADER_LEN {
    return Err("legacy partition descriptors have different lengths".into());
  }
  let mut found = None;
  for (offset, (a, b)) in left[OBJ_HEADER_LEN..]
    .iter()
    .zip(&right[OBJ_HEADER_LEN..])
    .enumerate()
  {
    if a != b {
      if found.is_some() {
        return Err("legacy partition descriptors differ in more than the strategy byte".into());
      }
      found = Some(OBJ_HEADER_LEN + offset);
    }
  }
  found.ok_or_else(|| "legacy partition descriptors are identical".into())
}

async fn root_meta<B: anydb_spi_kv::KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &Rc<EngineCtx<B, P>>,
  org: OrgId,
  db: DatabaseId,
  name: &str,
) -> Result<TableMeta, Box<dyn error::Error>> {
  let meta = engine
    .probe()
    .dir
    .borrow()
    .table(org, db, name)
    .ok_or("table missing")?
    .meta
    .clone();
  Ok(meta)
}

#[test]
fn catalog_write_rejects_unknown_and_unversioned_hash_versions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE hw (k int8) PARTITION BY HASH (k)",
    )
    .await?;
    run(&mut session, "CREATE SCHEMA dst").await?;
    let meta = root_meta(&engine, org, db, "hw").await?;
    let dst_schema = engine
      .probe()
      .dir
      .borrow()
      .schema(org, db, "dst")
      .ok_or("missing dst schema")?
      .schema_id;
    for ext_li in [
      hash_ext(2, CatalogPartitionMeta::HASH_LAYOUT_PG_V1),
      hash_ext(CatalogPartitionMeta::HASH_ALGO_PG_V1, 2),
      hash_ext(
        CatalogPartitionMeta::HASH_ALGO_NONE,
        CatalogPartitionMeta::HASH_LAYOUT_NONE,
      ),
    ] {
      let err = meta
        .encode_with_ext(1, &ext_li)
        .expect_err("encode must reject an unsupported hash binding");
      assert!(
        matches!(err, CatalogError::InvalidTable { .. }),
        "got {err:?}"
      );
      let err = engine
        .probe()
        .kv
        .put_table_with_ext(&meta, 1, &ext_li, TimeoutBudget::empty())
        .await
        .expect_err("catalog write must reject an unsupported hash binding");
      assert!(
        matches!(err, CatalogError::InvalidTable { .. }),
        "got {err:?}"
      );
      let mut moved = meta.clone();
      moved.schema_id = dst_schema;
      let err = engine
        .probe()
        .kv
        .move_table_with_ext(meta.schema_id, &moved, 1, &ext_li, TimeoutBudget::empty())
        .await
        .expect_err("catalog move must reject an unsupported hash binding");
      assert!(
        matches!(err, CatalogError::InvalidTable { .. }),
        "got {err:?}"
      );
    }
    assert!(
      engine.probe().dir.borrow().table(org, db, "hw").is_some(),
      "rejected writes must leave the original table intact"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn catalog_reload_rejects_unknown_hash_partition_version() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE hu (k int8) PARTITION BY HASH (k)",
    )
    .await?;
    let meta = root_meta(&engine, org, db, "hu").await?;
    let key = obj_key(
      org.get(),
      db.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let raw = engine
      .probe()
      .kv
      .get_raw(&key, TimeoutBudget::empty())
      .await?
      .ok_or("missing persisted descriptor")?;
    let corrupt = patch_hash_version(&raw, 2, CatalogPartitionMeta::HASH_LAYOUT_PG_V1)?;
    engine
      .probe()
      .kv
      .put_raw(&key, &corrupt, TimeoutBudget::empty())
      .await?;
    engine.mark_db_stale(org, db, 0, None);
    let err = engine
      .ensure_db_loaded(org, db, TimeoutBudget::empty())
      .await
      .expect_err("reload must reject an unknown hash partition version");
    assert!(
      matches!(
        &err,
        EngineError::Catalog(cat)
          if matches!(cat.as_ref(), CatalogError::InvalidTable { .. })
      ),
      "got {err:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn catalog_reload_rejects_legacy_unversioned_hash_backup() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE hl (k int8) PARTITION BY RANGE (k)",
    )
    .await?;
    let meta = root_meta(&engine, org, db, "hl").await?;
    let key = obj_key(
      org.get(),
      db.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let raw = engine
      .probe()
      .kv
      .get_raw(&key, TimeoutBudget::empty())
      .await?
      .ok_or("missing persisted descriptor")?;
    let (decoded_meta, decoded_ext) = TableMeta::decode_with_ext(&raw)?;
    let part = decoded_ext
      .partition()
      .ok_or("missing legacy range partition extension")?
      .clone();
    assert_eq!(part.strategy, CatalogPartitionMeta::STRATEGY_RANGE);
    assert_eq!(part.hash_algo_version, CatalogPartitionMeta::HASH_ALGO_NONE);
    assert_eq!(part.hash_layout_id, CatalogPartitionMeta::HASH_LAYOUT_NONE);
    let mut list_part = part.clone();
    list_part.strategy = CatalogPartitionMeta::STRATEGY_LIST;
    let range_raw =
      decoded_meta.encode_with_ext(21, &TableExtList::new(vec![TableExt::Partition(part)]))?;
    let list_raw =
      decoded_meta.encode_with_ext(21, &TableExtList::new(vec![TableExt::Partition(list_part)]))?;
    let offset = single_diff_offset(&range_raw, &list_raw)?;
    let mut legacy_hash = range_raw;
    legacy_hash[offset] = CatalogPartitionMeta::STRATEGY_HASH;
    reseal_obj_header(&mut legacy_hash)?;
    let (legacy_meta, legacy_ext) = TableMeta::decode_with_ext(&legacy_hash)?;
    assert_eq!(legacy_meta, decoded_meta);
    let legacy_part = legacy_ext
      .partition()
      .ok_or("missing legacy hash partition extension")?;
    assert_eq!(legacy_part.strategy, CatalogPartitionMeta::STRATEGY_HASH);
    assert_eq!(
      legacy_part.hash_algo_version,
      CatalogPartitionMeta::HASH_ALGO_NONE
    );
    assert!(legacy_part.hash_spec().is_err());
    engine
      .probe()
      .kv
      .put_raw(&key, &legacy_hash, TimeoutBudget::empty())
      .await?;
    engine.mark_db_stale(org, db, 0, None);
    let err = engine
      .ensure_db_loaded(org, db, TimeoutBudget::empty())
      .await
      .expect_err("reload must reject a legacy unversioned hash backup");
    assert!(
      matches!(
        &err,
        EngineError::Catalog(cat)
          if matches!(cat.as_ref(), CatalogError::InvalidTable { .. })
      ),
      "got {err:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn legacy_unversioned_range_backup_reloads() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE lr (k int8) PARTITION BY RANGE (k)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE lr_p1 PARTITION OF lr FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    run(&mut session, "INSERT INTO lr VALUES (5)").await?;
    let meta = root_meta(&engine, org, db, "lr").await?;
    let key = obj_key(
      org.get(),
      db.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let raw = engine
      .probe()
      .kv
      .get_raw(&key, TimeoutBudget::empty())
      .await?
      .ok_or("missing persisted descriptor")?;
    let (_, ext) = TableMeta::decode_with_ext(&raw)?;
    let part = ext
      .partition()
      .ok_or("missing legacy range partition extension")?;
    assert_eq!(part.strategy, CatalogPartitionMeta::STRATEGY_RANGE);
    assert_eq!(part.hash_algo_version, CatalogPartitionMeta::HASH_ALGO_NONE);
    assert_eq!(part.hash_layout_id, CatalogPartitionMeta::HASH_LAYOUT_NONE);
    engine.mark_db_stale(org, db, 0, None);
    engine
      .ensure_db_loaded(org, db, TimeoutBudget::empty())
      .await?;
    run(&mut session, "INSERT INTO lr VALUES (7)").await?;
    let rows = run(&mut session, "SELECT k FROM lr_p1 ORDER BY k").await?;
    assert_eq!(rows.row_li.len(), 2);
    assert_eq!(cell(&rows, 0, 0), "5");
    assert_eq!(cell(&rows, 1, 0), "7");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn attach_partition_rejects_unknown_hash_parent_version() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE ha_ok (k int8) PARTITION BY HASH (k)",
    )
    .await?;
    run(&mut session, "CREATE TABLE ha_ok_c (k int8)").await?;
    run(
      &mut session,
      "ALTER TABLE ha_ok ATTACH PARTITION ha_ok_c FOR VALUES WITH (MODULUS 4, REMAINDER 2)",
    )
    .await?;
    run(&mut session, "INSERT INTO ha_ok VALUES (3)").await?;
    let ok_rows = run(&mut session, "SELECT k FROM ha_ok_c").await?;
    assert_eq!(cell(&ok_rows, 0, 0), "3");

    run(
      &mut session,
      "CREATE TABLE ha_bad (k int8) PARTITION BY HASH (k)",
    )
    .await?;
    run(&mut session, "CREATE TABLE ha_bad_c (k int8)").await?;
    let meta = root_meta(&engine, org, db, "ha_bad").await?;
    let key = obj_key(
      org.get(),
      db.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let raw = engine
      .probe()
      .kv
      .get_raw(&key, TimeoutBudget::empty())
      .await?
      .ok_or("missing persisted descriptor")?;
    let corrupt = patch_hash_version(&raw, 2, CatalogPartitionMeta::HASH_LAYOUT_PG_V1)?;
    engine
      .probe()
      .kv
      .put_raw(&key, &corrupt, TimeoutBudget::empty())
      .await?;
    engine.mark_db_stale(org, db, 0, None);
    let diag = run_err(
      &mut session,
      "ALTER TABLE ha_bad ATTACH PARTITION ha_bad_c FOR VALUES WITH (MODULUS 4, REMAINDER 0)",
    )
    .await?;
    assert!(
      diag.message.contains("unsupported durable hash"),
      "got {diag:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

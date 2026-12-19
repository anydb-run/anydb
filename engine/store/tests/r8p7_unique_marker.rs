//! Unique marker layout regression tests (`r8p7`).
//!
//! Store DML must derive the prewrite assertion from the declared index layout,
//! never from a value's first byte or a failed global-frame decode.

use std::error;

use anydb_base::{ColId, IndexId, OrgId, OwnedDatum};
use anydb_catalog::{FIRST_USER_OID, IndexMeta};
use anydb_index::{Handle, IndexSpec};
use anydb_kv::KvError;
use anydb_kv_mock::MockCluster;
use anydb_store::{Error, SqlTxnCfg, TableStore, unique_value_is_strict};
use hio::MockRuntime;

mod support;

use support::{begin, table_meta};

type TestResult = Result<(), Box<dyn error::Error>>;

fn unique_store() -> Result<TableStore, Error> {
  let mut meta = table_meta(None);
  let mut index = IndexMeta::new(
    IndexId::new(7),
    "r8p7_u",
    FIRST_USER_OID + 20,
    vec![ColId::new(2)],
  );
  index.unique = true;
  meta.index_li.push(index);
  TableStore::new(meta, ColId::new(1))
}

fn row_with_name(name: &'static str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

#[test]
fn r8p7_unique_value_first_byte_is_not_a_demotion_marker() {
  let spec = IndexSpec::new(
    OrgId::new(1),
    1024,
    None,
    IndexId::new(7),
    vec![ColId::new(1)],
  )
  .with_unique(true);
  for first in [0x00_u8, 0x01, 0x02, 0x03, 0xff] {
    assert!(unique_value_is_strict(&spec, &[first; 8]));
  }
  assert!(!unique_value_is_strict(&spec, &[0x01]));
  // A legacy partition-framed value is rejected, never guessed as local.
  assert!(!unique_value_is_strict(
    &spec,
    &[vec![1_u8, 126], vec![0x02; 8]].concat()
  ));
}

#[test]
fn r8p7_insert_conflicting_first_byte_02_unique_key_fails() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = unique_store()?;
    let first_handle = Handle::Int(144_115_188_075_855_872);
    let second_handle = Handle::Int(144_115_188_075_855_873);

    let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut seed, &first_handle, &row_with_name("dup"))?;
    seed.commit().await?;

    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut writer, &second_handle, &row_with_name("dup"))?;
    let err = writer
      .commit()
      .await
      .expect_err("a second row sharing the unique key must fail prewrite");
    assert!(
      matches!(err, Error::Kv(KvError::AlreadyExist)),
      "unexpected failure: {err}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

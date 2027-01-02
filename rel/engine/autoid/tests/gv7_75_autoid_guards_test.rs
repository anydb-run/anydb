//! Regression tests for GV7_75: negative reset/rebase guards, bit-63 sub_id
//! rejection, and preserving non-timeout `BaseError` variants in `AutoIdErr::Base`.

use core::error;

use anydb_autoid::{AutoIdErr, AutoIdKey, AutoIdStore, FetchReq, KvAutoIdStore};
use anydb_base::{
  Error as BaseError, SQLSTATE_INTERNAL_ERROR, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, TimeoutBudget,
};
use anydb_mock_kv::spi::MockKvCluster;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const RESET_MARKER_BIT: u64 = 1_u64 << 63;

#[test]
fn gv7_75_rejects_negative_reset_rebase_and_bit63_sub_id() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = KvAutoIdStore::new(cluster.scoped_by_name("anydb")?);
    let key = AutoIdKey::column(1, 1, 0, 7);
    let bad_sub = AutoIdKey::from_raw(
      key.org_id(),
      key.db_id(),
      key.kind(),
      key.object_id(),
      RESET_MARKER_BIT | 1,
    );
    let budget = TimeoutBudget::empty();

    assert!(matches!(
      store.reset(key, -1, i64::MAX, budget).await,
      Err(AutoIdErr::Config { .. })
    ));
    assert!(matches!(
      store.rebase(key, -1, i64::MAX, budget).await,
      Err(AutoIdErr::Config { .. })
    ));
    assert!(matches!(
      store
        .fetch_add(FetchReq::new(bad_sub, 1, 1, 1, i64::MAX), budget)
        .await,
      Err(AutoIdErr::Config { .. })
    ));
    assert!(matches!(
      store.rebase(bad_sub, 10, i64::MAX, budget).await,
      Err(AutoIdErr::Config { .. })
    ));
    assert!(matches!(
      store.reset(bad_sub, 0, i64::MAX, budget).await,
      Err(AutoIdErr::Config { .. })
    ));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv7_75_preserves_non_timeout_base_error_variant_and_sqlstate() {
  let err = AutoIdErr::from(BaseError::LimitExceeded("sequence cap"));
  assert!(matches!(err, AutoIdErr::Base(_)));
  assert_eq!(err.sqlstate(), SQLSTATE_PROGRAM_LIMIT_EXCEEDED);
  assert_ne!(err.sqlstate(), SQLSTATE_INTERNAL_ERROR);
}

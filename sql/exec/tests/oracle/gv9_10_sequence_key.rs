//! GV9_10: SequenceExec ignores mutable schema_id and shares the db/pg AutoIdKey::column domain.

use std::{cell::RefCell, error, rc::Rc};

use anydb_autoid::{AutoIdCfg, AutoIdKey, AutoIdKind, BoundedAutoIdCache, KvAutoIdStore};
use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{AutoIdCache, ExecContext, PhysExec, SequenceExec, SequenceState, ValuesExec};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{SequenceCall, SequenceCallKind};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, OracleDialect};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn gv9_10_sequence_uses_pg_oid_without_schema_id_and_shares_pg_keyspace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb")?;
    let store = KvAutoIdStore::new(client);
    let cache = Rc::new(AutoIdCache::new(BoundedAutoIdCache::new(
      store,
      AutoIdCfg::default(),
    )?));
    let state = Rc::new(RefCell::new(
      SequenceState::<ScopedMemKvStore>::new().with_auto_id(Rc::clone(&cache)),
    ));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());

    let run_bound = |kind: SequenceCallKind, seq_id: u32| {
      let input = Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8],
        vec![vec![OwnedDatum::Int8(0)]],
      )));
      SequenceExec::new(
        input,
        vec![SqlType::Int8, SqlType::Int8],
        vec![SequenceCall {
          kind,
          name: String::from("SHARED_NAME"),
        }],
      )
      .map(|exec| {
        PhysExec::Sequence(Box::new(
          exec.with_state(Rc::clone(&state)).with_seq_id(seq_id),
        ))
      })
    };

    let mut s1 = run_bound(SequenceCallKind::NextVal, 100)?;
    let c1 = s1.next_chunk(&mut ctx).await?.ok_or("missing chunk 1")?;
    assert_eq!(
      c1.row_iter().next().and_then(|r| r.get(1).cloned()),
      Some(OwnedDatum::Int8(1))
    );

    // Re-invoking with the same pg_oid after a schema move advances monotonically and keeps CURRVAL.
    let mut s1_moved = run_bound(SequenceCallKind::NextVal, 100)?;
    let c1_moved = s1_moved
      .next_chunk(&mut ctx)
      .await?
      .ok_or("missing moved chunk")?;
    assert_eq!(
      c1_moved.row_iter().next().and_then(|r| r.get(1).cloned()),
      Some(OwnedDatum::Int8(2))
    );
    let mut s1_curr = run_bound(SequenceCallKind::CurrVal, 100)?;
    let c1_curr = s1_curr
      .next_chunk(&mut ctx)
      .await?
      .ok_or("missing curr chunk")?;
    assert_eq!(
      c1_curr.row_iter().next().and_then(|r| r.get(1).cloned()),
      Some(OwnedDatum::Int8(2))
    );

    // Direct db/pg AutoIdKey::column(org, db, 0, pg_oid) reads from the same durable watermark.
    let direct_pg_key = AutoIdKey::column(ctx.org_id.get(), ctx.db_id.get(), 0, 100);
    let next_pg_tick = cache
      .alloc_one_budget(direct_pg_key, AutoIdKind::Int8, 0, TimeoutBudget::empty())
      .await?;
    assert_eq!(next_pg_tick, 3);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

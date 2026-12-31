//! Distributed GIN/HNSW consistency and GC barrier lease takeover.

mod support;

use std::time::Instant;

use anydb_base::{DatabaseId, LeaseOwnerId, OrgId, TimeoutBudget};
use anydb_catalog::{GcLease, gc_lease_key};
use anydb_cdc::SafePointRegistration;
use anydb_ddl::{SafePointPlane, SafePointSet};
use anydb_pg_engine::QueryOutcome;
use anydb_spi_type::{EngineId, KeyspaceSlot};
use anydb_verify_e2e::{TestResult, VerifyError, message, mock_runtime};
use support::{MockSession, NodeSet, exec, on_test_stack, scalar};

async fn step_exec(
  stage: &str,
  session: &mut MockSession,
  sql: &str,
) -> Result<QueryOutcome, VerifyError> {
  exec(session, sql)
    .await
    .map_err(|err| message(format!("[{stage}] `{sql}` failed: {err}")))
}

async fn step_reload(stage: &str, set: &NodeSet) -> TestResult {
  set
    .reload_all()
    .await
    .map_err(|err| message(format!("[{stage}] reload_all failed: {err}")))
}

#[test]
fn gin_queries_agree_after_writes_from_both_nodes() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let mut set = NodeSet::new(2).await?;
      set.start_cdc_sync()?;
      let mut left = set.session(0);
      let mut right = set.session(1);
      exec(
        &mut left,
        "CREATE TABLE docs (id int8 PRIMARY KEY, body text)",
      )
      .await?;
      exec(
        &mut left,
        "CREATE INDEX docs_gin ON docs USING gin (to_tsvector('english', body))",
      )
      .await?;
      set.reload_all().await?;

      exec(
        &mut left,
        "INSERT INTO docs VALUES (1, 'distributed kv storage')",
      )
      .await?;
      exec(&mut right, "INSERT INTO docs VALUES (2, 'cooking recipes')").await?;
      exec(&mut left, "INSERT INTO docs VALUES (3, 'kv scan pushdown')").await?;

      let query = "SELECT id FROM docs \
                   WHERE to_tsvector('english', body) @@ to_tsquery('kv') \
                   ORDER BY id";
      let from_left = exec(&mut left, query).await?;
      let from_right = exec(&mut right, query).await?;
      assert_eq!(from_left.row_li, from_right.row_li);
      assert_eq!(
        from_left.row_li,
        vec![vec![Some(b"1".to_vec())], vec![Some(b"3".to_vec())]]
      );
      Ok(())
    }))
  })
}

#[test]
fn hnsw_definition_and_vector_rows_converge_across_nodes() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let mut set = NodeSet::new(2).await?;
      set.start_cdc_sync()?;
      let mut left = set.session(0);
      let mut right = set.session(1);
      step_exec("create_extension", &mut left, "CREATE EXTENSION vector").await?;
      step_exec(
        "create_table",
        &mut left,
        "CREATE TABLE vec_docs (id int4 PRIMARY KEY, emb vector(3))",
      )
      .await?;
      step_exec(
        "left_insert_initial",
        &mut left,
        "INSERT INTO vec_docs VALUES (1, '[1,0,0]'), (2, '[0,1,0]')",
      )
      .await?;
      step_exec(
        "create_hnsw_index",
        &mut left,
        "CREATE INDEX vec_docs_hnsw ON vec_docs USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      step_reload("reload_after_create_index", &set).await?;

      let table_id = set
        .node(0)
        .probe()
        .dir
        .borrow()
        .table(
          OrgId::new(set.auth.tenant_id.get()),
          DatabaseId::new(set.auth.db_id.get()),
          "vec_docs",
        )
        .map(|table| table.meta.table_id.get())
        .ok_or_else(|| message("[lookup_table] vec_docs descriptor missing"))?;
      for index in 0..set.node_li.len() {
        assert!(
          set.node(index).tier2.has_hnsw(table_id),
          "node {index} did not restore the HNSW definition"
        );
      }

      // Verify right node sees committed table rows and HNSW nearest-neighbor results.
      let right_rows = step_exec(
        "right_query_rows",
        &mut right,
        "SELECT id FROM vec_docs ORDER BY id",
      )
      .await?;
      assert_eq!(
        right_rows.row_li,
        vec![vec![Some(b"1".to_vec())], vec![Some(b"2".to_vec())]]
      );
      assert_eq!(
        scalar(
          &step_exec(
            "right_query_hnsw_nn_1",
            &mut right,
            "SELECT id::text FROM vec_docs ORDER BY emb <-> '[1,0,0]' LIMIT 1",
          )
          .await?
        ),
        "1"
      );
      assert_eq!(
        scalar(
          &step_exec(
            "right_query_hnsw_nn_2",
            &mut right,
            "SELECT id::text FROM vec_docs ORDER BY emb <-> '[0,1,0]' LIMIT 1",
          )
          .await?
        ),
        "2"
      );

      // Write from right node and verify bilateral convergence across both sessions.
      step_exec(
        "right_insert_row3",
        &mut right,
        "INSERT INTO vec_docs VALUES (3, '[1,1,1]')",
      )
      .await?;
      let left_rows = step_exec(
        "left_query_rows_after_right_insert",
        &mut left,
        "SELECT id FROM vec_docs ORDER BY id",
      )
      .await?;
      assert_eq!(
        left_rows.row_li,
        vec![
          vec![Some(b"1".to_vec())],
          vec![Some(b"2".to_vec())],
          vec![Some(b"3".to_vec())],
        ]
      );
      assert_eq!(
        scalar(
          &step_exec(
            "left_query_hnsw_nn_3",
            &mut left,
            "SELECT id::text FROM vec_docs ORDER BY emb <-> '[1,1,1]' LIMIT 1",
          )
          .await?
        ),
        "3"
      );
      assert_eq!(
        scalar(
          &step_exec(
            "right_query_hnsw_nn_3",
            &mut right,
            "SELECT id::text FROM vec_docs ORDER BY emb <-> '[1,1,1]' LIMIT 1",
          )
          .await?
        ),
        "3"
      );

      step_exec(
        "right_drop_hnsw_index",
        &mut right,
        "DROP INDEX vec_docs_hnsw",
      )
      .await?;
      step_reload("reload_after_drop_index", &set).await?;
      for index in 0..set.node_li.len() {
        assert!(
          !set.node(index).tier2.has_hnsw(table_id),
          "node {index} kept a dropped HNSW definition"
        );
      }
      assert_eq!(
        scalar(
          &step_exec(
            "left_count_after_drop",
            &mut left,
            "SELECT count(*) FROM vec_docs",
          )
          .await?
        ),
        "3"
      );
      assert_eq!(
        scalar(
          &step_exec(
            "right_count_after_drop",
            &mut right,
            "SELECT count(*) FROM vec_docs",
          )
          .await?
        ),
        "3"
      );
      Ok(())
    }))
  })
}

#[test]
fn nine_round_gc_barrier_lease_takeover_fences_the_previous_owner() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let keyspace = set.node(0).probe().keyspace.id().get();
      let owner_a = LeaseOwnerId::new([1_u8; 16]);
      let owner_b = LeaseOwnerId::new([2_u8; 16]);
      let budget = TimeoutBudget::empty();
      let lease_key = gc_lease_key(keyspace);
      let mut last_epoch = 0_u64;

      for round in 0..9_u64 {
        let (holder, peer, owner, peer_owner) = if round % 2 == 0 {
          (set.node(0), set.node(1), owner_a, owner_b)
        } else {
          (set.node(1), set.node(0), owner_b, owner_a)
        };
        // Force the previous generation to look expired, exactly as a crashed
        // holder would when its shard GC lease runs out.
        let expired = GcLease {
          owner_id: peer_owner,
          lease_epoch: last_epoch,
          expire_ts_ms: 0,
        };
        holder
          .probe()
          .kv
          .put_raw(&lease_key, &expired.encode(), budget)
          .await?;

        let lease = holder
          .probe()
          .kv
          .acquire_gc_lease(keyspace, owner, last_epoch + 1, 60_000, budget)
          .await?
          .ok_or_else(|| message("an expired GC lease was not taken over"))?;
        assert!(
          lease.lease_epoch > last_epoch,
          "round {round} did not advance the lease epoch"
        );
        last_epoch = lease.lease_epoch;

        assert!(
          peer
            .probe()
            .kv
            .acquire_gc_lease(keyspace, peer_owner, last_epoch + 1, 60_000, budget)
            .await?
            .is_none(),
          "round {round} let a second owner steal the live lease"
        );
      }

      // The final lease holder installs its namespaced keyspace GC barrier.
      let node = set.node(0);
      let ks_codec = node.probe().keyspace;
      let reg = SafePointRegistration::new(ks_codec, KeyspaceSlot::Engine(EngineId::PG), 0, 1);
      let safe_point = SafePointSet::new();
      safe_point.register(keyspace);
      let now = Instant::now();
      safe_point.set_barrier(keyspace, reg.service_id(), 1_000, 600, now)?;
      let bound = safe_point.gc_bound(keyspace)?;
      assert_eq!(bound.txn_safe_point, 0);
      let mut sp = safe_point
        .get(keyspace)
        .ok_or_else(|| message("missing keyspace safe-point state"))?;
      assert_eq!(sp.active_barrier_cnt(now), 1);
      assert_eq!(
        safe_point.advance_txn_safe_point(keyspace, 2_000, now)?,
        1_000
      );
      assert_eq!(
        safe_point.advance_gc_safe_point(keyspace, 1_500, now)?,
        1_000
      );
      Ok(())
    }))
  })
}

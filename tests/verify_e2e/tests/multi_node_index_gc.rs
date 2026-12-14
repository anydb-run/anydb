//! Distributed GIN/HNSW consistency and PD 9 GC barrier lease takeover.

mod support;

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{GcLease, gc_lease_key};
use anydb_kv::{GcCoordinator, GcPd};
use anydb_verify_e2e::{TestResult, message, mock_runtime};
use support::{NodeSet, exec, on_test_stack, scalar};

#[test]
fn gin_queries_agree_after_writes_from_both_nodes() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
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
        "INSERT INTO docs VALUES (1, 'distributed tikv storage')",
      )
      .await?;
      exec(&mut right, "INSERT INTO docs VALUES (2, 'cooking recipes')").await?;
      exec(
        &mut left,
        "INSERT INTO docs VALUES (3, 'tikv coprocessor pushdown')",
      )
      .await?;

      let query = "SELECT id FROM docs \
                   WHERE to_tsvector('english', body) @@ to_tsquery('tikv') \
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
      let set = NodeSet::new(2).await?;
      let mut left = set.session(0);
      let mut right = set.session(1);
      exec(&mut left, "CREATE EXTENSION vector").await?;
      exec(
        &mut left,
        "CREATE TABLE vec_docs (id int4 PRIMARY KEY, emb vector(3))",
      )
      .await?;
      exec(
        &mut left,
        "INSERT INTO vec_docs VALUES (1, '[1,0,0]'), (2, '[0,1,0]')",
      )
      .await?;
      exec(
        &mut left,
        "CREATE INDEX vec_docs_hnsw ON vec_docs USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      set.reload_all().await?;

      let table_id = set
        .node(0)
        .probe()
        .dir
        .borrow()
        .table(set.auth.tenant_id, set.auth.db_id, "vec_docs")
        .map(|table| table.meta.table_id.get())
        .ok_or_else(|| message("vec_docs descriptor missing"))?;
      for index in 0..set.node_li.len() {
        assert!(
          set.node(index).tier2.has_hnsw(table_id),
          "node {index} did not restore the HNSW definition"
        );
      }

      assert_eq!(
        scalar(
          &exec(
            &mut right,
            "SELECT l2_distance('[0,0,0]'::vector, '[3,4,0]'::vector)",
          )
          .await?
        ),
        "5.0"
      );
      exec(&mut right, "INSERT INTO vec_docs VALUES (3, '[1,1,1]')").await?;
      assert_eq!(
        scalar(&exec(&mut left, "SELECT count(*) FROM vec_docs").await?),
        "3"
      );

      exec(&mut right, "DROP INDEX vec_docs_hnsw").await?;
      set.reload_all().await?;
      for index in 0..set.node_li.len() {
        assert!(
          !set.node(index).tier2.has_hnsw(table_id),
          "node {index} kept a dropped HNSW definition"
        );
      }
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
        // holder would when its PD TSO lease runs out.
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

      // The final lease holder installs its namespaced PD GC barrier.
      let coordinator = GcCoordinator::new(set.node(0).probe().keyspace, 0);
      let bound = coordinator
        .advance(
          &set.node(0).backend.cluster().clone(),
          1_000,
          600,
          budget,
          None,
        )
        .await?;
      assert_eq!(bound.txn_safe_point, 1_000);
      let state = set.node(0).backend.cluster().get_gc_state(keyspace).await?;
      assert!(
        state.barrier_li.iter().any(
          |barrier| barrier.barrier_id == coordinator.service_id() && barrier.barrier_ts == 1_000
        ),
        "the leased barrier is missing from the PD GC state"
      );
      Ok(())
    }))
  })
}

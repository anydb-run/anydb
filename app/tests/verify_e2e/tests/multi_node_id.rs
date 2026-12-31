//! Cluster-global identifier allocation without node-to-node communication.

mod support;

use std::collections::BTreeSet;

use anydb_autoid::{AutoIdKey, AutoIdKind, KvAutoIdStore, SysIdAllocator};
use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_catalog::{FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::AnyDbConfig;
use anydb_verify_e2e::{TestResult, VerifyError, message, mock_runtime};
use support::{NodeSet, exec, on_test_stack, scalar};

/// Allocator bound to one node's shared storage backend.
type NodeSysId = SysIdAllocator<KvAutoIdStore<ScopedMemKvStore>>;

/// Builds one system identifier allocator per node over its shared backend.
///
/// The engine planes stay crate-internal, so the suite binds its own allocator
/// to the same storage client and observes the shared durable watermarks
/// without widening the engine surface.
fn sys_id_li(set: &NodeSet) -> Result<Vec<NodeSysId>, VerifyError> {
  let cfg = AnyDbConfig::default();
  set
    .node_li
    .iter()
    .map(|node| {
      SysIdAllocator::new(KvAutoIdStore::new(node.backend.clone()), cfg.autoid)
        .map_err(|err| message(err.to_string()))
    })
    .collect()
}

#[test]
fn three_nodes_allocate_disjoint_oids_and_table_ids() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(3).await?;
      let budget = TimeoutBudget::empty();
      let org = OrgId::new(set.auth.tenant_id.get());
      let db = DatabaseId::new(set.auth.db_id.get());
      set.reload_all().await?;
      let mut probe = set.session(0);
      assert_eq!(scalar(&exec(&mut probe, "SELECT 1").await?), "1");
      let mut oid_set = BTreeSet::new();
      let mut table_set = BTreeSet::new();
      let mut phys_set = BTreeSet::new();
      let sys_id_li = sys_id_li(&set)?;

      for sys_id in &sys_id_li {
        for _ in 0..16 {
          let oid = sys_id.next_oid(org, db, 0, budget).await?;
          assert!(oid >= FIRST_USER_OID);
          assert!(oid_set.insert(oid), "duplicate oid {oid}");
        }
        for _ in 0..8 {
          let table_id = sys_id.next_table_id(0, budget).await?;
          assert!(table_set.insert(table_id), "duplicate logical table id");
          let phys = sys_id.next_phys_table_id(0, budget).await?;
          assert!(phys >= FIRST_USER_PHYS_TABLE_ID);
          assert!(phys_set.insert(phys), "duplicate physical table id");
        }
      }
      assert_eq!(oid_set.len(), 48);
      assert_eq!(table_set.len(), 24);
      assert_eq!(phys_set.len(), 24);
      Ok(())
    }))
  })
}

#[test]
fn auto_id_column_sequence_never_collides_across_nodes() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(3).await?;
      let budget = TimeoutBudget::empty();
      let key = AutoIdKey::column(set.auth.tenant_id.get(), set.auth.db_id.get(), 1, 1);
      let mut seen = BTreeSet::new();
      for node in &set.node_li {
        for _ in 0..12 {
          let value = node
            .probe()
            .auto_id
            .alloc_one_budget(key, AutoIdKind::RowId, 0, budget)
            .await
            .map_err(|err| message(err.to_string()))?;
          assert!(seen.insert(value), "duplicate auto-id {value}");
        }
      }
      assert_eq!(seen.len(), 36);
      Ok(())
    }))
  })
}

#[test]
fn row_and_gin_document_domains_stay_disjoint_per_node() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(3).await?;
      let budget = TimeoutBudget::empty();
      let org = OrgId::new(set.auth.tenant_id.get());
      let db = DatabaseId::new(set.auth.db_id.get());
      let mut row_set = BTreeSet::new();
      let mut gin_set = BTreeSet::new();
      let sys_id_li = sys_id_li(&set)?;
      for sys_id in &sys_id_li {
        for _ in 0..12 {
          assert!(row_set.insert(sys_id.next_row_id(org, db, 0, budget).await?));
          assert!(gin_set.insert(sys_id.next_gin_doc_id(org, db, 0, budget).await?));
        }
      }
      assert_eq!(row_set.len(), 36);
      assert_eq!(gin_set.len(), 36);
      Ok(())
    }))
  })
}

#[test]
fn invalidation_scopes_do_not_cross_org_or_database() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let budget = TimeoutBudget::empty();
      let org = OrgId::new(set.auth.tenant_id.get());
      let db = DatabaseId::new(set.auth.db_id.get());
      let other_org = OrgId::new(org.get().saturating_add(1));
      let other_db = DatabaseId::new(db.get().saturating_add(1));
      let sys_id_li = sys_id_li(&set)?;

      for sys_id in &sys_id_li {
        sys_id.next_oid(org, db, 0, budget).await?;
        sys_id.next_oid(org, other_db, 0, budget).await?;
        sys_id.next_oid(other_org, db, 0, budget).await?;
      }

      // Dropping one database window must leave the other two resident.
      let sys_id = &sys_id_li[0];
      assert!(sys_id.invalidate_db(org.get(), db.get()) > 0);
      assert!(sys_id.invalidate_org(other_org.get()) > 0);
      assert!(
        sys_id.invalidate_db(org.get(), other_db.get()) > 0,
        "an unrelated org invalidation evicted this database window"
      );
      Ok(())
    }))
  })
}

#[test]
fn a_shared_watermark_rebase_fences_every_node_after_invalidation() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let budget = TimeoutBudget::empty();
      let org = OrgId::new(set.auth.tenant_id.get());
      let db = DatabaseId::new(set.auth.db_id.get());
      let key = AutoIdKey::system(AutoIdKind::Oid, org.get(), db.get());
      let sys_id_li = sys_id_li(&set)?;

      let first = sys_id_li[0].next_oid(org, db, 0, budget).await?;
      assert_eq!(first, FIRST_USER_OID);

      let rebase = i64::from(FIRST_USER_OID) + 1_000_000;
      sys_id_li[1]
        .force_rebase(key, AutoIdKind::Oid, rebase, budget)
        .await?;

      // A resident window may still hand out its reserved range; after it is
      // invalidated the next node must observe the shared durable watermark.
      sys_id_li[0].invalidate_db(org.get(), db.get());
      let after = sys_id_li[0].next_oid(org, db, 0, budget).await?;
      assert!(
        i64::from(after) >= rebase,
        "stale resident window escaped the rebased watermark: {after}"
      );

      let from_peer = sys_id_li[1].next_oid(org, db, 0, budget).await?;
      assert_ne!(after, from_peer, "the rebased window collided");
      Ok(())
    }))
  })
}

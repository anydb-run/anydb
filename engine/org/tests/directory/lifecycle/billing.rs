//! Billing directory pagination, org binding integrity and filtered tail cursor.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, EngineKind, TimeoutBudget};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_org::{
  DbRequest, DbResourceState, DbResourceVisibility, Error, SYS_ORG, register_db_retire_handler,
};
use hio::MockRuntime;

use super::{Engine, RetireGuard, RetireHandler, TestResult, bind_only_pg, open_store};

#[test]
fn billing_resource_pages_join_reservations_and_include_retiring_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let mut meta = store.get_org(org, budget).await?.expect("org");
    meta.name = "acme".into();
    store.upsert_org(&meta, budget).await?;
    let engine = Engine::new(EngineKind::Pg);
    let req1 = DbRequest {
      source: 2,
      binding: 42,
      namespace: 7,
      ticket: 1,
    };
    let first = store
      .create_db(req1, &engine, "shop", b"fixture", budget)
      .await?;
    let second = store
      .create_db(
        DbRequest { ticket: 2, ..req1 },
        &engine,
        "market",
        b"fixture",
        budget,
      )
      .await?;
    let other_org = bind_only_pg(&store, 3, 43, budget).await?;
    let third = store
      .create_db(
        DbRequest {
          source: 3,
          binding: 43,
          namespace: 8,
          ticket: 3,
        },
        &engine,
        "other",
        b"fixture",
        budget,
      )
      .await?;

    // An unpublished install row never appears in the billing directory.
    engine.interrupt.set(true);
    assert!(matches!(
      store
        .create_db(
          DbRequest { ticket: 9, ..req1 },
          &engine,
          "pending",
          b"fixture",
          budget
        )
        .await,
      Err(Error::ProvisionPending)
    ));
    let pending_db = (*engine.interrupted_db.borrow()).expect("pending db id");
    assert!(matches!(
      store.get_billing_resource(org, pending_db, budget).await,
      Err(Error::ProvisionPending)
    ));
    engine.interrupt.set(false);

    // Retiring one database keeps its row visible with the retired marker.
    let handler = Rc::new(RetireHandler::new(3));
    handler.fail_cleanup_at.set(Some(2));
    register_db_retire_handler(EngineKind::Pg, Rc::clone(&handler));
    let _guard = RetireGuard(EngineKind::Pg);
    assert!(matches!(
      store
        .delete_db(
          org,
          second.resource.db_id,
          second.resource.reservation.token,
          budget
        )
        .await,
      Err(Error::DbRetire(_))
    ));

    let mut cursor = None;
    let mut seen = Vec::new();
    loop {
      let page = store.list_billing_resource_li(cursor, 1, budget).await?;
      assert!(page.entry_li.len() <= 1);
      for entry in page.entry_li {
        seen.push(entry);
      }
      match page.next_after {
        Some(next) => cursor = Some(next),
        None => break,
      }
    }
    assert_eq!(seen.len(), 3);
    assert!(
      seen
        .windows(2)
        .all(|pair| { (pair[0].org_id, pair[0].db_id) < (pair[1].org_id, pair[1].db_id) })
    );
    let exact = store.list_billing_resource_li(None, 3, budget).await?;
    assert_eq!(exact.entry_li.len(), 3);
    assert_eq!(exact.next_after, None);
    let shop = seen
      .iter()
      .find(|entry| entry.db_id == first.resource.db_id)
      .expect("shop entry");
    assert_eq!(shop.org_id, org);
    assert_eq!(shop.org_name.as_str(), "acme");
    assert_eq!(shop.engine, EngineKind::Pg);
    assert_eq!(shop.name.as_str(), "shop");
    assert_eq!(shop.namespace, 7);
    assert_eq!(shop.source, 2);
    assert_eq!(shop.binding, 42);
    assert_eq!(shop.ticket, 1);
    assert_eq!(shop.user_id, first.resource.user_id);
    assert_eq!(shop.role_id, first.resource.role_id);
    assert!(!shop.retired);
    let market = seen
      .iter()
      .find(|entry| entry.db_id == second.resource.db_id)
      .expect("market entry");
    assert!(market.retired);
    let other = seen
      .iter()
      .find(|entry| entry.db_id == third.resource.db_id)
      .expect("other entry");
    assert_eq!(other.org_id, other_org);
    assert_eq!(other.source, 3);
    assert_eq!(other.binding, 43);
    assert_eq!(other.namespace, 8);
    let point = store
      .get_billing_resource(org, first.resource.db_id, budget)
      .await?
      .expect("shop point entry");
    assert_eq!(point, *shop);
    let retired_point = store
      .get_billing_resource(org, second.resource.db_id, budget)
      .await?
      .expect("retired point entry");
    assert!(retired_point.retired);
    assert_eq!(retired_point.db_id, second.resource.db_id);
    assert!(
      store
        .get_billing_resource(org, DatabaseId::new(u64::MAX), budget)
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn raw_binding_key(source: u64, binding: u64) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&((SYS_ORG as u64) ^ (1_u64 << 63)).to_be_bytes());
  key.extend_from_slice(b"_r");
  key.push(b'b');
  key.extend_from_slice(&source.to_be_bytes());
  key.extend_from_slice(&binding.to_be_bytes());
  key
}

async fn rewrite_binding_row(
  cluster: &MockKvCluster,
  source: u64,
  binding: u64,
  value: Option<u64>,
) -> Result<(), Box<dyn error::Error>> {
  let kv = cluster.scoped_by_name("anydb")?;
  let op = match value {
    Some(org) => WriteOp::Put(org.to_be_bytes().to_vec()),
    None => WriteOp::Delete,
  };
  kv.write_batch(
    &[WriteItem {
      key: raw_binding_key(source, binding),
      op,
      cond: WriteCond::None,
    }],
    None,
  )
  .await?;
  Ok(())
}

#[test]
fn billing_directory_requires_matching_org_binding() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let engine = Engine::new(EngineKind::Pg);
    let req = DbRequest {
      source: 2,
      binding: 42,
      namespace: 7,
      ticket: 1,
    };
    let created = store
      .create_db(req, &engine, "shop", b"fixture", budget)
      .await?;
    let db_id = created.resource.db_id;
    assert_eq!(
      store
        .list_billing_resource_li(None, 10, budget)
        .await?
        .entry_li
        .len(),
      1
    );
    assert!(
      store
        .get_billing_resource(org, db_id, budget)
        .await?
        .is_some()
    );

    // A binding row pointing at another org rejects the directory page.
    rewrite_binding_row(&cluster, 2, 42, Some(org.get() + 1)).await?;
    assert!(matches!(
      store.list_billing_resource_li(None, 10, budget).await,
      Err(Error::CorruptValue)
    ));
    assert!(matches!(
      store.get_billing_resource(org, db_id, budget).await,
      Err(Error::CorruptValue)
    ));

    // A missing binding row also rejects the directory page.
    rewrite_binding_row(&cluster, 2, 42, None).await?;
    assert!(matches!(
      store.list_billing_resource_li(None, 10, budget).await,
      Err(Error::CorruptKey)
    ));
    assert!(matches!(
      store.get_billing_resource(org, db_id, budget).await,
      Err(Error::CorruptKey)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn directory_pagination_ends_on_filtered_tail_and_reports_disabled_user() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let engine = Engine::new(EngineKind::Pg);
    let req = DbRequest {
      source: 2,
      binding: 42,
      namespace: 0,
      ticket: 1,
    };
    let mut created = Vec::new();
    for (ticket, name) in [(1, "shop"), (2, "market"), (3, "other")] {
      created.push(
        store
          .create_db(
            DbRequest { ticket, ..req },
            &engine,
            name,
            b"fixture",
            budget,
          )
          .await?,
      );
    }
    let disabled = created.last().expect("third resource");
    store
      .set_user_disabled(org, disabled.resource.user_id, true, budget)
      .await?;
    let entry = store
      .get_db_resource_entry(org, disabled.resource.db_id, budget)
      .await?
      .expect("resource entry");
    assert_eq!(entry.state, DbResourceState::Unavailable);

    // The filtered tail must not emit a cursor past the last visible row.
    let published = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::Published, budget)
      .await?;
    assert_eq!(published.entry_li.len(), 2);
    assert_eq!(published.next_after, None);
    let exact = store
      .list_db_resource_li(org, None, 2, DbResourceVisibility::Published, budget)
      .await?;
    assert_eq!(exact.entry_li.len(), 2);
    assert_eq!(exact.next_after, None);
    let all = store
      .list_db_resource_li(org, None, 3, DbResourceVisibility::All, budget)
      .await?;
    assert_eq!(all.entry_li.len(), 3);
    assert_eq!(all.next_after, None);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

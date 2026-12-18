//! Atomic name reservation under a stable upstream binding.
use std::{cell::Cell, error};

use anydb_base::{AuthCredential, EngineKind, OrgId, TimeoutBudget};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  DbEngine, DbInstall, DbRequest, EnabledEngineSet, Error, InstallFuture, Result as OrgResult,
  TiKvOrgStore,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

struct Engine(EngineKind);

impl DbEngine for Engine {
  fn kind(&self) -> EngineKind {
    self.0
  }
  fn keyspace_id(&self) -> u32 {
    1
  }
  fn credential(&self, raw: &[u8]) -> OrgResult<AuthCredential> {
    Ok(match self.0 {
      EngineKind::Pg => AuthCredential::ScramSha256(raw.to_vec()),
      _ => AuthCredential::ValkeySha256([7; 32]),
    })
  }
  fn install<'a>(&'a self, _: &'a DbInstall, _: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

struct FlakyEngine {
  kind: EngineKind,
  failed: Cell<bool>,
}

impl DbEngine for FlakyEngine {
  fn kind(&self) -> EngineKind {
    self.kind
  }
  fn keyspace_id(&self) -> u32 {
    1
  }
  fn credential(&self, raw: &[u8]) -> OrgResult<AuthCredential> {
    Ok(match self.kind {
      EngineKind::Pg => AuthCredential::ScramSha256(raw.to_vec()),
      _ => AuthCredential::ValkeySha256([7; 32]),
    })
  }
  fn install<'a>(&'a self, _: &'a DbInstall, _: TimeoutBudget) -> InstallFuture<'a> {
    if !self.failed.replace(true) {
      return Box::pin(async { Err(Error::InvalidReservation) });
    }
    Box::pin(async { Ok(()) })
  }
}

#[test]
fn reservation_is_idempotent_and_scoped_to_source_and_engine() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let store = TiKvOrgStore::new(client.clone());
    let budget = TimeoutBudget::empty();
    let req = DbRequest {
      source: 2,
      namespace: 0,
      binding: 42,
      ticket: u64::MAX,
    };
    let pg = EngineKind::Pg;
    let vk = EngineKind::Valkey;
    assert!(matches!(
      store
        .create_db(req, &Engine(pg), "shop", b"fixture", budget)
        .await,
      Err(Error::UnknownOrg)
    ));
    let id = store.ensure_bound_org(2, 42, budget).await?;
    assert!(store.lookup_db(req, budget).await?.is_none());
    let (first, second) = hio::join(
      store.create_db(req, &Engine(pg), "shop", b"fixture", budget),
      store.create_db(req, &Engine(pg), "shop", b"fixture", budget),
    )
    .await;
    let row = first?;
    assert_eq!(row, second?);
    assert_eq!(row.resource.reservation.org_id, id);
    let store = TiKvOrgStore::new(client);
    assert_eq!(
      store
        .create_db(req, &Engine(pg), "shop", b"fixture", budget)
        .await?,
      row
    );
    assert_eq!(store.lookup_db(req, budget).await?, Some(row.clone()));
    for (engine, name) in [(pg, "other"), (vk, "shop")] {
      assert!(matches!(
        store
          .create_db(req, &Engine(engine), name, b"fixture", budget)
          .await,
        Err(Error::RequestConflict)
      ));
    }
    let next = DbRequest { ticket: 2, ..req };
    assert!(matches!(
      store
        .create_db(next, &Engine(pg), "shop", b"fixture", budget)
        .await,
      Err(Error::DatabaseExists)
    ));
    assert_eq!(store.lookup_db(next, budget).await?, None);
    let valkey = store
      .create_db(next, &Engine(vk), "shop", b"fixture", budget)
      .await?;
    assert_ne!(row.resource.db_id, valkey.resource.db_id);
    let other = store.ensure_bound_org(3, 42, budget).await?;
    assert_eq!(store.lookup_org_binding(id, budget).await?, Some((2, 42)));
    assert_eq!(
      store.lookup_org_binding(other, budget).await?,
      Some((3, 42))
    );
    assert_eq!(
      store
        .lookup_org_binding(OrgId::new(999_999), budget)
        .await?,
      None
    );
    let other_req = DbRequest { source: 3, ..req };
    assert_eq!(store.lookup_db(other_req, budget).await?, None);
    let foreign = store
      .create_db(other_req, &Engine(pg), "shop", b"fixture", budget)
      .await?;
    assert_ne!(foreign.resource.db_id, row.resource.db_id);
    assert_eq!(foreign.resource.reservation.org_id, other);

    let sibling = DbRequest { binding: 43, ..req };
    let sibling_id = store.ensure_bound_org(2, 43, budget).await?;
    let other_ticket = DbRequest {
      ticket: 3,
      ..sibling
    };
    let (left, right) = hio::join(
      store.create_db(sibling, &Engine(pg), "shop", b"fixture", budget),
      store.create_db(other_ticket, &Engine(pg), "shop", b"fixture", budget),
    )
    .await;
    let (winner, loser) = match (left, right) {
      (Ok(winner), Err(Error::DatabaseExists)) => (winner, other_ticket),
      (Err(Error::DatabaseExists), Ok(winner)) => (winner, sibling),
      result => panic!("unexpected race result {result:?}"),
    };
    assert_eq!(winner.resource.reservation.org_id, sibling_id);
    assert_ne!(winner.resource.db_id, row.resource.db_id);
    assert_eq!(store.lookup_db(loser, budget).await?, None);

    let original = store.get_org(id, budget).await?.expect("org");
    let roles = store.list_role_li(id, budget).await?;
    let (bind_user, _) = store
      .create_user(id, "suspended_user", None, budget)
      .await?;
    let before_stop = cluster.prewrite_call_cnt();
    let (stopped_org, stop_ts) = store.set_org_suspended(2, 42, true, budget).await?;
    assert_eq!(stopped_org, id);
    assert!(stop_ts.get() > 0);
    let stopped = cluster.prewrite_call_cnt();
    assert!(stopped > before_stop);
    for _ in 0..2 {
      assert_eq!(store.set_org_suspended(2, 42, true, budget).await?.0, id);
      assert_eq!(cluster.prewrite_call_cnt(), stopped);
      assert_eq!(store.ensure_bound_org(2, 42, budget).await?, id);
      assert!(store.upsert_org(&original, budget).await.is_err());
      for role in &roles {
        assert!(matches!(
          store
            .bind_login(id, bind_user.user_id, role.engine, role.role_id, budget)
            .await,
          Err(Error::OrgSuspended)
        ));
      }
      for r in [req, next] {
        assert!(matches!(
          store.lookup_db(r, budget).await,
          Err(Error::EngineDisabled { .. })
        ));
      }
      assert!(matches!(
        store
          .create_db(req, &Engine(pg), "shop", b"fixture", budget)
          .await,
        Err(Error::EngineDisabled { .. })
      ));
      assert_eq!(
        store.lookup_db(other_req, budget).await?,
        Some(foreign.clone())
      );
    }
    let before_resume = cluster.prewrite_call_cnt();
    store.set_org_suspended(2, 42, false, budget).await?;
    let resumed = cluster.prewrite_call_cnt();
    assert!(resumed > before_resume);
    for _ in 0..2 {
      store.set_org_suspended(2, 42, false, budget).await?;
      assert_eq!(cluster.prewrite_call_cnt(), resumed);
    }
    assert_eq!(store.list_role_li(id, budget).await?, roles);
    assert_eq!(store.get_org(id, budget).await?, Some(original));
    assert_eq!(store.lookup_db(req, budget).await?, Some(row));

    // A login disabled on its own stays disabled across stop and resume.
    let mut disabled = roles[0].clone();
    disabled.can_login = false;
    store.alter_role(&disabled, budget).await?;
    let active_login = roles
      .iter()
      .find(|role| role.role_id != disabled.role_id && role.can_login)
      .expect("an active role");
    store.set_org_suspended(2, 42, true, budget).await?;
    store.set_org_suspended(2, 42, false, budget).await?;
    assert!(matches!(
      store
        .bind_login(
          id,
          bind_user.user_id,
          disabled.engine,
          disabled.role_id,
          budget
        )
        .await,
      Err(Error::RoleNotAuthorized)
    ));
    assert!(active_login.user_id.is_some());
    assert!(
      matches!(
        store
          .bind_login(
            id,
            bind_user.user_id,
            active_login.engine,
            active_login.role_id,
            budget
          )
          .await,
        Err(Error::BindConflict { .. })
      ),
      "a role already bound to its default user must not be stolen"
    );
    let after = store.list_role_li(id, budget).await?;
    assert!(
      after
        .iter()
        .find(|role| role.role_id == disabled.role_id)
        .is_some_and(|role| !role.can_login)
    );
    let mut meta = store.get_org(id, budget).await?.expect("bound org");
    meta.enabled_engine_set = EnabledEngineSet::NONE;
    meta.enabled_engine_set.insert(vk);
    store.upsert_org(&meta, budget).await?;
    assert!(matches!(
      store.lookup_db(req, budget).await,
      Err(Error::EngineDisabled { .. })
    ));
    assert!(matches!(
      store
        .create_db(req, &Engine(pg), "shop", b"fixture", budget)
        .await,
      Err(Error::EngineDisabled { .. })
    ));
    assert_eq!(store.lookup_db(next, budget).await?, Some(valkey));
    assert_eq!(store.list_org_li(budget).await?.len(), 3);
    Ok(())
  })
}

#[test]
fn lookup_db_is_read_only_during_recovery_and_revocation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let store = TiKvOrgStore::new(client);
    let budget = TimeoutBudget::empty();
    let org = store.ensure_bound_org(5, 9, budget).await?;
    let req = DbRequest {
      source: 5,
      namespace: 0,
      binding: 9,
      ticket: 3,
    };
    assert!(store.lookup_db(req, budget).await?.is_none());
    let before_miss = cluster.prewrite_call_cnt();
    assert!(store.lookup_db(req, budget).await?.is_none());
    assert_eq!(cluster.prewrite_call_cnt(), before_miss);

    let flaky = FlakyEngine {
      kind: EngineKind::Pg,
      failed: Cell::new(false),
    };
    assert!(matches!(
      store
        .create_db(req, &flaky, "shop", b"fixture", budget)
        .await,
      Err(Error::InvalidReservation)
    ));
    let before_pending = cluster.prewrite_call_cnt();
    assert!(matches!(
      store.lookup_db(req, budget).await,
      Err(Error::ProvisionPending)
    ));
    assert_eq!(cluster.prewrite_call_cnt(), before_pending);
    let row = store
      .create_db(req, &flaky, "shop", b"fixture", budget)
      .await?;
    assert_eq!(store.lookup_db(req, budget).await?, Some(row.clone()));

    let roles = store.list_role_li(org, budget).await?;
    let (bind_user, _) = store.create_user(org, "revoked_user", None, budget).await?;
    let revoked = roles
      .iter()
      .find(|role| role.can_login)
      .cloned()
      .ok_or("missing active role")?;
    let mut disabled = revoked.clone();
    disabled.can_login = false;
    store.alter_role(&disabled, budget).await?;
    let before_revoked = cluster.prewrite_call_cnt();
    let before_roles = store.list_role_li(org, budget).await?;
    assert_eq!(store.lookup_db(req, budget).await?, Some(row));
    assert_eq!(cluster.prewrite_call_cnt(), before_revoked);
    assert_eq!(store.list_role_li(org, budget).await?, before_roles);
    assert!(
      before_roles
        .iter()
        .any(|role| role.role_id == revoked.role_id && !role.can_login)
    );
    assert!(matches!(
      store
        .bind_login(
          org,
          bind_user.user_id,
          disabled.engine,
          disabled.role_id,
          budget
        )
        .await,
      Err(Error::RoleNotAuthorized)
    ));
    Ok(())
  })
}

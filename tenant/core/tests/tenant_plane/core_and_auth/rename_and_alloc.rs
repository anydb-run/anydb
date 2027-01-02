//! Rename, route, and allocator identity tests.

use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::CreateChildReq;
use anydb_spi_type::{EngineMask, TenantId};
use anydb_tenant::{Error, SourceBinding, TenantPlane};

use super::super::common::block_on;

#[test]
fn tenant_name_limit_counts_unicode_before_reserving_a_route() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let name = format!("{}🌳", "树".repeat(254));
    let root = TenantId::ROOT;
    let slug = Some("unicode");
    let too_long = format!("{name}树");
    assert!(matches!(
      plane.create_tenant(root, root, &too_long, slug).await,
      Err(Error::InvalidRow(_))
    ));
    let created = plane
      .create_tenant(root, root, &name, slug)
      .await
      .expect("255 characters");
    assert_eq!(created.name, name);
    assert_eq!(
      plane.resolve_route_slug("unicode").await.expect("route"),
      TenantId::new(created.tenant_id)
    );
  }));
}

#[test]
fn rename_is_atomic_across_route_child_and_quota() {
  block_on(Box::pin(async {
    let root = TenantId::ROOT;
    let plane = TenantPlane::new(MemKvStore::new()).unwrap();
    plane.bootstrap_root(EngineMask::ALL).await.unwrap();
    plane
      .mutate_tenant(root, root, |m| m.child_limit = 2)
      .await
      .unwrap();
    let first = plane
      .create_tenant(root, root, "old", Some("old"))
      .await
      .unwrap();
    let id = TenantId::new(first.tenant_id).unwrap();
    let other = plane
      .create_tenant(root, root, "occupied", Some("busy"))
      .await
      .unwrap();
    for (name, slug) in [("occupied", "available"), ("available", "busy")] {
      let result = plane
        .mutate_tenant(root, id, |m| {
          m.name = name.into();
          m.route_slug = Some(slug.into());
        })
        .await;
      assert_eq!(result, Err(Error::Conflict));
      assert_eq!(plane.cached_tenant(id).as_ref(), Some(&first));
      assert_eq!(plane.load_tenant(id).await.unwrap().as_ref(), Some(&first));
      assert_eq!(plane.resolve_route_slug("old").await.unwrap(), Some(id));
      assert_eq!(
        plane.resolve_route_slug("busy").await.unwrap(),
        TenantId::new(other.tenant_id)
      );
      assert_eq!(plane.resolve_route_slug("available").await.unwrap(), None);
    }
    let renamed = plane
      .mutate_tenant(root, id, |m| {
        m.name = "available".into();
        m.route_slug = Some("available".into());
      })
      .await
      .unwrap();
    assert_eq!(renamed.epoch, first.epoch + 1);
    assert_eq!(plane.resolve_route_slug("old").await.unwrap(), None);
    assert_eq!(
      plane.resolve_route_slug("available").await.unwrap(),
      Some(id)
    );
    assert_eq!(
      plane
        .mutate_tenant(root, id, |m| m.clone_from(&first))
        .await,
      Err(Error::Conflict)
    );
    assert!(plane.delete_tenant(root, id, false).await.unwrap());
    assert_eq!(plane.resolve_route_slug("available").await.unwrap(), None);
    assert_eq!(
      plane.children_of(root).await.unwrap(),
      vec![TenantId::new(other.tenant_id).unwrap()]
    );
    plane
      .create_tenant(root, root, "old", Some("old"))
      .await
      .unwrap();
  }));
}

#[test]
fn bound_child_keeps_its_route_and_releases_its_binding_only_on_retirement() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store.clone()).unwrap();
    let root = TenantId::ROOT;
    plane.bootstrap_root(EngineMask::ALL).await.unwrap();
    let parent = plane.create_tenant(root, root, "team", None).await.unwrap();
    let parent_id = TenantId::new(parent.tenant_id).unwrap();
    plane
      .mutate_tenant(root, parent_id, |m| m.child_limit = 2)
      .await
      .unwrap();
    let binding = SourceBinding::new(42, u64::MAX).unwrap();
    let child = plane
      .create_bound_child(parent_id, parent_id, "team", "team", binding)
      .await
      .unwrap();
    let id = TenantId::new(child.tenant_id).unwrap();
    assert_eq!(child.ancestor_li, [root.get(), parent_id.get(), id.get()]);
    assert_eq!(plane.source_binding(parent_id).await.unwrap(), None);
    let other_binding = SourceBinding::new(42, 2).unwrap();
    for (name, key) in [("team", other_binding), ("other", binding)] {
      assert_eq!(
        plane
          .create_bound_child(root, parent_id, name, "other", key)
          .await,
        Err(Error::Conflict)
      );
      assert_eq!(plane.resolve_route_slug("other").await.unwrap(), None);
    }
    let other = plane
      .create_bound_child(root, parent_id, "other", "other", other_binding)
      .await
      .unwrap();
    let other_id = TenantId::new(other.tenant_id).unwrap();
    assert!(other.tenant_id > child.tenant_id);
    let renamed = plane
      .mutate_tenant(parent_id, id, |m| m.name = "新名称".into())
      .await
      .unwrap();
    assert_eq!(renamed.route_slug.as_deref(), Some("team"));
    let cold = TenantPlane::new(store).unwrap();
    assert_eq!(cold.resolve_route_slug("team").await.unwrap(), Some(id));
    assert_eq!(cold.source_binding(id).await.unwrap(), Some(binding));
    assert!(cold.delete_tenant(root, id, false).await.unwrap());
    assert_eq!(cold.source_binding(id).await.unwrap(), None);
    assert_eq!(
      cold.source_binding(other_id).await.unwrap(),
      Some(other_binding)
    );
    let replacement = cold
      .create_bound_child(root, parent_id, "team", "team", binding)
      .await
      .unwrap();
    assert_ne!(replacement.tenant_id, child.tenant_id);
  }));
}

#[test]
fn bound_child_requires_canonical_positive_source_and_binding() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).unwrap();
    let root = TenantId::ROOT;
    plane.bootstrap_root(EngineMask::ALL).await.unwrap();
    for (source, binding) in [(0, 1), (1, 0), (0, 0)] {
      assert!(matches!(
        SourceBinding::new(source, binding),
        Err(Error::InvalidRow(_))
      ));
      assert!(matches!(
        plane
          .create_bound_child(
            root,
            root,
            "name",
            "slug",
            SourceBinding { source, binding }
          )
          .await,
        Err(Error::InvalidRow(_))
      ));
    }
    assert!(plane.children_of(root).await.unwrap().is_empty());
  }));
}

#[test]
fn fixed_id_and_auto_id_share_allocator_and_identity_rules() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).unwrap();
    let root = TenantId::ROOT;
    plane.bootstrap_root(EngineMask::ALL).await.unwrap();
    let id = TenantId::new(50).unwrap();
    let first = plane
      .create_child(CreateChildReq {
        caller: root,
        parent_id: root,
        name: "first",
        route_slug: Some("custom"),
        requested: Some(id),
        timeout: Some(42),
      })
      .await
      .unwrap();
    assert_eq!(first.timeout_ceiling, 42);
    assert_eq!(
      plane
        .create_child(CreateChildReq {
          caller: root,
          parent_id: root,
          name: "other",
          route_slug: Some("other"),
          requested: Some(id),
          timeout: None,
        })
        .await,
      Err(Error::Conflict)
    );
    assert_eq!(plane.resolve_route_slug("other").await.unwrap(), None);
    let next = plane
      .create_tenant(root, root, "other", Some("other"))
      .await
      .unwrap();
    assert_eq!(next.tenant_id, 51);
    for name in ["  ".to_owned(), "中".repeat(256)] {
      assert!(
        plane
          .mutate_tenant(root, id, |m| m.name = name)
          .await
          .is_err()
      );
    }
    assert!(
      plane
        .mutate_tenant(root, id, |m| m.ancestor_li.clear())
        .await
        .is_err()
    );
    assert!(
      plane
        .mutate_tenant(root, id, |m| m.tenant_id = 51)
        .await
        .is_err()
    );
    assert!(
      plane
        .mutate_tenant(root, id, |m| m.route_slug = Some("-invalid".into()))
        .await
        .is_err()
    );
    assert_eq!(plane.load_tenant(id).await.unwrap(), Some(first));
    let changed = plane
      .mutate_tenant(root, id, |m| m.name = "changed".into())
      .await
      .unwrap();
    assert_eq!(changed.route_slug.as_deref(), Some("custom"));
    plane
      .mutate_tenant(root, id, |m| m.route_slug = None)
      .await
      .unwrap();
    assert_eq!(plane.resolve_route_slug("custom").await.unwrap(), None);
  }));
}

#[test]
fn explicit_id_can_fill_a_gap_but_cannot_revive_a_retired_tenant() {
  block_on(Box::pin(async {
    let root = TenantId::ROOT;
    let plane = TenantPlane::new(MemKvStore::new()).unwrap();
    plane.bootstrap_root(EngineMask::ALL).await.unwrap();
    plane
      .mutate_tenant(root, root, |m| m.child_limit = 2)
      .await
      .unwrap();
    plane
      .create_child(CreateChildReq {
        caller: root,
        parent_id: root,
        name: "last",
        route_slug: None,
        requested: TenantId::new(9),
        timeout: None,
      })
      .await
      .unwrap();
    let id = TenantId::new(7).unwrap();
    plane
      .create_child(CreateChildReq {
        caller: root,
        parent_id: root,
        name: "gap",
        route_slug: None,
        requested: Some(id),
        timeout: None,
      })
      .await
      .unwrap();
    plane.delete_tenant(root, id, false).await.unwrap();
    assert_eq!(
      plane
        .create_child(CreateChildReq {
          caller: root,
          parent_id: root,
          name: "gap",
          route_slug: Some("new"),
          requested: Some(id),
          timeout: None,
        })
        .await,
      Err(Error::Conflict)
    );
    let fresh = plane
      .create_tenant(root, root, "gap", Some("new"))
      .await
      .unwrap();
    assert_eq!(fresh.tenant_id, 10);
  }));
}

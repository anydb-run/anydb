//! Resource group binding of the durable org control-plane store.

use std::error;

use anydb_base::TimeoutBudget;
use anydb_kv_mock::MockCluster;
use anydb_org::{OrgLoader, TiKvOrgStore};
use hio::MockRuntime;

use crate::support::{
  login::{SnapSpec, login_snapshot, snapshot_of},
  recording_client::RecordingClient,
  write_snapshot,
};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn org_control_plane_uses_internal_group_across_org_switch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = RecordingClient::new(cluster, codec);
    let probe = client.clone();
    let store = TiKvOrgStore::new(client.clone()).with_resource_group("anydb_internal");
    assert_eq!(
      probe.applied_resource_group().as_deref(),
      Some("anydb_internal"),
      "the org control plane must be bound to the internal resource group"
    );

    let first = login_snapshot();
    write_snapshot(&client, None, &first, TimeoutBudget::empty()).await?;
    let mut second = snapshot_of(&SnapSpec {
      org_id: 8,
      name: "beta",
      role_name: "app",
      with_role: false,
      with_acl: false,
      with_binding: false,
    });
    second.commit_ts = first.commit_ts;
    write_snapshot(&client, None, &second, TimeoutBudget::empty()).await?;

    let acme = store
      .load_by_name("acme", TimeoutBudget::empty())
      .await?
      .expect("first org must load");
    let beta = store
      .load_by_name("beta", TimeoutBudget::empty())
      .await?
      .expect("second org must load");
    assert_eq!(acme.meta.org_id, first.meta.org_id);
    assert_eq!(beta.meta.org_id, second.meta.org_id);
    assert_eq!(
      probe.applied_resource_group().as_deref(),
      Some("anydb_internal"),
      "switching the loaded org must keep the internal group"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

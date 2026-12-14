//! Explicit `--keyspace-id` mode of the deterministic daemon.
//!
//! The daemon instance and every engine listener resolve their keyspace
//! through one constructor, so an explicit id pins both planes to the same
//! keyspace without registering or reallocating a named rival on the
//! simulator cluster.

use std::error;

use anydb_base::KeyspaceId;
use anydb_kv_mock::MockCluster;
use anydb_srv_mock::module::mock_keyspace_codec;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn explicit_keyspace_id_is_shared_by_instance_and_listeners() -> TestResult {
  let cluster = MockCluster::new();
  let id = KeyspaceId::new(5)?;
  let codec = mock_keyspace_codec(&cluster, "custom", Some(id))?;
  assert_eq!(codec.id(), id);
  assert_eq!(codec.name(), "custom");
  // The explicit id never registers a name, so no listener arm can allocate
  // a rival keyspace id that would hide the instance's data.
  assert!(cluster.codec("custom").is_err());
  Ok(())
}

#[test]
fn named_resolution_allocates_one_stable_keyspace() -> TestResult {
  let cluster = MockCluster::new();
  let first = mock_keyspace_codec(&cluster, "custom", None)?;
  let second = mock_keyspace_codec(&cluster, "custom", None)?;
  assert_eq!(first.id(), second.id());
  assert_eq!(first.name(), "custom");
  // A distinct prefix keeps its own identifier on the shared cluster.
  let other = mock_keyspace_codec(&cluster, "other", None)?;
  assert_ne!(other.id(), first.id());
  Ok(())
}

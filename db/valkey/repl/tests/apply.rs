//! Store-backed inbound applier for snapshots and online write commands.

use anydb_base::{DatabaseId, TenantId};
use anydb_engine_spi::CdcOrigin;
use anydb_kv::{CdcPollReq, CdcSource};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{QueueCfg, ValkeyQueue};
use anydb_valkey_repl::{
  HashField, REPL_SOURCE_TAG, ReplPos, ReplicaAction, ReplicaApply, ReplicaWrite, SnapshotEntry,
  SnapshotValue, ValkeyStoreApply, source_tag,
};
use anydb_valkey_store::{ValkeyKeyspace, ValkeyStore};

fn tenant() -> TenantId {
  TenantId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn applier(cluster: &MockCluster) -> ValkeyStoreApply<MockTiKvClient> {
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let store_client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let queue_client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(store_client, keyspace.clone(), tenant(), db()).unwrap();
  let queue =
    ValkeyQueue::new(queue_client, keyspace, tenant(), db(), QueueCfg::default()).unwrap();
  ValkeyStoreApply::new(store, queue, ReplPos::default()).unwrap()
}

fn write(arg_li: &[&[u8]], origin: CdcOrigin) -> ReplicaAction {
  ReplicaAction::Write(ReplicaWrite {
    arg_li: arg_li.iter().map(|arg| arg.to_vec()).collect(),
    origin,
  })
}

fn tagged(arg_li: &[&[u8]]) -> ReplicaAction {
  write(arg_li, CdcOrigin::Replica(source_tag()))
}

#[test]
fn online_commands_land_in_the_tagged_store() {
  let runtime = hio::MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    applier
      .apply(tagged(&[b"SET", b"k", b"v"]))
      .await
      .expect("tagged SET applies");
    assert_eq!(
      applier.store().get(b"k").await.expect("read key"),
      Some(b"v".to_vec())
    );

    let codec = cluster.codec("anydb").unwrap();
    let (start, end) = codec.mce_bound();
    let unfiltered = cluster
      .poll_commit(CdcPollReq {
        observed_start: start,
        observed_end: end,
        checkpoint_ts: 0,
        filter_loop: false,
        extra_op_old_value: false,
      })
      .await
      .expect("unfiltered poll");
    assert!(
      unfiltered
        .row_li
        .iter()
        .any(|row| row.txn_source == u64::from(REPL_SOURCE_TAG)),
      "an applied command must commit with the inbound txn_source"
    );
  });
}

#[test]
fn snapshot_entries_install_string_and_hash_values() {
  let runtime = hio::MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    applier
      .apply(ReplicaAction::Snapshot(SnapshotEntry {
        db_id: 2,
        key: b"snap".to_vec(),
        expire_at_ms: None,
        value: SnapshotValue::String(b"snapval".to_vec()),
      }))
      .await
      .expect("string snapshot installs");
    assert_eq!(
      applier.store().get(b"snap").await.expect("read string"),
      Some(b"snapval".to_vec())
    );

    applier
      .apply(ReplicaAction::Snapshot(SnapshotEntry {
        db_id: 2,
        key: b"hash".to_vec(),
        expire_at_ms: None,
        value: SnapshotValue::Hash(vec![HashField {
          field: b"f".to_vec(),
          value: b"hv".to_vec(),
          expire_at_ms: None,
        }]),
      }))
      .await
      .expect("hash snapshot installs");
    assert_eq!(
      applier
        .store()
        .hget(b"hash", b"f")
        .await
        .expect("read hash"),
      Some(b"hv".to_vec())
    );
  });
}

#[test]
fn list_and_stream_commands_use_the_queue() {
  let runtime = hio::MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    applier
      .apply(tagged(&[b"RPUSH", b"lst", b"a", b"b"]))
      .await
      .expect("RPUSH applies");
    assert_eq!(
      applier
        .queue()
        .lrange(b"lst", 0, -1)
        .await
        .expect("read list"),
      vec![b"a".to_vec(), b"b".to_vec()]
    );

    applier
      .apply(tagged(&[b"XADD", b"st", b"1-0", b"f", b"v"]))
      .await
      .expect("XADD applies");
    assert_eq!(applier.queue().xlen(b"st").await.expect("read stream"), 1);
  });
}

#[test]
fn untagged_commands_and_foreign_databases_are_rejected() {
  let runtime = hio::MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    assert!(
      applier
        .apply(write(&[b"SET", b"k", b"v"], CdcOrigin::Local))
        .await
        .is_err()
    );
    assert_eq!(applier.store().get(b"k").await.expect("read key"), None);
    assert!(applier.apply(tagged(&[b"SELECT", b"3"])).await.is_err());
    assert!(
      applier
        .apply(ReplicaAction::Snapshot(SnapshotEntry {
          db_id: 3,
          key: b"other".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::String(b"x".to_vec()),
        }))
        .await
        .is_err()
    );
  });
}

#[test]
fn resync_actions_advance_the_checkpoint() {
  let runtime = hio::MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    let pos = ReplPos::new([b'a'; 40], 77);
    applier
      .apply(ReplicaAction::FullResync(pos))
      .await
      .expect("full resync");
    assert_eq!(applier.checkpoint(), pos);
    applier
      .apply(ReplicaAction::Continue(Some([b'b'; 40])))
      .await
      .expect("continue");
    assert_eq!(applier.checkpoint().repl_id, [b'b'; 40]);
    assert_eq!(applier.checkpoint().offset, 77);
  });
}

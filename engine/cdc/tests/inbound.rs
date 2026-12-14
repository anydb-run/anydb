//! Inbound batch validation and key projection.

use anydb_base::{EngineKind, KeyspaceSlot, Tso};
use anydb_cdc::{
  CdcChange, CdcChangeBatch, Error, InboundChange, InboundGroup, to_kv_mutation_li,
  validate_inbound_batch, validate_inbound_group,
};
use anydb_engine_spi::{CdcOrigin, ChangeOp, DdlStatement};

fn change(op: ChangeOp, key: &[u8], value: Option<&[u8]>, start: u64, commit: u64) -> CdcChange {
  CdcChange {
    op,
    key: key.to_vec(),
    value: value.map(<[u8]>::to_vec),
    old_value: None,
    start_ts: Tso::new(start),
    commit_ts: Tso::new(commit),
    origin: CdcOrigin::Local,
  }
}

fn batch(change_li: Vec<CdcChange>, resolved: u64) -> CdcChangeBatch {
  CdcChangeBatch {
    slot: KeyspaceSlot::Engine(EngineKind::Pg),
    resolved_ts: Tso::new(resolved),
    change_li,
  }
}

#[test]
fn ordered_batch_projects_to_owned_mutation_li() {
  let input = batch(
    vec![
      change(ChangeOp::Put, b"a", Some(b"1"), 1, 2),
      change(ChangeOp::Delete, b"b", None, 1, 3),
    ],
    3,
  );
  assert!(validate_inbound_batch(&input).is_ok());
  let mutation_li = to_kv_mutation_li(&input).expect("valid batch");
  assert_eq!(mutation_li.len(), 2);
  assert_eq!(mutation_li[0].key, b"a");
  assert_eq!(mutation_li[0].value.as_deref(), Some(b"1".as_slice()));
  assert_eq!(mutation_li[1].key, b"b");
  assert!(mutation_li[1].value.is_none());
}

#[test]
fn out_of_order_batch_is_rejected() {
  let input = batch(
    vec![
      change(ChangeOp::Put, b"a", Some(b"1"), 1, 5),
      change(ChangeOp::Put, b"b", Some(b"2"), 1, 4),
    ],
    5,
  );
  assert!(matches!(
    validate_inbound_batch(&input),
    Err(Error::InboundOutOfOrder { .. })
  ));
}

#[test]
fn invalid_operation_payload_is_rejected() {
  let put_without_value = batch(vec![change(ChangeOp::Put, b"a", None, 1, 2)], 2);
  assert!(matches!(
    validate_inbound_batch(&put_without_value),
    Err(Error::InboundPutWithoutValue)
  ));

  let delete_with_value = batch(vec![change(ChangeOp::Delete, b"a", Some(b"1"), 1, 2)], 2);
  assert!(matches!(
    validate_inbound_batch(&delete_with_value),
    Err(Error::InboundDeleteWithValue)
  ));
}

#[test]
fn watermark_and_timestamp_invariant_is_rejected() {
  let above_resolved = batch(vec![change(ChangeOp::Put, b"a", Some(b"1"), 1, 9)], 5);
  assert!(matches!(
    validate_inbound_batch(&above_resolved),
    Err(Error::InboundCommitAboveResolved { .. })
  ));

  let start_after_commit = batch(vec![change(ChangeOp::Put, b"a", Some(b"1"), 4, 3)], 5);
  assert!(matches!(
    validate_inbound_batch(&start_after_commit),
    Err(Error::InboundStartAfterCommit { .. })
  ));

  let empty_key = batch(vec![change(ChangeOp::Put, b"", Some(b"1"), 1, 2)], 2);
  assert!(matches!(
    validate_inbound_batch(&empty_key),
    Err(Error::InboundEmptyKey)
  ));
}

fn ddl(tenant_id: u64, db_id: u64, commit_scn: u64, sql: &str) -> InboundChange<'_> {
  InboundChange::Ddl(DdlStatement {
    tenant_id,
    db_id,
    commit_scn,
    sql,
  })
}

fn group<'a>(change_li: &'a [InboundChange<'a>], resolved: u64) -> InboundGroup<'a> {
  InboundGroup {
    tenant_id: 1,
    db_id: 2,
    resolved_ts: Tso::new(resolved),
    change_li,
  }
}

#[test]
fn ddl_only_group_is_accepted_at_the_watermark() {
  let change_li = [
    ddl(1, 2, 7, "CREATE TABLE HR.EMP (ID NUMBER)"),
    InboundChange::Row {
      commit_ts: Tso::new(8),
    },
    ddl(1, 2, 9, "DROP TABLE HR.OLD"),
  ];
  assert!(validate_inbound_group(&group(&change_li, 9)).is_ok());
}

#[test]
fn ddl_sharing_a_commit_with_a_row_is_rejected() {
  let change_li = [
    ddl(1, 2, 7, "ALTER TABLE HR.EMP ADD (NOTE VARCHAR2(40))"),
    InboundChange::Row {
      commit_ts: Tso::new(7),
    },
  ];
  assert!(matches!(
    validate_inbound_group(&group(&change_li, 7)),
    Err(Error::InboundDdlMixedWithRows { commit: 7 })
  ));
}

#[test]
fn empty_and_foreign_ddl_are_rejected() {
  let empty = [ddl(1, 2, 7, "   ")];
  assert!(matches!(
    validate_inbound_group(&group(&empty, 7)),
    Err(Error::InboundEmptyDdl)
  ));

  let foreign = [ddl(1, 3, 7, "CREATE TABLE T (ID NUMBER)")];
  assert!(matches!(
    validate_inbound_group(&group(&foreign, 7)),
    Err(Error::InboundDdlScopeMismatch {
      tenant_id: 1,
      db_id: 3
    })
  ));
}

#[test]
fn ddl_above_the_watermark_is_rejected() {
  let change_li = [ddl(1, 2, 9, "CREATE TABLE T (ID NUMBER)")];
  assert!(matches!(
    validate_inbound_group(&group(&change_li, 8)),
    Err(Error::InboundDdlCommitAboveResolved {
      commit: 9,
      resolved: 8
    })
  ));
}

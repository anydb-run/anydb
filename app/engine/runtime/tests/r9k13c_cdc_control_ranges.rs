//! Control-plane CDC subscriptions cover each system table range and skip gaps.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_catalog::{
  AUTOID_KIND_COLUMN, AdvisoryKind, AdvisoryLockId, META_STREAM_END, SYS_ADVISORY_LOCK, SYS_AUTOID,
  SYS_CANCEL_SIGNAL, SYS_DDL_JOB, SYS_DDL_LEASE, SYS_META_DB, SYS_NODE_LEASE, SYS_STATS,
  SYS_SUB_LEASE, advisory_lock_key, autoid_key, cancel_signal_key, db_key, node_lease_key,
  table_boundary,
};
use anydb_cdc::{CdcPipeline, InvalidationKey};
use anydb_rel_sys::TenantRow;
use anydb_runtime::runtime::{coalesce_batch_invalidation_li, sys_meta_cfg};
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, CdcPage, CdcSource, KvErr};
use anydb_spi_rel::{RelRow, RowBuilder, RowKeyAad};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DeadlineMs, EngineId, KeyspaceCodec, KeyspaceId, TableId};
use hio::Runtime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

const COMMIT_MS: u64 = 100;

#[derive(Clone)]
struct RowSpec {
  key: Vec<u8>,
  op: CdcOp,
  value: Option<Vec<u8>>,
}

#[derive(Clone)]
struct ProbeSource {
  keyspace: KeyspaceCodec,
  all_li: Vec<RowSpec>,
  polled_cnt: Rc<RefCell<usize>>,
}

impl CdcSource for ProbeSource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    let commit_ts = HlcTs::new(COMMIT_MS, 0);
    if after.commit_ts >= commit_ts {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    let mut event_li = Vec::with_capacity(self.all_li.len());
    for (idx, spec) in self.all_li.iter().enumerate() {
      event_li.push(CdcEvent {
        start_ts: commit_ts,
        commit_ts,
        seq: u32::try_from(idx + 1).unwrap_or(u32::MAX),
        txn_source: 0,
        op: spec.op,
        key: self.keyspace.pack_key(&spec.key),
        val: spec.value.clone(),
      });
    }
    *self.polled_cnt.borrow_mut() += event_li.len();
    let next_cursor = event_li.last().map_or(after, CdcEvent::cursor);
    Ok(CdcPage {
      event_li,
      next_cursor,
      has_more: false,
    })
  }
}

fn spec(key: Vec<u8>, op: CdcOp, value: Option<Vec<u8>>) -> RowSpec {
  RowSpec { key, op, value }
}

fn gap_row_key(table_id: i64) -> Vec<u8> {
  let mut key = table_boundary(table_id);
  key.extend_from_slice(b"_r\x01");
  key
}

fn colocated_sys_row_key(org_id: u64, table: TableId, handle: &[u8]) -> Vec<u8> {
  let mut key = Vec::with_capacity(2 + 8 + 8 + 1 + handle.len());
  key.push(b's');
  key.push(8);
  key.extend_from_slice(&org_id.to_be_bytes());
  key.extend_from_slice(&table.get().to_be_bytes());
  key.push(b'r');
  key.extend_from_slice(handle);
  key
}

fn non_colocated_sys_row_key(table: TableId, handle: &[u8]) -> Vec<u8> {
  let mut key = Vec::with_capacity(1 + 8 + 1 + handle.len());
  key.push(b't');
  key.extend_from_slice(&table.get().to_be_bytes());
  key.push(b'r');
  key.extend_from_slice(handle);
  key
}

fn tenant_row(org: OrgId, engine_mask: u64, suspended: bool) -> Vec<u8> {
  let row = TenantRow {
    tenant_id: org.get(),
    parent_id: 1,
    depth: 1,
    ancestor_path: vec![1, org.get()],
    name: String::from("acme"),
    route_slug: Some(String::from("acme")),
    suspended,
    require_tls: false,
    quota_exceeded: false,
    engine_mask,
    timeout_ceiling: 0,
    child_limit: 0,
    resource_limit: 0,
    epoch: 1,
    has_local_rule_mask: 0,
    has_subtree_sys_rule: false,
    created_ms: 0,
    updated_ms: 0,
    home_region: 0,
    jurisdiction_tag: 0,
    jurisdiction_custom: 0,
    default_kek_id: 0,
  };
  let key = colocated_sys_row_key(org.get(), sys_table_id::TENANT, &org.get().to_be_bytes());
  let mut out = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &key);
  let mut builder = RowBuilder::new_with_aad(&mut out, aad);
  let _ = row.encode(&mut builder);
  out
}

#[test]
fn r9k13c_sys_meta_subscribes_each_control_range_and_skips_gaps() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let non_coloc_table_range = |id: u64| -> (Vec<u8>, Vec<u8>) {
      let mut start = Vec::with_capacity(9);
      start.push(b't');
      start.extend_from_slice(&id.to_be_bytes());
      let mut end = Vec::with_capacity(9);
      end.push(b't');
      end.extend_from_slice(&(id + 1).to_be_bytes());
      (start, end)
    };
    let mut logical_li = vec![(b"s".to_vec(), b"t".to_vec())];
    for id in [1_u64, 2, 3, 4, 5, 11, 15, 22] {
      logical_li.push(non_coloc_table_range(id));
    }
    logical_li.extend([
      (table_boundary(SYS_META_DB), table_boundary(META_STREAM_END)),
      (
        table_boundary(SYS_NODE_LEASE),
        table_boundary(SYS_NODE_LEASE + 1),
      ),
      (
        table_boundary(SYS_ADVISORY_LOCK),
        table_boundary(SYS_ADVISORY_LOCK + 1),
      ),
      (
        table_boundary(SYS_CANCEL_SIGNAL),
        table_boundary(SYS_CANCEL_SIGNAL + 1),
      ),
      (table_boundary(SYS_AUTOID), table_boundary(SYS_AUTOID + 1)),
    ]);
    let cfg = sys_meta_cfg(Tso::ZERO);
    assert_eq!(
      cfg.key_range_li, logical_li,
      "sys_meta_cfg must cover R03 tenant control ranges plus the five catalog control ranges"
    );

    let meta_key = db_key(1, 1);
    let lease_key = node_lease_key(1);
    let advisory_key = advisory_lock_key(1, 2, AdvisoryLockId::new(AdvisoryKind::Big, 9));
    let cancel_key = cancel_signal_key(1, 2);
    let autoid_key = autoid_key(1, 2, AUTOID_KIND_COLUMN, 3, 4);
    let target_li = [
      spec(meta_key.clone(), CdcOp::Put, Some(vec![1])),
      spec(lease_key.clone(), CdcOp::Put, Some(vec![1])),
      spec(advisory_key.clone(), CdcOp::Delete, None),
      spec(cancel_key.clone(), CdcOp::Put, Some(vec![1])),
      spec(
        autoid_key.clone(),
        CdcOp::Put,
        Some(7_i64.to_be_bytes().to_vec()),
      ),
    ];
    let gap_li = [
      gap_row_key(SYS_DDL_LEASE),
      gap_row_key(SYS_SUB_LEASE),
      gap_row_key(SYS_DDL_JOB),
      gap_row_key(SYS_STATS),
    ]
    .into_iter()
    .map(|key| spec(key, CdcOp::Put, Some(vec![1])))
    .collect::<Vec<_>>();

    let mut all_li = target_li.to_vec();
    all_li.extend(gap_li.iter().cloned());
    let polled_cnt = Rc::new(RefCell::new(0_usize));
    let source = ProbeSource {
      keyspace: keyspace.clone(),
      all_li,
      polled_cnt: Rc::clone(&polled_cnt),
    };
    let mut pipeline = CdcPipeline::new(source, keyspace.clone(), cfg);
    let mut change_li = Vec::new();
    loop {
      let batch = pipeline.poll().await?;
      if batch.is_empty() {
        break;
      }
      change_li.extend(batch.change_li);
    }
    assert_eq!(*polled_cnt.borrow(), target_li.len() + gap_li.len());

    let delivered_li: Vec<Vec<u8>> = change_li.iter().map(|change| change.key.clone()).collect();
    for key in [
      &meta_key,
      &lease_key,
      &advisory_key,
      &cancel_key,
      &autoid_key,
    ] {
      assert!(
        delivered_li.contains(key),
        "missing in-range control-plane event: {key:?}"
      );
    }
    for row in &gap_li {
      assert!(
        !delivered_li.iter().any(|delivered| delivered == &row.key),
        "out-of-range control-plane row leaked into the pipeline"
      );
    }

    let mut invalidation_li = Vec::new();
    coalesce_batch_invalidation_li(&change_li, &mut invalidation_li);
    assert!(
      invalidation_li
        .iter()
        .any(|(key, _)| matches!(key, InvalidationKey::Advisory)),
      "in-range advisory delete must project its invalidation"
    );
    assert!(
      invalidation_li.iter().any(|(key, _)| matches!(
        key,
        InvalidationKey::AutoId { org_id, db_id, .. }
          if *org_id == OrgId::new(1) && *db_id == DatabaseId::new(2)
      )),
      "in-range autoid write must project its invalidation"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn rv6_01_tenant_control_events_flow_through_sys_meta_cfg_pipeline() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let org_revoke = OrgId::new(41);
    let org_delete = OrgId::new(42);
    let org_corrupt = OrgId::new(43);

    let mut partial_mask = 0_u64;
    for engine in EngineId::CORE {
      if engine != EngineId::VALKEY {
        partial_mask |= 1_u64 << engine.get();
      }
    }

    let revoke_key = colocated_sys_row_key(
      org_revoke.get(),
      sys_table_id::TENANT,
      &org_revoke.get().to_be_bytes(),
    );
    let delete_key = colocated_sys_row_key(
      org_delete.get(),
      sys_table_id::TENANT,
      &org_delete.get().to_be_bytes(),
    );
    let corrupt_key = colocated_sys_row_key(
      org_corrupt.get(),
      sys_table_id::TENANT,
      &org_corrupt.get().to_be_bytes(),
    );
    let non_coloc_principal = non_colocated_sys_row_key(sys_table_id::PRINCIPAL, b"p1");

    let all_li = vec![
      spec(
        revoke_key,
        CdcOp::Put,
        Some(tenant_row(org_revoke, partial_mask, false)),
      ),
      spec(delete_key, CdcOp::Delete, None),
      spec(corrupt_key, CdcOp::Put, Some(b"not-valid-r03-row".to_vec())),
      spec(non_coloc_principal, CdcOp::Put, Some(vec![1])),
      spec(gap_row_key(SYS_DDL_JOB), CdcOp::Put, Some(vec![1])),
    ];
    let polled_cnt = Rc::new(RefCell::new(0_usize));
    let source = ProbeSource {
      keyspace: keyspace.clone(),
      all_li,
      polled_cnt,
    };
    let mut pipeline = CdcPipeline::new(source, keyspace, sys_meta_cfg(Tso::ZERO));
    let mut change_li = Vec::new();
    loop {
      let batch = pipeline.poll().await?;
      if batch.is_empty() {
        break;
      }
      change_li.extend(batch.change_li);
    }

    let mut invalidation_li = Vec::new();
    coalesce_batch_invalidation_li(&change_li, &mut invalidation_li);

    assert!(invalidation_li.iter().any(|(key, _)| {
      matches!(
        key,
        InvalidationKey::OrgRevoked {
          org_id,
          engine: EngineId::VALKEY,
        } if *org_id == org_revoke
      )
    }));
    for engine in EngineId::CORE {
      assert!(
        invalidation_li.iter().any(|(key, _)| {
          matches!(
            key,
            InvalidationKey::OrgRevoked {
              org_id,
              engine: e,
            } if *org_id == org_delete && *e == engine
          )
        }),
        "deleted TENANT row must revoke {engine:?} via sys_meta_cfg"
      );
      assert!(
        invalidation_li.iter().any(|(key, _)| {
          matches!(
            key,
            InvalidationKey::OrgRevoked {
              org_id,
              engine: e,
            } if *org_id == org_corrupt && *e == engine
          )
        }),
        "corrupt TENANT payload must fail closed and revoke {engine:?}"
      );
    }
    assert!(
      !invalidation_li
        .iter()
        .any(|(key, _)| matches!(key, InvalidationKey::Org { org_id } if *org_id == org_corrupt)),
      "corrupt TENANT payload must never downgrade to plain InvalidationKey::Org"
    );
    assert!(
      invalidation_li
        .iter()
        .any(|(key, _)| matches!(key, InvalidationKey::All)),
      "non-colocated R03 control-plane row must propagate through sys_meta_cfg"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

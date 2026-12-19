//! Control-plane CDC subscriptions cover each system table range exactly.

use std::{cell::RefCell, error, mem::take, rc::Rc};

use anydb_base::{DatabaseId, KeyspaceId, OrgId, Tso};
use anydb_catalog::{
  AUTOID_KIND_COLUMN, AdvisoryKind, AdvisoryLockId, META_STREAM_END, SYS_ADVISORY_LOCK, SYS_AUTOID,
  SYS_CANCEL_SIGNAL, SYS_DDL_JOB, SYS_DDL_LEASE, SYS_META_DB, SYS_NODE_LEASE, SYS_STATS,
  SYS_SUB_LEASE, advisory_lock_key, autoid_key, cancel_signal_key, db_key, node_lease_key,
  table_boundary,
};
use anydb_cdc::{CdcPipeline, InvalidationKey};
use anydb_kv::{CdcPollReq, CdcPollResp, CdcSource, KeyspaceCodec, KvError};
use anydb_runtime::runtime::{coalesce_batch_invalidation_li, sys_meta_cfg};
use hio::Runtime;

type TestResult = Result<(), Box<dyn error::Error>>;

const COMMIT_TS: u64 = 100;
const START_TS: u64 = 10;
const EVENT_COMMIT: i32 = 2;
const OP_PUT: i32 = 1;
const OP_DELETE: i32 = 2;

type FrameLog = Rc<RefCell<Vec<(Vec<u8>, Vec<u8>, Vec<Vec<u8>>)>>>;

type ExpectedRange = (Vec<u8>, Vec<u8>, Vec<RowSpec>);

#[derive(Clone)]
struct RowSpec {
  key: Vec<u8>,
  op_type: i32,
  value: Vec<u8>,
}

#[derive(Clone)]
struct ProbeSource {
  keyspace: KeyspaceCodec,
  expected_li: Vec<ExpectedRange>,
  all_li: Vec<RowSpec>,
  log: FrameLog,
}

impl ProbeSource {
  fn rows_for(&self, req: &CdcPollReq) -> &[RowSpec] {
    self
      .expected_li
      .iter()
      .find(|(start, end, _)| {
        start.as_slice() == req.observed_start.as_slice()
          && end.as_slice() == req.observed_end.as_slice()
      })
      .map_or(self.all_li.as_slice(), |(_, _, rows)| rows.as_slice())
  }
}

impl CdcSource for ProbeSource {
  async fn poll_commit(&self, req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    let mut resp = CdcPollResp {
      resolved_ts: COMMIT_TS,
      region_resolved_li: vec![(1, COMMIT_TS)],
      active_region_li: vec![1],
      ..CdcPollResp::default()
    };
    if req.checkpoint_ts < COMMIT_TS {
      let mut row = resp.row_li.pop().unwrap_or_default();
      for spec in self.rows_for(&req) {
        row.start_ts = START_TS;
        row.commit_ts = COMMIT_TS;
        row.r#type = EVENT_COMMIT;
        row.op_type = spec.op_type;
        row.key = self.keyspace.pack_key(&spec.key);
        row.value = spec.value.clone();
        resp.row_li.push(take(&mut row));
      }
    }
    let keys = resp.row_li.iter().map(|row| row.key.clone()).collect();
    self
      .log
      .borrow_mut()
      .push((req.observed_start, req.observed_end, keys));
    Ok(resp)
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> Result<Option<Vec<u8>>, KvError> {
    Ok(None)
  }
}

fn spec(key: Vec<u8>, op_type: i32, value: Vec<u8>) -> RowSpec {
  RowSpec {
    key,
    op_type,
    value,
  }
}

fn gap_row_key(table_id: i64) -> Vec<u8> {
  let mut key = table_boundary(table_id);
  key.extend_from_slice(b"_r\x01");
  key
}

#[test]
fn r9k13c_sys_meta_subscribes_each_control_range_and_skips_gaps() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let logical_li = [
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
    ];
    let meta_key = db_key(1, 1);
    let lease_key = node_lease_key(1);
    let advisory_key = advisory_lock_key(1, 2, AdvisoryLockId::new(AdvisoryKind::Big, 9));
    let cancel_key = cancel_signal_key(1, 2);
    let autoid_key = autoid_key(1, 2, AUTOID_KIND_COLUMN, 3, 4);
    let target_li = [
      spec(meta_key.clone(), OP_PUT, vec![1]),
      spec(lease_key.clone(), OP_PUT, vec![1]),
      spec(advisory_key.clone(), OP_DELETE, Vec::new()),
      spec(cancel_key.clone(), OP_PUT, vec![1]),
      spec(autoid_key.clone(), OP_PUT, 7_i64.to_be_bytes().to_vec()),
    ];
    let gap_li = [
      gap_row_key(SYS_DDL_LEASE),
      gap_row_key(SYS_SUB_LEASE),
      gap_row_key(SYS_DDL_JOB),
      gap_row_key(SYS_STATS),
    ]
    .into_iter()
    .map(|key| spec(key, OP_PUT, vec![1]))
    .collect::<Vec<_>>();

    let expected_li = logical_li
      .iter()
      .zip(target_li.iter().cloned())
      .map(|((start, end), row)| {
        let bounds = keyspace.mce_range(start, end);
        (bounds.0, bounds.1, vec![row])
      })
      .collect::<Vec<_>>();
    let mut all_li = target_li.to_vec();
    all_li.extend(gap_li.iter().cloned());
    let log: FrameLog = Rc::new(RefCell::new(Vec::new()));
    let source = ProbeSource {
      keyspace: keyspace.clone(),
      expected_li: expected_li.clone(),
      all_li,
      log: Rc::clone(&log),
    };
    let mut pipeline = CdcPipeline::new(source, keyspace.clone(), sys_meta_cfg(Tso::ZERO));
    let mut change_li = Vec::new();
    loop {
      let batch = pipeline.poll().await?;
      if batch.is_empty() {
        break;
      }
      change_li.extend(batch.change_li);
    }

    let frames = log.borrow();
    assert!(
      frames.iter().all(|(start, end, _)| expected_li
        .iter()
        .any(|(want_start, want_end, _)| want_start == start && want_end == end)),
      "every source subscription must be one exact control-plane range: {frames:?}"
    );
    let gap_physical_li: Vec<Vec<u8>> = gap_li
      .iter()
      .map(|row| keyspace.pack_key(&row.key))
      .collect();
    assert!(
      frames
        .iter()
        .all(|(_, _, keys)| keys.iter().all(|key| !gap_physical_li.contains(key))),
      "the source must never emit rows from the gaps between control ranges"
    );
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
    for key in &gap_physical_li {
      let logical = keyspace.strip_key(key)?;
      assert!(
        !delivered_li.iter().any(|delivered| delivered == logical),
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

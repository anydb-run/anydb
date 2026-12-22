//! Deterministic in-memory mock implementations of [`ReplSinkSpi`], [`ReplSourceSpi`], and [`ReplDdlSpi`].

use anydb_spi_rel::{SchemaFence, TableMeta};
use anydb_spi_sql::{
  CdcOrigin, DdlStatement, LogicalBatch, LogicalMutation, ReplDdlSpi, ReplSinkSpi, ReplSourceSpi,
  ReplicaTag, SqlErr, SqlResult,
};
use anydb_spi_type::{CommitTs, DatabaseId, EngineId, TableId, TenantId};
use ihash::{HashMap, HashMapExt};

/// Owned copy of one [`LogicalMutation`] carried inside a [`MockFrame`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedMutation {
  /// Target relational table identifier.
  pub table_id: TableId,
  /// Encoded key bytes.
  pub key: Vec<u8>,
  /// Committed after-image, or `None` for a deletion.
  pub value: Option<Vec<u8>>,
  /// Optional previous value captured before commit.
  pub old_value: Option<Vec<u8>>,
  /// Transaction start timestamp.
  pub start_ts: CommitTs,
  /// Transaction commit timestamp.
  pub commit_ts: CommitTs,
  /// Write origin tag for anti-loop suppression.
  pub origin: CdcOrigin,
}

impl From<&LogicalMutation<'_>> for OwnedMutation {
  fn from(raw: &LogicalMutation<'_>) -> Self {
    Self {
      table_id: raw.table_id,
      key: raw.key.to_vec(),
      value: raw.value().map(<[u8]>::to_vec),
      old_value: raw.old_value.map(<[u8]>::to_vec),
      start_ts: raw.start_ts,
      commit_ts: raw.commit_ts,
      origin: raw.origin,
    }
  }
}

/// Owned copy of one [`DdlStatement`] persisted by mock DDL replication.
#[derive(Debug, Clone, PartialEq)]
pub struct OwnedDdl {
  /// Schema version fence accompanying the statement.
  pub fence: SchemaFence,
  /// Upstream commit timestamp.
  pub commit_ts: CommitTs,
  /// Decoded DDL text.
  pub sql: Box<str>,
  /// Optional updated table catalog descriptor.
  pub table_meta: Option<TableMeta>,
}

impl From<&DdlStatement<'_>> for OwnedDdl {
  fn from(raw: &DdlStatement<'_>) -> Self {
    Self {
      fence: raw.fence,
      commit_ts: raw.commit_ts,
      sql: raw.sql.into(),
      table_meta: raw.table_meta.cloned(),
    }
  }
}

/// Wire frame emitted by [`MockReplSink`] and consumed by [`MockReplSource`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockFrame {
  /// Engine owning this batch.
  pub engine: EngineId,
  /// Tenant owning this batch.
  pub tenant_id: TenantId,
  /// Database owning this batch.
  pub db_id: DatabaseId,
  /// Safe watermark timestamp.
  pub resolved_ts: CommitTs,
  /// Ordered owned mutations.
  pub mutation_li: Vec<OwnedMutation>,
}

/// Caller-opened mock transaction handle shared across DDL and DML apply.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct MockReplTxn {
  /// DDL statements staged inside this transaction.
  pub ddl_li: Vec<OwnedDdl>,
}

/// Deterministic outbound replication sink double implementing [`ReplSinkSpi`].
#[derive(Debug, Default)]
pub struct MockReplSink {
  /// All encoded frames retained for inspection or forwarding.
  pub encoded_frame_li: Vec<MockFrame>,
  /// Latest subscriber-confirmed watermark.
  pub confirmed_ts: Option<CommitTs>,
  /// When `true`, skip mutations already tagged with a replica origin to avoid echo loops.
  pub drop_replica_echo: bool,
  /// Count of mutations filtered out by [`Self::drop_replica_echo`].
  pub echo_drop_cnt: u64,
}

impl MockReplSink {
  /// Builds a new mock replication sink.
  pub fn new(drop_replica_echo: bool) -> Self {
    Self {
      encoded_frame_li: Vec::new(),
      confirmed_ts: None,
      drop_replica_echo,
      echo_drop_cnt: 0,
    }
  }
}

impl ReplSinkSpi for MockReplSink {
  const ENGINE: EngineId = EngineId::PG;

  type Frame<'a>
    = MockFrame
  where
    Self: 'a;

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
  ) -> SqlResult<Option<Self::Frame<'a>>> {
    let mut mutation_li = Vec::with_capacity(batch.mutation_li.len());
    for mutation in batch.mutation_li {
      if self.drop_replica_echo && mutation.origin.is_replica() {
        self.echo_drop_cnt += 1;
        continue;
      }
      mutation_li.push(OwnedMutation::from(mutation));
    }
    if mutation_li.is_empty() {
      return Ok(None);
    }
    let frame = MockFrame {
      engine: batch.engine,
      tenant_id: batch.tenant_id,
      db_id: batch.db_id,
      resolved_ts: batch.resolved_ts,
      mutation_li,
    };
    self.encoded_frame_li.push(frame.clone());
    Ok(Some(frame))
  }

  async fn ack_watermark(&mut self, confirmed_ts: CommitTs) -> SqlResult<()> {
    if let Some(prev) = self.confirmed_ts
      && confirmed_ts < prev
    {
      return Err(SqlErr::ReplFail(
        "watermark cannot move backwards".into(),
      ));
    }
    self.confirmed_ts = Some(confirmed_ts);
    Ok(())
  }
}

type RowKey = (u64, Vec<u8>);

/// Deterministic inbound replica applier implementing [`ReplSourceSpi`] and [`ReplDdlSpi`].
#[derive(Debug)]
pub struct MockReplSource {
  tag: ReplicaTag,
  checkpoint: CommitTs,
  kv_map: HashMap<RowKey, Vec<u8>>,
  /// Applied DDL records persisted via [`ReplDdlSpi::apply_ddl`].
  pub ddl_log_li: Vec<OwnedDdl>,
  /// Count of applied upstream batches.
  pub applied_batch_cnt: u64,
  /// Count of inbound mutations skipped because they carried this source's own replica tag.
  pub skipped_self_echo_cnt: u64,
}

impl MockReplSource {
  /// Creates an inbound replica applier tagged with `tag`.
  pub fn new(tag: ReplicaTag) -> Self {
    Self {
      tag,
      checkpoint: CommitTs::from_part(0, 0),
      kv_map: HashMap::new(),
      ddl_log_li: Vec::new(),
      applied_batch_cnt: 0,
      skipped_self_echo_cnt: 0,
    }
  }

  /// Looks up the replicated bytes stored for `(table_id, key)`.
  pub fn get_row(&self, table_id: TableId, key: &[u8]) -> Option<&[u8]> {
    self
      .kv_map
      .get(&(table_id.get(), key.to_vec()))
      .map(Vec::as_slice)
  }

  /// Commits DDL staged in `txn` into [`Self::ddl_log_li`].
  pub fn commit_ddl_txn(&mut self, mut txn: MockReplTxn) {
    self.ddl_log_li.append(&mut txn.ddl_li);
  }
}

impl ReplSourceSpi for MockReplSource {
  const ENGINE: EngineId = EngineId::PG;

  type Batch<'b> = MockFrame;
  type Checkpoint = CommitTs;

  fn txn_source_tag(&self) -> ReplicaTag {
    self.tag
  }

  async fn apply_batch<'b>(&mut self, batch: &'b Self::Batch<'b>) -> SqlResult<Self::Checkpoint> {
    for mutation in &batch.mutation_li {
      if mutation.origin == CdcOrigin::Replica(self.tag) {
        self.skipped_self_echo_cnt += 1;
        continue;
      }
      let key = (mutation.table_id.get(), mutation.key.clone());
      match &mutation.value {
        Some(val) => {
          self.kv_map.insert(key, val.clone());
        }
        None => {
          self.kv_map.remove(&key);
        }
      }
    }
    if batch.resolved_ts > self.checkpoint {
      self.checkpoint = batch.resolved_ts;
    }
    self.applied_batch_cnt += 1;
    Ok(self.checkpoint)
  }

  fn checkpoint(&self) -> Self::Checkpoint {
    self.checkpoint
  }
}

impl ReplDdlSpi for MockReplSource {
  const ENGINE: EngineId = EngineId::PG;

  type Txn = MockReplTxn;

  async fn apply_ddl<'b>(
    &mut self,
    txn: &'b mut Self::Txn,
    ddl_li: &'b [DdlStatement<'b>],
  ) -> SqlResult<()> {
    for ddl in ddl_li {
      if ddl.sql.trim().is_empty() {
        return Err(SqlErr::ReplFail("empty DDL statement text".into()));
      }
      txn.ddl_li.push(OwnedDdl::from(ddl));
    }
    Ok(())
  }
}

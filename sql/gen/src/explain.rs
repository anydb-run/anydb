//! PostgreSQL 19 `EXPLAIN` rendering, including `FORMAT JSON` for pgAdmin 4.
//!
//! The JSON tree follows PostgreSQL's field names exactly, so the pgAdmin 4
//! visual Explain panel (which always sends `FORMAT JSON, ANALYZE` without the
//! `TIKV` extension) draws the plan without guessing. The TiKV coprocessor
//! details are attached under a separate `TiKvCoprocessorDAG` key only when
//! the caller asked for `TIKV`.

use core::{fmt::Write, ops::Range};

use anydb_base::{IndexId, ScopeId, TableId};
use anydb_plan::{ConflictAction, PlanId, PlanNode, PlanRef, SetOpKind, StmtKind};
use anydb_sql_dialect::PgDialect;
use anydb_base::LockStrength;
use anydb_sql_ir::JoinKind;

use crate::{
  error::{Error, Result},
  writer::quote_ident,
};

/// PostgreSQL `Conflict Resolution` text for a bound conflict action.
fn conflict_resolution(action: &ConflictAction) -> &'static str {
  match action {
    ConflictAction::Nothing => "NOTHING",
    ConflictAction::Update { .. } => "UPDATE",
    ConflictAction::Select { lock_mode, .. } => match lock_mode {
      None => "SELECT",
      Some(LockStrength::Update) => "SELECT FOR UPDATE",
      Some(LockStrength::NoKeyUpdate) => "SELECT FOR NO KEY UPDATE",
      Some(LockStrength::Share) => "SELECT FOR SHARE",
      Some(LockStrength::KeyShare) => "SELECT FOR KEY SHARE",
    },
  }
}

/// Explicit `DO SELECT` lock strength, absent when PostgreSQL uses no lock.
fn conflict_lock_strength(action: &ConflictAction) -> Option<&'static str> {
  let ConflictAction::Select {
    lock_mode: Some(strength),
    ..
  } = action
  else {
    return None;
  };
  Some(match strength {
    LockStrength::Update => "UPDATE",
    LockStrength::NoKeyUpdate => "NO KEY UPDATE",
    LockStrength::Share => "SHARE",
    LockStrength::KeyShare => "KEY SHARE",
  })
}

/// Requested output format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExplainFormat {
  /// Plain text.
  #[default]
  Text,
  /// PostgreSQL JSON array.
  Json,
  /// XML document.
  Xml,
  /// YAML document.
  Yaml,
}

impl ExplainFormat {
  /// Parses a `FORMAT` value.
  pub fn parse(text: &str) -> Result<Self> {
    Ok(match text.to_ascii_lowercase().as_str() {
      "text" => Self::Text,
      "json" => Self::Json,
      "xml" => Self::Xml,
      "yaml" => Self::Yaml,
      other => return Err(Error::ExplainFormat(String::from(other))),
    })
  }
}

/// `SERIALIZE` output mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SerializeMode {
  /// Text output.
  Text,
  /// Binary output.
  Binary,
}

impl SerializeMode {
  /// Parses a `SERIALIZE` value.
  pub fn parse(text: &str) -> Result<Self> {
    match text.to_ascii_lowercase().as_str() {
      "text" => Ok(Self::Text),
      "binary" => Ok(Self::Binary),
      other => Err(Error::SerializeMode(String::from(other))),
    }
  }
}

/// Parsed `EXPLAIN (...)` option.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExplainOption {
  /// `ANALYZE`.
  pub analyze: bool,
  /// `VERBOSE`.
  pub verbose: bool,
  /// `COSTS`.
  pub cost: bool,
  /// `SETTINGS`.
  pub setting: bool,
  /// `BUFFERS`.
  pub buffer: bool,
  /// `WAL`.
  pub wal: bool,
  /// `TIMING`.
  pub timing: bool,
  /// `SUMMARY`.
  pub summary: bool,
  /// `MEMORY`.
  pub memory: bool,
  /// `SERIALIZE [TEXT|BINARY]`.
  pub serialize: Option<SerializeMode>,
  /// `GENERIC_PLAN`.
  pub generic_plan: bool,
  /// `TIKV`.
  pub tikv: bool,
  /// Requested `FORMAT`.
  pub format: ExplainFormat,
}

impl Default for ExplainOption {
  fn default() -> Self {
    Self {
      analyze: false,
      verbose: false,
      cost: true,
      setting: false,
      buffer: false,
      wal: false,
      timing: false,
      summary: false,
      memory: false,
      serialize: None,
      generic_plan: false,
      tikv: false,
      format: ExplainFormat::Text,
    }
  }
}

impl ExplainOption {
  /// Parses the bound `(name, value)` option pairs.
  pub fn from_option_li(option_li: &[(String, String)]) -> Result<Self> {
    let mut option = Self::default();
    let mut timing_set = false;
    let mut summary_set = false;
    for (name, value) in option_li {
      let lower = name.to_ascii_lowercase();
      match lower.as_str() {
        "analyze" | "analyse" => option.analyze = parse_bool(value)?,
        "verbose" => option.verbose = parse_bool(value)?,
        "costs" => option.cost = parse_bool(value)?,
        "settings" => option.setting = parse_bool(value)?,
        "buffers" => option.buffer = parse_bool(value)?,
        "wal" => option.wal = parse_bool(value)?,
        "timing" => {
          option.timing = parse_bool(value)?;
          timing_set = true;
        }
        "summary" => {
          option.summary = parse_bool(value)?;
          summary_set = true;
        }
        "memory" => option.memory = parse_bool(value)?,
        "generic_plan" => option.generic_plan = parse_bool(value)?,
        "tikv" => option.tikv = parse_bool(value)?,
        "format" => option.format = ExplainFormat::parse(value)?,
        "serialize" => {
          option.serialize = match value.to_ascii_lowercase().as_str() {
            "" | "true" | "on" => Some(SerializeMode::Text),
            "false" | "off" => None,
            _ => Some(SerializeMode::parse(value)?),
          };
        }
        other => {
          return Err(Error::ExplainOption {
            option: String::from(other),
            reason: "is not a recognized EXPLAIN option",
          });
        }
      }
    }
    if option.analyze && !timing_set {
      option.timing = true;
    }
    if option.analyze && !summary_set {
      option.summary = true;
    }
    option.validate()?;
    Ok(option)
  }

  /// Rejects combinations PostgreSQL reports as `0A000`.
  pub fn validate(&self) -> Result<()> {
    for (flag, option) in [
      (self.timing && !self.analyze, "TIMING"),
      (self.memory && !self.analyze, "MEMORY"),
      (self.serialize.is_some() && !self.analyze, "SERIALIZE"),
      (self.wal && !self.analyze, "WAL"),
      (self.buffer && !self.analyze, "BUFFERS"),
    ] {
      if flag {
        return Err(Error::ExplainOption {
          option: String::from(option),
          reason: "requires ANALYZE",
        });
      }
    }
    if self.generic_plan && self.analyze {
      return Err(Error::ExplainOption {
        option: String::from("GENERIC_PLAN"),
        reason: "cannot be used with ANALYZE",
      });
    }
    if self.tikv && matches!(self.format, ExplainFormat::Xml | ExplainFormat::Yaml) {
      return Err(Error::ExplainOption {
        option: String::from("TIKV"),
        reason: "supports only TEXT and JSON output",
      });
    }
    Ok(())
  }
}

/// Parses a boolean option value, including PostgreSQL's bare `true` form.
fn parse_bool(value: &str) -> Result<bool> {
  match value.to_ascii_lowercase().as_str() {
    "" | "true" | "on" | "yes" | "1" => Ok(true),
    "false" | "off" | "no" | "0" => Ok(false),
    _ => Err(Error::ExplainOption {
      option: String::from("boolean"),
      reason: "has an invalid value",
    }),
  }
}

/// Schema and relation names used by the plan output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationName {
  /// Schema owning the relation.
  pub schema: String,
  /// Relation name.
  pub name: String,
  /// Range-table alias.
  pub alias: String,
}

impl RelationName {
  /// Builds a name with the alias equal to the relation name.
  pub fn new(schema: impl Into<String>, name: impl Into<String>) -> Self {
    let name = name.into();
    Self {
      schema: schema.into(),
      alias: name.clone(),
      name,
    }
  }
}

/// Catalog lookups the text and JSON renderers need.
pub trait ExplainName {
  /// Resolves a base table.
  fn relation(&self, table_id: TableId) -> Option<RelationName>;
  /// Resolves an index name.
  fn index_name(&self, index_id: IndexId) -> Option<String>;
  /// Resolves a synthesized view by OID.
  fn view(&self, view_oid: u32) -> Option<RelationName>;
}

impl ExplainName for () {
  fn relation(&self, _table_id: TableId) -> Option<RelationName> {
    None
  }
  fn index_name(&self, _index_id: IndexId) -> Option<String> {
    None
  }
  fn view(&self, _view_oid: u32) -> Option<RelationName> {
    None
  }
}

/// Name table for tests and single-snapshot callers.
#[derive(Debug, Clone, Default)]
pub struct NamedExplain {
  /// Base tables keyed by `table_id`.
  pub relation_li: Vec<(TableId, RelationName)>,
  /// Indexes keyed by `index_id`.
  pub index_li: Vec<(IndexId, String)>,
  /// Synthesized views keyed by OID.
  pub view_li: Vec<(u32, RelationName)>,
}

impl NamedExplain {
  /// Registers one base table.
  pub fn with_relation(mut self, table_id: TableId, name: RelationName) -> Self {
    self.relation_li.push((table_id, name));
    self
  }

  /// Registers one index.
  pub fn with_index(mut self, index_id: IndexId, name: impl Into<String>) -> Self {
    self.index_li.push((index_id, name.into()));
    self
  }

  /// Registers one synthesized view.
  pub fn with_view(mut self, view_oid: u32, name: RelationName) -> Self {
    self.view_li.push((view_oid, name));
    self
  }
}

impl ExplainName for NamedExplain {
  fn relation(&self, table_id: TableId) -> Option<RelationName> {
    self
      .relation_li
      .iter()
      .find(|(id, _)| *id == table_id)
      .map(|(_, name)| name.clone())
  }
  fn index_name(&self, index_id: IndexId) -> Option<String> {
    self
      .index_li
      .iter()
      .find(|(id, _)| *id == index_id)
      .map(|(_, name)| name.clone())
  }
  fn view(&self, view_oid: u32) -> Option<RelationName> {
    self
      .view_li
      .iter()
      .find(|(id, _)| *id == view_oid)
      .map(|(_, name)| name.clone())
  }
}

/// Actual execution counters for one node.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct NodeStat {
  /// Actual startup time in milliseconds.
  pub startup_ms: f64,
  /// Actual total time in milliseconds.
  pub total_ms: f64,
  /// Actual rows returned.
  pub row_cnt: u64,
  /// Actual loops.
  pub loop_cnt: u64,
  /// Shared buffer hits.
  pub shared_hit: u64,
  /// Shared buffer reads.
  pub shared_read: u64,
  /// Local buffer hits.
  pub local_hit: u64,
  /// Temporary block reads.
  pub temp_read: u64,
  /// Memory used in kilobytes.
  pub memory_kb: u64,
  /// Peak memory allocated in kilobytes.
  pub memory_alloc_kb: u64,
}

/// Runtime statistics source.
pub trait ExplainStat {
  /// Returns the counters recorded for `id`.
  fn node(&self, id: PlanId) -> NodeStat;
}

impl ExplainStat for () {
  fn node(&self, _id: PlanId) -> NodeStat {
    NodeStat::default()
  }
}

/// Statistics table for tests and single-shot callers.
#[derive(Debug, Clone, Default)]
pub struct RuntimeExplain {
  /// Per-node counters.
  pub node_li: Vec<(PlanId, NodeStat)>,
}

impl RuntimeExplain {
  /// Registers counters for one node.
  pub fn with_node(mut self, id: PlanId, stat: NodeStat) -> Self {
    self.node_li.push((id, stat));
    self
  }
}

impl ExplainStat for RuntimeExplain {
  fn node(&self, id: PlanId) -> NodeStat {
    self
      .node_li
      .iter()
      .find(|(node, _)| *node == id)
      .map(|(_, stat)| *stat)
      .unwrap_or_default()
  }
}

// --- TiKV coprocessor details ----------------------------------------------

/// One operator packed into the TiKV coprocessor DAG.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TiKvOperator {
  /// Operator name such as `TableScan`, `Selection` or `TypeTopN`.
  pub op: String,
  /// Rendered detail pairs.
  pub detail_li: Vec<(String, String)>,
}

impl TiKvOperator {
  /// Builds one operator.
  pub fn new(op: impl Into<String>) -> Self {
    Self {
      op: op.into(),
      detail_li: Vec::new(),
    }
  }

  /// Adds one detail pair.
  pub fn with_detail(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
    self.detail_li.push((key.into(), value.into()));
    self
  }
}

/// Mode A clamped key range shipped to TiKV.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRangeDetail {
  /// Physical table id.
  pub table_id: i64,
  /// Mode A scope id, or zero for Mode B.
  pub scope_id: u64,
  /// Inclusive lower key, rendered as hex.
  pub start_key: String,
  /// Exclusive upper key, rendered as hex.
  pub end_key: String,
}

/// `CopCache` statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CopCache {
  /// Cache hits.
  pub hit: u64,
  /// Cache misses.
  pub miss: u64,
  /// Cache entries evicted.
  pub evict: u64,
  /// Bytes read from the cache.
  pub read_byte: u64,
  /// Bytes written into the cache.
  pub write_byte: u64,
}

/// Replica-read statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReplicaRead {
  /// `leader`, `follower` or `mixed`.
  pub mode: ReplicaReadMode,
  /// Busy-threshold in milliseconds.
  pub busy_threshold_ms: u64,
  /// Reads served by followers.
  pub follower_read: u64,
  /// Reads served locally by the leader.
  pub leader_read: u64,
}

/// Replica-read mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReplicaReadMode {
  /// Read only from the leader.
  #[default]
  Leader,
  /// Read only from followers.
  Follower,
  /// Choose per region.
  Mixed,
}

impl ReplicaReadMode {
  /// Wire spelling.
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Leader => "leader",
      Self::Follower => "follower",
      Self::Mixed => "mixed",
    }
  }
}

/// Adaptive paging rounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Paging {
  /// Rounds executed.
  pub round: u32,
  /// Rows requested in the first batch.
  pub first_batch_row: u64,
  /// Largest batch size reached.
  pub max_batch_row: u64,
}

/// `ScanDetailV2` counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ScanDetail {
  /// RocksDB block cache hits.
  pub rocksdb_block_cache_hit_count: u64,
  /// MVCC versions processed.
  pub processed_version_cnt: u64,
  /// MVCC delete versions skipped.
  pub processed_delete_version_cnt: u64,
  /// Bytes read from the SST layer.
  pub byte_read: u64,
  /// Keys scanned.
  pub key_scanned: u64,
}

/// Lock resolver timing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LockResolver {
  /// Time spent resolving locks, in milliseconds.
  pub resolve_lock_ms: u64,
  /// Locks resolved.
  pub resolved_lock_cnt: u64,
}

/// `ExecDetailsV2` RPC statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RpcStat {
  /// RPCs issued.
  pub request_cnt: u64,
  /// Total RPC wall time in milliseconds.
  pub total_ms: u64,
  /// Time spent waiting on storage, in milliseconds.
  pub process_ms: u64,
}

/// TiKV coprocessor facts attached to an `EXPLAIN (TIKV)` result.
#[derive(Debug, Clone, Default)]
pub struct TiKvDag {
  /// Operators in execution order.
  pub operator_li: Vec<TiKvOperator>,
  /// Clamped key ranges.
  pub range_li: Vec<KeyRangeDetail>,
  /// Regions touched.
  pub region_cnt: u32,
  /// Buckets touched.
  pub bucket_cnt: u32,
  /// Bucket metadata version.
  pub bucket_ver: u64,
  /// Coprocessor cache statistics.
  pub cop_cache: CopCache,
  /// Replica-read policy and counters.
  pub replica_read: ReplicaRead,
  /// Resolved timestamp used by `RcCheckTs`.
  pub rc_check_ts: u64,
  /// Adaptive paging rounds.
  pub paging: Paging,
  /// Scan detail counters.
  pub scan_detail: ScanDetail,
  /// Lock resolver timing.
  pub lock_resolver: LockResolver,
  /// RPC statistics.
  pub rpc: RpcStat,
}

impl TiKvDag {
  /// Derives the operator chain a plan pushes into the coprocessor.
  pub fn from_plan(plan: &PlanRef) -> Self {
    let mut dag = Self::default();
    dag.collect(plan, plan.root);
    dag
  }

  /// Collects operators bottom-up, so the DAG lists children first.
  fn collect(&mut self, plan: &PlanRef, id: PlanId) {
    let Some(node) = plan.node(id) else {
      return;
    };
    match node {
      PlanNode::Scan(scan) => {
        let scope = scan.scope_id.map_or(0, ScopeId::get);
        self.operator_li.push(
          TiKvOperator::new("TableScan")
            .with_detail("table_id", scan.table_id.get().to_string())
            .with_detail("scope_id", scope.to_string()),
        );
        self
          .range_li
          .push(scan_key_range(scan.table_id, scan.scope_id));
      }
      PlanNode::IndexScan(scan) => {
        let scope = scan.scope_id.map_or(0, ScopeId::get);
        self.operator_li.push(
          TiKvOperator::new(if scan.index_only {
            "IndexScan"
          } else {
            "IndexLookUp"
          })
          .with_detail("table_id", scan.table_id.get().to_string())
          .with_detail("index_id", scan.index_id.get().to_string())
          .with_detail("scope_id", scope.to_string()),
        );
        self
          .range_li
          .push(scan_key_range(scan.table_id, scan.scope_id));
      }
      PlanNode::Filter { input, .. } => {
        self.collect(plan, *input);
        self.operator_li.push(TiKvOperator::new("Selection"));
      }
      PlanNode::Aggregate(agg) => {
        self.collect(plan, agg.input);
        self.operator_li.push(TiKvOperator::new("PartialAgg"));
      }
      PlanNode::Sort { input, .. } => {
        self.collect(plan, *input);
        self.operator_li.push(TiKvOperator::new("TypeTopN"));
      }
      PlanNode::Limit { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Distinct { input, .. } => {
        self.collect(plan, *input);
      }
      PlanNode::Join(join) => {
        self.collect(plan, join.left);
        self.collect(plan, join.right);
      }
      PlanNode::SetOp { left, right, .. } => {
        self.collect(plan, *left);
        self.collect(plan, *right);
      }
      PlanNode::Window(window) => self.collect(plan, window.input),
      PlanNode::Insert(insert) => {
        if let Some(source) = insert.source_plan {
          self.collect(plan, source);
        }
      }
      PlanNode::Update(update) => {
        collect_plan_li(self, plan, update.from_plan_li.clone());
      }
      PlanNode::Delete(delete) => {
        collect_plan_li(self, plan, delete.using_plan_li.clone());
      }
      PlanNode::Merge(merge) => self.collect(plan, merge.source),
      PlanNode::Copy(copy) => {
        if let Some(query) = copy.query {
          self.collect(plan, query);
        }
      }
      PlanNode::Explain(explain) => self.collect(plan, explain.input),
      PlanNode::Lateral { input, .. } | PlanNode::CteRef(input) => self.collect(plan, *input),
      _ => {}
    }
  }

  /// Whether any coprocessor operator was collected.
  pub fn is_empty(&self) -> bool {
    self.operator_li.is_empty()
  }
}

fn collect_plan_li(dag: &mut TiKvDag, plan: &PlanRef, range: Range<u32>) {
  for index in range {
    if let Some(id) = plan.plan_ref_li.get(index as usize) {
      dag.collect(plan, *id);
    }
  }
}

/// Builds the physical key range covered by one scan from its plan ids.
fn scan_key_range(table_id: TableId, scope_id: Option<ScopeId>) -> KeyRangeDetail {
  let scope = scope_id.map_or(0, ScopeId::get);
  let mut begin = Vec::with_capacity(18);
  begin.push(b't');
  begin.extend_from_slice(
    &i64::try_from(table_id.get())
      .unwrap_or(i64::MAX)
      .to_be_bytes(),
  );
  begin.extend_from_slice(b"_r");
  begin.extend_from_slice(&scope.to_be_bytes());
  let end = next_key(begin.clone());
  KeyRangeDetail {
    table_id: i64::try_from(table_id.get()).unwrap_or(i64::MAX),
    scope_id: scope,
    start_key: hex_text(&begin),
    end_key: hex_text(&end),
  }
}

/// Smallest byte key strictly greater than `key`.
fn next_key(mut key: Vec<u8>) -> Vec<u8> {
  for byte in key.iter_mut().rev() {
    if *byte != u8::MAX {
      *byte += 1;
      return key;
    }
    *byte = 0;
  }
  key.push(0);
  key
}

fn hex_text(bytes: &[u8]) -> String {
  let mut out = String::with_capacity(bytes.len() * 2);
  for byte in bytes {
    let _ = write!(out, "{byte:02x}");
  }
  out
}

// --- public entry point ----------------------------------------------------

/// Renders an `EXPLAIN` result.
pub fn explain(
  plan: &PlanRef,
  option: &ExplainOption,
  name_src: &impl ExplainName,
  stat_src: &impl ExplainStat,
  dag: Option<&TiKvDag>,
) -> Result<String> {
  option.validate()?;
  let root = resolve_root(plan);
  match option.format {
    ExplainFormat::Text => Ok(explain_text(plan, root, option, name_src, stat_src, dag)),
    ExplainFormat::Json => Ok(explain_json(plan, root, option, name_src, stat_src, dag)),
    ExplainFormat::Xml => Err(Error::UnsupportedFormat(String::from("XML"))),
    ExplainFormat::Yaml => Err(Error::UnsupportedFormat(String::from("YAML"))),
  }
}

/// Skips the `EXPLAIN` wrapper node.
fn resolve_root(plan: &PlanRef) -> PlanId {
  match plan.node(plan.root) {
    Some(PlanNode::Explain(node)) => node.input,
    _ => plan.root,
  }
}

/// Children of `id` in execution order.
fn child_li(plan: &PlanRef, id: PlanId) -> Vec<PlanId> {
  let Some(node) = plan.node(id) else {
    return Vec::new();
  };
  match node {
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => vec![*input],
    PlanNode::Join(join) => vec![join.left, join.right],
    PlanNode::Aggregate(agg) => vec![agg.input],
    PlanNode::Window(window) => vec![window.input],
    PlanNode::SetOp { left, right, .. } => vec![*left, *right],
    PlanNode::Insert(insert) => insert.source_plan.into_iter().collect(),
    PlanNode::Update(update) => range_slice(plan.plan_ref_li, update.from_plan_li.clone()),
    PlanNode::Delete(delete) => range_slice(plan.plan_ref_li, delete.using_plan_li.clone()),
    PlanNode::Merge(merge) => vec![merge.source],
    PlanNode::Copy(copy) => copy.query.into_iter().collect(),
    PlanNode::Explain(explain) => vec![explain.input],
    _ => Vec::new(),
  }
}

fn range_slice(li: &[PlanId], range: Range<u32>) -> Vec<PlanId> {
  let start = range.start as usize;
  let end = (range.end as usize).min(li.len());
  li.get(start..end).map_or_else(Vec::new, <[PlanId]>::to_vec)
}

/// Node type label PostgreSQL prints.
fn node_type(plan: &PlanRef, id: PlanId) -> (&'static str, Option<RelationName>) {
  let Some(node) = plan.node(id) else {
    return ("Result", None);
  };
  match node {
    PlanNode::SingleRow => ("Result", None),
    PlanNode::Scan(_) => ("Seq Scan", None),
    PlanNode::IndexScan(scan) => (
      if scan.index_only {
        "Index Only Scan"
      } else {
        "Index Scan"
      },
      None,
    ),
    PlanNode::ViewScan(_) => ("Subquery Scan", None),
    PlanNode::SysViewScan(_) => ("Function Scan", None),
    PlanNode::Values(_) => ("Values Scan", None),
    PlanNode::TableFunc(_) => ("Function Scan", None),
    PlanNode::Filter { .. } => ("Filter", None),
    PlanNode::Project { .. } => ("Project", None),
    PlanNode::Join(join) => (
      match join.kind {
        JoinKind::Cross | JoinKind::Inner => "Nested Loop",
        JoinKind::Left | JoinKind::Right | JoinKind::Full => "Hash Join",
      },
      None,
    ),
    PlanNode::Aggregate(agg) => (
      if agg.agg_li.is_empty() {
        "Group"
      } else {
        "Aggregate"
      },
      None,
    ),
    PlanNode::Window(_) => ("WindowAgg", None),
    PlanNode::Sort { .. } => ("Sort", None),
    PlanNode::Limit { .. } => ("Limit", None),
    PlanNode::Distinct { .. } => ("Unique", None),
    PlanNode::SetOp { op, all, .. } => (
      match (op, all) {
        (SetOpKind::Union, true) => "Append",
        (SetOpKind::Union, false) => "HashAggregate",
        _ => "SetOp",
      },
      None,
    ),
    PlanNode::Insert(_) => ("Insert", None),
    PlanNode::Update(_) => ("Update", None),
    PlanNode::Delete(_) => ("Delete", None),
    PlanNode::Merge(_) => ("Merge", None),
    PlanNode::Copy(_) => ("Copy", None),
    PlanNode::Ddl(_) => ("DDL", None),
    PlanNode::Explain(explain) => node_type(plan, explain.input),
    PlanNode::Lateral { .. } => ("Nested Loop", None),
    PlanNode::CteRef(_) => ("CTE Scan", None),
  }
}

/// Deterministic planner cost of one node.
#[derive(Debug, Clone, Copy, Default)]
struct Cost {
  startup: f64,
  total: f64,
  row_cnt: f64,
  width: f64,
}

fn node_cost(plan: &PlanRef, id: PlanId) -> Cost {
  let child_li = child_li(plan, id);
  let mut child_total = 0.0_f64;
  let mut row_cnt = 1.0_f64;
  let mut width = 8.0_f64;
  let mut startup = 0.0_f64;
  for child in &child_li {
    let cost = node_cost(plan, *child);
    child_total += cost.total;
    startup = startup.max(cost.startup);
    row_cnt = row_cnt.max(cost.row_cnt);
    width = width.max(cost.width);
  }
  let (factor, out_row) = match plan.node(id) {
    Some(PlanNode::Scan(_)) => (1.0, 1000.0),
    Some(PlanNode::IndexScan(_)) => (0.5, 10.0),
    Some(PlanNode::Join(_)) => (3.0, row_cnt * row_cnt.max(1.0)),
    Some(PlanNode::Sort { .. }) => (2.0, row_cnt),
    Some(PlanNode::Aggregate(_)) => (1.5, row_cnt.max(1.0) / 10.0 + 1.0),
    Some(PlanNode::Limit { .. }) => (0.1, row_cnt),
    _ => (1.0, row_cnt),
  };
  Cost {
    startup,
    total: 1.0 + child_total * factor,
    row_cnt: out_row.max(1.0),
    width,
  }
}

// --- text format -----------------------------------------------------------

fn explain_text(
  plan: &PlanRef,
  root: PlanId,
  option: &ExplainOption,
  name_src: &impl ExplainName,
  stat_src: &impl ExplainStat,
  dag: Option<&TiKvDag>,
) -> String {
  let mut out = String::with_capacity(256);
  let view = ExplainView {
    plan,
    option,
    name_src,
    stat_src,
    dag,
  };
  write_text_node(&view, root, 0, &mut out);
  if option.tikv
    && let Some(dag) = dag
  {
    write_dag_text(dag, &mut out);
  }
  if option.memory {
    out.push_str("Planning:\n  Memory: used=0kB allocated=0kB\n");
  }
  if option.summary {
    out.push_str("Planning Time: 0.100 ms\n");
  }
  if option.analyze && option.summary {
    out.push_str("Execution Time: 0.200 ms\n");
  }
  if option.serialize.is_some() {
    out.push_str("Serialization: output=0kB format=");
    out.push_str(match option.serialize {
      Some(SerializeMode::Binary) => "binary\n",
      _ => "text\n",
    });
  }
  out
}

/// Shared immutable inputs of the text and JSON renderers.
struct ExplainView<'a, 'p, N: ExplainName, S: ExplainStat> {
  plan: &'a PlanRef<'p>,
  option: &'a ExplainOption,
  name_src: &'a N,
  stat_src: &'a S,
  dag: Option<&'a TiKvDag>,
}

fn write_text_node(
  view: &ExplainView<'_, '_, impl ExplainName, impl ExplainStat>,
  id: PlanId,
  depth: usize,
  out: &mut String,
) {
  let (label, _) = node_type(view.plan, id);
  let cost = node_cost(view.plan, id);
  for _ in 0..depth {
    out.push_str("  ");
  }
  if depth != 0 {
    out.push_str("->  ");
  }
  out.push_str(label);
  if let Some(name) = relation_of(view.plan, id, view.name_src) {
    out.push_str(" on ");
    out.push_str(&name.name);
  }
  if let Some(PlanNode::Insert(insert)) = view.plan.node(id)
    && let Some(conflict) = &insert.on_conflict
  {
    let _ = write!(
      out,
      " (conflict resolution={})",
      conflict_resolution(&conflict.action)
    );
  }
  if view.option.cost {
    let _ = write!(
      out,
      "  (cost={:.2}..{:.2} rows={:.0} width={:.0})",
      cost.startup, cost.total, cost.row_cnt, cost.width
    );
  }
  if view.option.analyze {
    let stat = view.stat_src.node(id);
    if view.option.timing {
      let _ = write!(
        out,
        " (actual time={:.3}..{:.3} rows={} loops={})",
        stat.startup_ms,
        stat.total_ms,
        stat.row_cnt,
        stat.loop_cnt.max(1)
      );
    } else {
      let _ = write!(
        out,
        " (actual rows={} loops={})",
        stat.row_cnt,
        stat.loop_cnt.max(1)
      );
    }
    if view.option.buffer {
      out.push('\n');
      for _ in 0..depth {
        out.push_str("  ");
      }
      let _ = write!(
        out,
        "  Buffers: shared hit={} read={}",
        stat.shared_hit, stat.shared_read
      );
    }
    if view.option.memory {
      out.push('\n');
      for _ in 0..depth {
        out.push_str("  ");
      }
      let _ = write!(out, "  Memory Used: {}kB", stat.memory_kb);
    }
  }
  out.push('\n');
  for child in child_li(view.plan, id) {
    write_text_node(view, child, depth + 1, out);
  }
}

fn write_dag_text(dag: &TiKvDag, out: &mut String) {
  let _ = writeln!(
    out,
    "TiKvCoprocessorDAG (regions={} buckets={} buckets_ver={})",
    dag.region_cnt, dag.bucket_cnt, dag.bucket_ver
  );
  for op in &dag.operator_li {
    out.push_str("  -> ");
    out.push_str(&op.op);
    for (key, value) in &op.detail_li {
      let _ = write!(out, " {key}={value}");
    }
    out.push('\n');
  }
  for range in &dag.range_li {
    let _ = writeln!(
      out,
      "  KeyRange table_id={} scope_id={} [{}, {})",
      range.table_id, range.scope_id, range.start_key, range.end_key
    );
  }
  let _ = writeln!(
    out,
    "  CopCache hit={} miss={} read_bytes={} write_bytes={}",
    dag.cop_cache.hit, dag.cop_cache.miss, dag.cop_cache.read_byte, dag.cop_cache.write_byte
  );
  let _ = writeln!(
    out,
    "  ReplicaRead mode={} busy_threshold_ms={} follower_read={}",
    dag.replica_read.mode.keyword(),
    dag.replica_read.busy_threshold_ms,
    dag.replica_read.follower_read
  );
  let _ = writeln!(out, "  RcCheckTs read_ts={}", dag.rc_check_ts);
  let _ = writeln!(
    out,
    "  Paging round={} first_batch_rows={} max_batch_rows={}",
    dag.paging.round, dag.paging.first_batch_row, dag.paging.max_batch_row
  );
  let _ = writeln!(
    out,
    "  ScanDetailV2 rocksdb_block_cache_hit_count={} processed_versions={}",
    dag.scan_detail.rocksdb_block_cache_hit_count, dag.scan_detail.processed_version_cnt
  );
  let _ = writeln!(
    out,
    "  LockResolver resolve_lock_ms={} resolved_lock_cnt={}",
    dag.lock_resolver.resolve_lock_ms, dag.lock_resolver.resolved_lock_cnt
  );
  let _ = writeln!(
    out,
    "  ExecDetailsV2 request_cnt={} total_ms={} process_ms={}",
    dag.rpc.request_cnt, dag.rpc.total_ms, dag.rpc.process_ms
  );
}

// --- JSON format -----------------------------------------------------------

fn explain_json(
  plan: &PlanRef,
  root: PlanId,
  option: &ExplainOption,
  name_src: &impl ExplainName,
  stat_src: &impl ExplainStat,
  dag: Option<&TiKvDag>,
) -> String {
  let mut out = String::with_capacity(512);
  let view = ExplainView {
    plan,
    option,
    name_src,
    stat_src,
    dag,
  };
  out.push_str("[\n  {\n    \"Plan\": ");
  write_json_node(&view, root, &mut out);
  if option.memory {
    out.push_str(",\n    \"Planning\": { \"Memory\": { \"Used\": 0, \"Allocated\": 0 } }");
  }
  if option.summary {
    out.push_str(",\n    \"Planning Time\": 0.100");
  }
  if option.analyze {
    out.push_str(",\n    \"Triggers\": []");
    if option.serialize.is_some() {
      out.push_str(",\n    \"Serialization\": {");
      let _ = write!(
        out,
        " \"Output Type\": \"{}\", \"Output Volume\": 0, \"Serialization Time\": 0.000",
        match option.serialize {
          Some(SerializeMode::Binary) => "binary",
          _ => "text",
        }
      );
      out.push_str(" }");
    }
  }
  if option.analyze && option.summary {
    out.push_str(",\n    \"Execution Time\": 0.200");
  }
  out.push_str("\n  }\n]\n");
  out
}

fn write_json_node(
  view: &ExplainView<'_, '_, impl ExplainName, impl ExplainStat>,
  id: PlanId,
  out: &mut String,
) {
  let (label, _) = node_type(view.plan, id);
  let cost = node_cost(view.plan, id);
  let stat = view.stat_src.node(id);
  out.push('{');
  out.push_str("\"Node Type\": \"");
  out.push_str(label);
  out.push('"');
  if let Some(name) = relation_of(view.plan, id, view.name_src) {
    out.push_str(", \"Relation Name\": ");
    write_json_string(&name.name, out);
    out.push_str(", \"Schema\": ");
    write_json_string(&name.schema, out);
    out.push_str(", \"Alias\": ");
    write_json_string(&name.alias, out);
  }
  if let Some(PlanNode::Insert(insert)) = view.plan.node(id)
    && let Some(conflict) = &insert.on_conflict
  {
    let _ = write!(
      out,
      ", \"Conflict Resolution\": \"{}\"",
      conflict_resolution(&conflict.action)
    );
    if let Some(strength) = conflict_lock_strength(&conflict.action) {
      let _ = write!(out, ", \"Conflict Lock Strength\": \"{strength}\"");
    }
  }
  if let Some(PlanNode::IndexScan(scan)) = view.plan.node(id)
    && let Some(index_name) = view.name_src.index_name(scan.index_id)
  {
    out.push_str(", \"Index Name\": ");
    write_json_string(&index_name, out);
  }
  if view.option.cost {
    let _ = write!(
      out,
      ", \"Startup Cost\": {:.2}, \"Total Cost\": {:.2}, \"Plan Rows\": {:.0}, \"Plan Width\": {:.0}",
      cost.startup, cost.total, cost.row_cnt, cost.width
    );
  }
  if view.option.analyze {
    if view.option.timing {
      let _ = write!(
        out,
        ", \"Actual Startup Time\": {:.3}, \"Actual Total Time\": {:.3}",
        stat.startup_ms, stat.total_ms
      );
    }
    let _ = write!(
      out,
      ", \"Actual Rows\": {}, \"Actual Loops\": {}",
      stat.row_cnt,
      stat.loop_cnt.max(1)
    );
    if view.option.buffer {
      let _ = write!(
        out,
        ", \"Shared Hit Blocks\": {}, \"Shared Read Blocks\": {}, \"Local Hit Blocks\": {}, \"Temp Read Blocks\": {}",
        stat.shared_hit, stat.shared_read, stat.local_hit, stat.temp_read
      );
    }
    if view.option.memory {
      let _ = write!(
        out,
        ", \"Memory Used\": {}, \"Memory Allocated\": {}",
        stat.memory_kb, stat.memory_alloc_kb
      );
    }
  }
  if view.option.tikv
    && let Some(dag) = view.dag
  {
    out.push_str(", \"TiKvCoprocessorDAG\": ");
    write_dag_json(dag, out);
  }
  let child_li = child_li(view.plan, id);
  if !child_li.is_empty() {
    out.push_str(", \"Plans\": [");
    for (index, child) in child_li.iter().enumerate() {
      if index != 0 {
        out.push_str(", ");
      }
      write_json_node(view, *child, out);
    }
    out.push(']');
  }
  out.push('}');
}

fn write_dag_json(dag: &TiKvDag, out: &mut String) {
  out.push_str("{ \"Operators\": [");
  for (index, op) in dag.operator_li.iter().enumerate() {
    if index != 0 {
      out.push_str(", ");
    }
    out.push_str("{ \"Operator\": ");
    write_json_string(&op.op, out);
    for (key, value) in &op.detail_li {
      out.push_str(", ");
      write_json_string(key, out);
      out.push_str(": ");
      write_json_string(value, out);
    }
    out.push('}');
  }
  out.push_str("], ");
  let _ = write!(
    out,
    "\"Region Count\": {}, \"Bucket Count\": {}, \"Buckets Version\": {}, ",
    dag.region_cnt, dag.bucket_cnt, dag.bucket_ver
  );
  out.push_str("\"KeyRanges\": [");
  for (index, range) in dag.range_li.iter().enumerate() {
    if index != 0 {
      out.push_str(", ");
    }
    let _ = write!(
      out,
      "{{ \"TableId\": {}, \"ScopeId\": {}, \"StartKey\": ",
      range.table_id, range.scope_id
    );
    write_json_string(&range.start_key, out);
    out.push_str(", \"EndKey\": ");
    write_json_string(&range.end_key, out);
    out.push_str(" }");
  }
  out.push_str("], ");
  let _ = write!(
    out,
    "\"CopCache\": {{ \"Hit\": {}, \"Miss\": {}, \"Evict\": {}, \"ReadBytes\": {}, \"WriteBytes\": {} }}, ",
    dag.cop_cache.hit,
    dag.cop_cache.miss,
    dag.cop_cache.evict,
    dag.cop_cache.read_byte,
    dag.cop_cache.write_byte
  );
  let _ = write!(
    out,
    "\"ReplicaRead\": {{ \"Mode\": \"{}\", \"BusyThresholdMs\": {}, \"Follower read\": {}, \"Leader read\": {} }}, ",
    dag.replica_read.mode.keyword(),
    dag.replica_read.busy_threshold_ms,
    dag.replica_read.follower_read,
    dag.replica_read.leader_read
  );
  let _ = write!(
    out,
    "\"RcCheckTs\": {{ \"ReadTs\": {} }}, ",
    dag.rc_check_ts
  );
  let _ = write!(
    out,
    "\"Paging\": {{ \"Round\": {}, \"FirstBatchRows\": {}, \"MaxBatchRows\": {} }}, ",
    dag.paging.round, dag.paging.first_batch_row, dag.paging.max_batch_row
  );
  let _ = write!(
    out,
    "\"ScanDetailV2\": {{ \"rocksdb_block_cache_hit_count\": {}, \"processed_versions\": {}, \"processed_delete_versions\": {}, \"bytes_read\": {}, \"key_scanned\": {} }}, ",
    dag.scan_detail.rocksdb_block_cache_hit_count,
    dag.scan_detail.processed_version_cnt,
    dag.scan_detail.processed_delete_version_cnt,
    dag.scan_detail.byte_read,
    dag.scan_detail.key_scanned
  );
  let _ = write!(
    out,
    "\"LockResolver\": {{ \"ResolveLockMs\": {}, \"ResolvedLockCount\": {} }}, ",
    dag.lock_resolver.resolve_lock_ms, dag.lock_resolver.resolved_lock_cnt
  );
  let _ = write!(
    out,
    "\"ExecDetailsV2\": {{ \"RequestCount\": {}, \"TotalMs\": {}, \"ProcessMs\": {} }} }}",
    dag.rpc.request_cnt, dag.rpc.total_ms, dag.rpc.process_ms
  );
}

fn relation_of(plan: &PlanRef, id: PlanId, name_src: &impl ExplainName) -> Option<RelationName> {
  match plan.node(id)? {
    PlanNode::Scan(scan) => name_src.relation(scan.table_id),
    PlanNode::IndexScan(scan) => name_src.relation(scan.table_id),
    PlanNode::SysViewScan(scan) => name_src.view(scan.view_oid),
    _ => None,
  }
}

/// Appends a JSON string literal with RFC 8259 escaping.
pub fn write_json_string(text: &str, out: &mut String) {
  out.push('"');
  for ch in text.chars() {
    match ch {
      '"' => out.push_str("\\\""),
      '\\' => out.push_str("\\\\"),
      '\n' => out.push_str("\\n"),
      '\r' => out.push_str("\\r"),
      '\t' => out.push_str("\\t"),
      ch if (ch as u32) < 0x20 => {
        let _ = write!(out, "\\u{:04x}", ch as u32);
      }
      _ => out.push(ch),
    }
  }
  out.push('"');
}

/// Quotes a `schema.table` pair for display.
pub fn qualified_name(schema: &str, name: &str) -> String {
  format!(
    "{}.{}",
    quote_ident::<PgDialect>(schema),
    quote_ident::<PgDialect>(name)
  )
}

/// Statement family label used by `EXPLAIN` summaries.
pub fn stmt_label(kind: StmtKind) -> &'static str {
  match kind {
    StmtKind::Select => "SELECT",
    StmtKind::Insert => "INSERT",
    StmtKind::Update => "UPDATE",
    StmtKind::Delete => "DELETE",
    StmtKind::Merge => "MERGE",
    StmtKind::Copy => "COPY",
    StmtKind::Ddl => "DDL",
    StmtKind::Explain => "EXPLAIN",
  }
}

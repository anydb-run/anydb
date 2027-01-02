//! Coordinated cross-node cluster drain barrier state machine and wire protocol (`UL1_35`).

use std::collections::BTreeMap;

use crate::error::{Error, Result};

/// Phase of a coordinated cross-node usage-persistence drain batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub enum WireDrainBatchPhase {
  /// No active drain batch covers the queried `(node_id, incarnation)`.
  #[default]
  None,
  /// Batch is active and still awaiting final usage persistence from one or more members.
  Pending,
  /// All expected `(node_id, incarnation)` members persisted final usage; backends may stop.
  Released,
  /// Drain batch failed (member flush error, down/restart, stale incarnation, or deadline).
  Failed,
}

/// Expected `(node_id, incarnation)` participant in a cluster drain batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireDrainBatchMemberId {
  /// Target cluster node id (`spi_node`).
  pub node_id: u64,
  /// Expected monotonic member incarnation.
  pub incarnation: u64,
}

/// Per-member status returned in [`WireDrainBatchResp`].
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireDrainBatchMember {
  /// Target cluster node id.
  pub node_id: u64,
  /// Expected member incarnation.
  pub incarnation: u64,
  /// Whether this member has reported completion or failure.
  pub acked: bool,
  /// Whether local final usage persistence succeeded when `acked == true`.
  pub flushed_ok: bool,
  /// Optional member-level failure message when `acked && !flushed_ok`.
  pub err: String,
}

/// Request payload for `M_TOPO_DRAIN_BATCH_BEGIN`.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireDrainBatchBeginReq {
  /// Unique positive identifier for this coordinated stop batch.
  pub batch_id: u64,
  /// Non-empty participant list with exact expected `(node_id, incarnation)` pairs.
  pub member_li: Vec<WireDrainBatchMemberId>,
  /// Absolute wall-clock expiration timestamp in milliseconds.
  pub deadline_ms: u64,
  /// Caller wall-clock timestamp in milliseconds.
  pub now_ms: u64,
}

/// Request payload for `M_TOPO_DRAIN_BATCH_REPORT`.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireDrainBatchReportReq {
  /// Target batch id (`0` matches the currently active batch covering `node_id`).
  pub batch_id: u64,
  /// Reporting cluster node id.
  pub node_id: u64,
  /// Reporting member incarnation.
  pub incarnation: u64,
  /// Whether local final usage persistence succeeded.
  pub flushed_ok: bool,
  /// Concrete local error detail when `flushed_ok == false`.
  pub err: String,
  /// Optional long-poll wait budget in milliseconds while `phase == Pending`.
  pub wait_ms: u64,
  /// Caller wall-clock timestamp in milliseconds.
  pub now_ms: u64,
}

/// Typed response returned by `M_TOPO_DRAIN_BATCH_BEGIN` and `M_TOPO_DRAIN_BATCH_REPORT`.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireDrainBatchResp {
  /// Whether the RPC request itself was valid and committed/served.
  pub ok: bool,
  /// Whether a matching batch was found for the queried batch or `(node_id, incarnation)`.
  pub found: bool,
  /// Matched batch id (`0` when `found == false`).
  pub batch_id: u64,
  /// Current batch phase.
  pub phase: WireDrainBatchPhase,
  /// Number of members that have acked `flushed_ok == true`.
  pub acked_cnt: u32,
  /// Total participant count in this batch.
  pub total_cnt: u32,
  /// Absolute batch deadline in milliseconds.
  pub deadline_ms: u64,
  /// Failure reason when `phase == Failed` or `ok == false`.
  pub reason: String,
  /// Ordered per-member status snapshot.
  pub member_li: Vec<WireDrainBatchMember>,
}

/// Persisted snapshot payload for [`DrainBatchMachine`].
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireDrainBatchSnapshot {
  /// Active or terminal batch id.
  pub batch_id: u64,
  /// Absolute batch deadline in milliseconds.
  pub deadline_ms: u64,
  /// Batch phase.
  pub phase: WireDrainBatchPhase,
  /// Failure reason if `phase == Failed`.
  pub fail_reason: String,
  /// Ordered member entries.
  pub member_li: Vec<WireDrainBatchMember>,
}

/// Result of inspecting [`DrainBatchMachine`] before proposing a Raft log entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryDrainDecision {
  /// Immediate read-only response without Raft mutation.
  ReplyImmediate(WireDrainBatchResp),
  /// Member has not yet reported (or reported a failure override); propose `ReportDrainBatch`.
  NeedPropose,
  /// Active batch reached `deadline_ms`; propose `ExpireDrainBatch`.
  NeedExpire(u64),
  /// Invalid parameters or stale incarnation rejected locally.
  BadReq(String),
}

#[derive(Debug, Clone)]
struct DrainEntry {
  incarnation: u64,
  acked: bool,
  flushed_ok: bool,
  err: String,
}

#[derive(Debug, Clone)]
struct DrainBatchState {
  batch_id: u64,
  deadline_ms: u64,
  phase: WireDrainBatchPhase,
  fail_reason: String,
  member_map: BTreeMap<u64, DrainEntry>,
}

impl DrainBatchState {
  fn not_found() -> WireDrainBatchResp {
    WireDrainBatchResp {
      ok: true,
      found: false,
      batch_id: 0,
      phase: WireDrainBatchPhase::None,
      acked_cnt: 0,
      total_cnt: 0,
      deadline_ms: 0,
      reason: String::new(),
      member_li: Vec::new(),
    }
  }

  fn matches_member_li(&self, expected_li: &[WireDrainBatchMemberId]) -> bool {
    if self.member_map.len() != expected_li.len() {
      return false;
    }
    expected_li.iter().all(|m| {
      self
        .member_map
        .get(&m.node_id)
        .is_some_and(|cur| cur.incarnation == m.incarnation)
    })
  }

  fn to_resp(&self) -> WireDrainBatchResp {
    let mut acked_cnt = 0_u32;
    let mut member_li = Vec::with_capacity(self.member_map.len());
    for (&node_id, e) in &self.member_map {
      if e.acked && e.flushed_ok {
        acked_cnt = acked_cnt.saturating_add(1);
      }
      member_li.push(WireDrainBatchMember {
        node_id,
        incarnation: e.incarnation,
        acked: e.acked,
        flushed_ok: e.flushed_ok,
        err: e.err.clone(),
      });
    }
    let total_cnt = u32::try_from(self.member_map.len()).unwrap_or(u32::MAX);
    WireDrainBatchResp {
      ok: true,
      found: true,
      batch_id: self.batch_id,
      phase: self.phase,
      acked_cnt,
      total_cnt,
      deadline_ms: self.deadline_ms,
      reason: self.fail_reason.clone(),
      member_li,
    }
  }

  fn fail(&mut self, reason: String) {
    if self.phase == WireDrainBatchPhase::Pending {
      self.phase = WireDrainBatchPhase::Failed;
      self.fail_reason = reason;
    }
  }

  /// Marks a pending or released batch as failed without overwriting terminal phases.
  fn fail_active(&mut self, reason: String) {
    if matches!(
      self.phase,
      WireDrainBatchPhase::Pending | WireDrainBatchPhase::Released
    ) {
      self.phase = WireDrainBatchPhase::Failed;
      self.fail_reason = reason;
    }
  }

  fn pending_node_summary(&self) -> String {
    let mut missing_li = Vec::new();
    for (&node_id, e) in &self.member_map {
      if !e.acked || !e.flushed_ok {
        missing_li.push(node_id.to_string());
      }
    }
    missing_li.join(",")
  }
}

/// Deterministic consensus-replicated state machine tracking one active cluster drain batch.
#[derive(Debug, Default, Clone)]
pub struct DrainBatchMachine {
  active: Option<DrainBatchState>,
  change_seq: u64,
}

impl DrainBatchMachine {
  /// Creates an empty [`DrainBatchMachine`].
  #[must_use]
  pub fn new() -> Self {
    Self {
      active: None,
      change_seq: 0,
    }
  }

  /// Monotonically incremented sequence bumped on every state transition.
  #[must_use]
  pub fn change_seq(&self) -> u64 {
    self.change_seq
  }

  /// Starts or idempotently repeats a coordinated stop batch after validating all members.
  pub fn apply_begin(
    &mut self,
    req: &WireDrainBatchBeginReq,
    view_check: impl Fn(u64) -> Option<(u64, bool)>,
    hwm_check: impl Fn(u64) -> u64,
  ) -> Result<WireDrainBatchResp> {
    if req.batch_id == 0 || req.member_li.is_empty() || req.deadline_ms <= req.now_ms {
      return Err(Error::Invalid(String::from(
        "cluster drain batch requires positive batch_id, members, and future deadline",
      )));
    }
    let mut member_map = BTreeMap::new();
    for m in &req.member_li {
      if m.node_id == 0 || m.incarnation == 0 {
        return Err(Error::Invalid(String::from(
          "cluster drain member node_id and incarnation must be non-zero",
        )));
      }
      if member_map
        .insert(
          m.node_id,
          DrainEntry {
            incarnation: m.incarnation,
            acked: false,
            flushed_ok: false,
            err: String::new(),
          },
        )
        .is_some()
      {
        return Err(Error::Invalid(format!(
          "duplicate member {} in cluster drain batch {}",
          m.node_id, req.batch_id
        )));
      }
    }
    if let Some(cur) = &mut self.active {
      if cur.batch_id == req.batch_id {
        if cur.matches_member_li(&req.member_li) {
          // Repeating an existing batch never clears terminal state, so a
          // restarted coordinator cannot reopen an old failure or release.
          return Ok(cur.to_resp());
        }
        return Err(Error::Invalid(format!(
          "cluster drain batch {} member list mismatch",
          cur.batch_id
        )));
      }
      if cur.phase == WireDrainBatchPhase::Pending {
        if req.now_ms < cur.deadline_ms {
          return Err(Error::Invalid(format!(
            "cluster drain batch {} is still pending",
            cur.batch_id
          )));
        }
        let missing = cur.pending_node_summary();
        cur.fail(format!(
          "cluster drain batch {} expired waiting for nodes [{missing}]",
          cur.batch_id
        ));
        self.change_seq = self.change_seq.wrapping_add(1);
      }
    }
    for (&node_id, entry) in &member_map {
      let hwm = hwm_check(node_id);
      if entry.incarnation < hwm {
        return Err(Error::Invalid(format!(
          "stale incarnation {} < hwm {} for cluster drain member {}",
          entry.incarnation, hwm, node_id
        )));
      }
      let Some((cur_inc, is_down)) = view_check(node_id) else {
        return Err(Error::Invalid(format!(
          "unknown member {node_id} in cluster drain batch {}",
          req.batch_id
        )));
      };
      if is_down {
        return Err(Error::Invalid(format!(
          "cannot start cluster drain with down member {node_id}"
        )));
      }
      if cur_inc != entry.incarnation {
        return Err(Error::Invalid(format!(
          "member {node_id} incarnation mismatch: expected {cur_inc}, got {}",
          entry.incarnation
        )));
      }
    }
    let state = DrainBatchState {
      batch_id: req.batch_id,
      deadline_ms: req.deadline_ms,
      phase: WireDrainBatchPhase::Pending,
      fail_reason: String::new(),
      member_map,
    };
    let resp = state.to_resp();
    self.active = Some(state);
    self.change_seq = self.change_seq.wrapping_add(1);
    Ok(resp)
  }

  /// Applies one participant's final usage-persistence outcome to the matching batch.
  pub fn apply_report(
    &mut self,
    req: &WireDrainBatchReportReq,
    view_check: impl Fn(u64) -> Option<(u64, bool)>,
  ) -> Result<WireDrainBatchResp> {
    if req.node_id == 0 || req.incarnation == 0 {
      return Err(Error::Invalid(String::from(
        "cluster drain report requires non-zero node_id and incarnation",
      )));
    }
    let Some(batch) = self.matching_mut(req.batch_id, req.node_id) else {
      return Ok(DrainBatchState::not_found());
    };
    let Some(entry) = batch.member_map.get(&req.node_id) else {
      return Ok(DrainBatchState::not_found());
    };
    if req.batch_id == 0 && req.incarnation > entry.incarnation {
      return Ok(DrainBatchState::not_found());
    }
    if entry.incarnation != req.incarnation {
      return Err(Error::Invalid(format!(
        "stale incarnation {} != {} for cluster drain batch {}",
        req.incarnation, entry.incarnation, batch.batch_id
      )));
    }
    if batch.phase != WireDrainBatchPhase::Pending {
      return Ok(batch.to_resp());
    }
    if let Some((cur_inc, is_down)) = view_check(req.node_id)
      && (is_down || cur_inc != entry.incarnation)
    {
      batch.fail(format!(
        "member {} down or restarted (incarnation {cur_inc}) during cluster drain",
        req.node_id
      ));
      let resp = batch.to_resp();
      self.change_seq = self.change_seq.wrapping_add(1);
      return Ok(resp);
    }
    if req.now_ms >= batch.deadline_ms {
      let missing = batch.pending_node_summary();
      batch.fail(format!(
        "cluster drain batch {} expired waiting for nodes [{missing}]",
        batch.batch_id
      ));
      let resp = batch.to_resp();
      self.change_seq = self.change_seq.wrapping_add(1);
      return Ok(resp);
    }
    let Some(entry) = batch.member_map.get_mut(&req.node_id) else {
      return Ok(DrainBatchState::not_found());
    };
    if !req.flushed_ok {
      entry.acked = true;
      entry.flushed_ok = false;
      entry.err = req.err.clone();
      let detail = if req.err.is_empty() {
        format!("member {} final usage flush failed", req.node_id)
      } else {
        format!(
          "member {} final usage flush failed: {}",
          req.node_id, req.err
        )
      };
      batch.fail(detail);
      let resp = batch.to_resp();
      self.change_seq = self.change_seq.wrapping_add(1);
      return Ok(resp);
    }
    entry.acked = true;
    entry.flushed_ok = true;
    entry.err.clear();
    if batch.member_map.values().all(|e| e.acked && e.flushed_ok) {
      batch.phase = WireDrainBatchPhase::Released;
    }
    let resp = batch.to_resp();
    self.change_seq = self.change_seq.wrapping_add(1);
    Ok(resp)
  }

  /// Marks a pending batch as failed when its deadline elapses.
  pub fn expire_if_due(&mut self, batch_id: u64, now_ms: u64) -> Option<WireDrainBatchResp> {
    let batch = self.active.as_mut()?;
    if batch.phase != WireDrainBatchPhase::Pending {
      return None;
    }
    if batch_id != 0 && batch.batch_id != batch_id {
      return None;
    }
    if now_ms < batch.deadline_ms {
      return None;
    }
    let missing = batch.pending_node_summary();
    batch.fail(format!(
      "cluster drain batch {} expired waiting for nodes [{missing}]",
      batch.batch_id
    ));
    let resp = batch.to_resp();
    self.change_seq = self.change_seq.wrapping_add(1);
    Some(resp)
  }

  /// Fails any pending or released batch covering `node_id` when that member goes down
  /// or restarts, so peers never tear down with a stale release confirmation.
  pub fn on_member_down_or_rejoin(&mut self, node_id: u64, new_incarnation: u64) -> bool {
    let Some(batch) = self.active.as_mut() else {
      return false;
    };
    if !matches!(
      batch.phase,
      WireDrainBatchPhase::Pending | WireDrainBatchPhase::Released
    ) || !batch.member_map.contains_key(&node_id)
    {
      return false;
    }
    batch.fail_active(format!(
      "member {node_id} lost or restarted (incarnation {new_incarnation}) during cluster drain"
    ));
    self.change_seq = self.change_seq.wrapping_add(1);
    true
  }

  /// Evaluates whether a report RPC can reply immediately or must commit a Raft mutation.
  #[must_use]
  pub fn query_for_report(&self, req: &WireDrainBatchReportReq, now_ms: u64) -> QueryDrainDecision {
    if req.node_id == 0 || req.incarnation == 0 {
      return QueryDrainDecision::BadReq(String::from(
        "cluster drain report requires non-zero node_id and incarnation",
      ));
    }
    let Some(batch) = self.matching(req.batch_id, req.node_id) else {
      return QueryDrainDecision::ReplyImmediate(DrainBatchState::not_found());
    };
    let Some(entry) = batch.member_map.get(&req.node_id) else {
      return QueryDrainDecision::ReplyImmediate(DrainBatchState::not_found());
    };
    if req.batch_id == 0 && req.incarnation > entry.incarnation {
      return QueryDrainDecision::ReplyImmediate(DrainBatchState::not_found());
    }
    if entry.incarnation != req.incarnation {
      return QueryDrainDecision::BadReq(format!(
        "stale incarnation {} != {} for cluster drain batch {}",
        req.incarnation, entry.incarnation, batch.batch_id
      ));
    }
    if batch.phase != WireDrainBatchPhase::Pending {
      return QueryDrainDecision::ReplyImmediate(batch.to_resp());
    }
    if now_ms >= batch.deadline_ms {
      return QueryDrainDecision::NeedExpire(batch.batch_id);
    }
    if entry.acked {
      if req.flushed_ok || !entry.flushed_ok {
        return QueryDrainDecision::ReplyImmediate(batch.to_resp());
      }
      return QueryDrainDecision::NeedPropose;
    }
    QueryDrainDecision::NeedPropose
  }

  /// Reads the current batch state for a long-poll waiter matching `(batch_id, node_id, incarnation)`.
  pub fn current_resp(
    &self,
    batch_id: u64,
    node_id: u64,
    incarnation: u64,
  ) -> Result<WireDrainBatchResp> {
    let Some(batch) = self.matching(batch_id, node_id) else {
      return Ok(DrainBatchState::not_found());
    };
    let Some(entry) = batch.member_map.get(&node_id) else {
      return Ok(DrainBatchState::not_found());
    };
    if batch_id == 0 && incarnation > entry.incarnation {
      return Ok(DrainBatchState::not_found());
    }
    if entry.incarnation != incarnation {
      return Err(Error::Invalid(format!(
        "stale incarnation {incarnation} != {} for cluster drain batch {}",
        entry.incarnation, batch.batch_id
      )));
    }
    Ok(batch.to_resp())
  }

  /// Exports optional snapshot state when a batch exists.
  #[must_use]
  pub fn export_snapshot(&self) -> Option<WireDrainBatchSnapshot> {
    let batch = self.active.as_ref()?;
    let member_li = batch
      .member_map
      .iter()
      .map(|(&node_id, e)| WireDrainBatchMember {
        node_id,
        incarnation: e.incarnation,
        acked: e.acked,
        flushed_ok: e.flushed_ok,
        err: e.err.clone(),
      })
      .collect();
    Some(WireDrainBatchSnapshot {
      batch_id: batch.batch_id,
      deadline_ms: batch.deadline_ms,
      phase: batch.phase,
      fail_reason: batch.fail_reason.clone(),
      member_li,
    })
  }

  /// Restores snapshot state installed from Witness consensus compaction.
  pub fn install_snapshot(&mut self, snap: Option<WireDrainBatchSnapshot>) {
    self.active = snap.filter(|s| s.batch_id != 0).map(|s| {
      let member_map = s
        .member_li
        .into_iter()
        .map(|m| {
          (
            m.node_id,
            DrainEntry {
              incarnation: m.incarnation,
              acked: m.acked,
              flushed_ok: m.flushed_ok,
              err: m.err,
            },
          )
        })
        .collect();
      DrainBatchState {
        batch_id: s.batch_id,
        deadline_ms: s.deadline_ms,
        phase: s.phase,
        fail_reason: s.fail_reason,
        member_map,
      }
    });
    self.change_seq = self.change_seq.wrapping_add(1);
  }

  fn matching(&self, batch_id: u64, node_id: u64) -> Option<&DrainBatchState> {
    let batch = self.active.as_ref()?;
    if batch_id == 0 {
      batch.member_map.contains_key(&node_id).then_some(batch)
    } else {
      (batch.batch_id == batch_id).then_some(batch)
    }
  }

  fn matching_mut(&mut self, batch_id: u64, node_id: u64) -> Option<&mut DrainBatchState> {
    let batch = self.active.as_mut()?;
    if batch_id == 0 {
      batch.member_map.contains_key(&node_id).then_some(batch)
    } else {
      (batch.batch_id == batch_id).then_some(batch)
    }
  }
}

#[cfg(feature = "role-consensus")]
use {
  super::{
    format::{WireIncarnationHwm, WireTopoSnapshotBlob},
    state::{TopoMutOut, TopoState},
  },
  anydb_cluster_topo::TopoSnapshot,
  anydb_spi_cluster::MemberState,
  anydb_spi_type::NodeId,
  hio_sync::Notify,
};

#[cfg(feature = "role-consensus")]
#[derive(Clone, icode::Encode, icode::Decode)]
pub(super) enum WireDrainCmd {
  Begin(WireDrainBatchBeginReq),
  Report(WireDrainBatchReportReq),
  Expire { batch_id: u64, now_ms: u64 },
}

#[cfg(feature = "role-consensus")]
pub(super) fn apply_drain_cmd_for_witness(
  drain: &mut DrainBatchMachine,
  state: &TopoState,
  wake: &Notify,
  cmd: WireDrainCmd,
) -> Result<TopoMutOut> {
  let view_check = |nid: u64| {
    state
      .view
      .member(NodeId(nid))
      .map(|m| (m.incarnation, m.state == MemberState::Down))
  };
  let resp = match cmd {
    WireDrainCmd::Begin(req) => {
      let hwm_check = |nid: u64| {
        state
          .incarnation_hwm_map
          .get(&NodeId(nid))
          .copied()
          .unwrap_or(0)
      };
      drain.apply_begin(&req, view_check, hwm_check)?
    }
    WireDrainCmd::Report(req) => drain.apply_report(&req, view_check)?,
    WireDrainCmd::Expire { batch_id, now_ms } => match drain.expire_if_due(batch_id, now_ms) {
      Some(resp) => resp,
      None => WireDrainBatchResp {
        ok: true,
        found: false,
        phase: WireDrainBatchPhase::None,
        ..Default::default()
      },
    },
  };
  wake.notify_waiter_li();
  Ok(TopoMutOut::DrainBatch(resp))
}

#[cfg(feature = "role-consensus")]
pub(super) fn notify_drain_on_member_change(
  drain: &mut DrainBatchMachine,
  state: &TopoState,
  wake: &Notify,
  nid: NodeId,
  prev_inc: u64,
  prev_state: MemberState,
) {
  let Some(m) = state.view.member(nid) else {
    return;
  };
  let inc_bumped = m.incarnation > prev_inc;
  let became_down = m.state == MemberState::Down && prev_state != MemberState::Down;
  if (inc_bumped || became_down) && drain.on_member_down_or_rejoin(nid.0, m.incarnation) {
    wake.notify_waiter_li();
  }
}

#[cfg(feature = "role-consensus")]
pub(super) fn encode_witness_snapshot(state: &TopoState, drain: &DrainBatchMachine) -> Vec<u8> {
  let (_, sc, snap) = state.snapshot();
  let hwm_li = state
    .incarnation_hwm_map
    .iter()
    .map(|(&k, &v)| WireIncarnationHwm {
      node_id: k.0,
      hwm: v,
    })
    .collect();
  let retired_li = state
    .retired_grant_map
    .iter()
    .map(|(s, (o, ep))| (s.0, o.0, ep.0))
    .collect();
  let blob = WireTopoSnapshotBlob {
    shard_count: sc,
    snap: snap.to_wire(),
    hwm_li,
    retired_li,
    drain: drain.export_snapshot(),
  };
  icode::encode(&blob)
}

#[cfg(feature = "role-consensus")]
pub(super) fn install_witness_snapshot(
  state: &mut TopoState,
  drain: &mut DrainBatchMachine,
  wake: &Notify,
  bytes: &[u8],
) -> Result<()> {
  if bytes.is_empty() {
    return Err(Error::Invalid("empty witness topology snapshot".into()));
  }
  let blob = icode::decode::<WireTopoSnapshotBlob>(bytes)
    .map_err(|e| Error::Invalid(format!("decode witness topo snapshot blob: {e}")))?;
  let snap = TopoSnapshot::from_wire(blob.snap)
    .map_err(|e| Error::Invalid(format!("decode witness topo snapshot: {e}")))?;
  state.install_witness_snapshot(
    blob.shard_count,
    snap,
    blob.hwm_li.into_iter().map(|x| (x.node_id, x.hwm)),
    &blob.retired_li,
  )?;
  drain.install_snapshot(blob.drain);
  wake.notify_waiter_li();
  Ok(())
}

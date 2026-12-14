//! PostgreSQL 19 `EXPLAIN` rendering, including `FORMAT JSON` for pgAdmin 4.

mod cost;
mod dag;
mod json;
mod name;
mod option;
mod stat;
mod text;

use anydb_base::LockStrength;
use anydb_plan::{ConflictAction, PlanId, PlanNode, PlanRef};
pub use dag::{
  CopCache, KeyRangeDetail, LockResolver, Paging, ReplicaRead, ReplicaReadMode, RpcStat,
  ScanDetail, TiKvDag, TiKvOperator,
};
pub use name::{ExplainName, NamedExplain, RelationName};
pub use option::{ExplainFormat, ExplainOption, SerializeMode};
pub use stat::{ExplainStat, NodeStat, RuntimeExplain};

use crate::error::{Error, Result};

/// Stack bytes a single worker core dedicates to recursive rendering.
const RENDER_STACK_BYTE: usize = 8 * 1024 * 1024;
/// Conservative stack budget of one recursive `write_node` frame.
///
/// A frame holds the borrowed view plus formatting temporaries and is only a
/// few hundred bytes in release builds; 32 KiB leaves a wide margin for debug
/// builds and deep generic instantiations.
const RENDER_FRAME_BYTE: usize = 32 * 1024;
/// Maximum plan-tree depth the renderers walk before returning an error.
pub(crate) const MAX_RENDER_DEPTH: usize = RENDER_STACK_BYTE / RENDER_FRAME_BYTE;

/// Shared immutable inputs of the text and JSON renderers.
pub(crate) struct View<'a, 'p, N: ExplainName, S: ExplainStat> {
  pub plan: &'a PlanRef<'p>,
  pub option: &'a ExplainOption,
  pub name_src: &'a N,
  pub stat_src: &'a S,
  pub dag: Option<&'a TiKvDag>,
}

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
  let view = View {
    plan,
    option,
    name_src,
    stat_src,
    dag,
  };
  match option.format {
    ExplainFormat::Text => text::render(&view, root),
    ExplainFormat::Json => json::render(&view, root),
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

/// PostgreSQL `Conflict Resolution` text for a bound conflict action.
pub(crate) fn conflict_resolution(action: &ConflictAction) -> &'static str {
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
pub(crate) fn conflict_lock_strength(action: &ConflictAction) -> Option<&'static str> {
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

/// Lowercase `EXPLAIN (SERIALIZE ...)` label shared by the text and JSON trees.
pub(crate) const fn serialize_label(mode: SerializeMode) -> &'static str {
  match mode {
    SerializeMode::Text => "text",
    SerializeMode::Binary => "binary",
  }
}

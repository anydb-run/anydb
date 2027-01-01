//! PostgreSQL `tsquerysend` / `tsqueryrecv` binary wire codec.

use core::str::from_utf8;

use anydb_spi_type::TsQueryRef;
use fts_kernel::TsQuery;

use super::fts::{POSITION_MAX, VarCursor, push_var_u64};
use crate::{
  buf::Reader,
  error::{ProtoError, Result},
};

const FTS_OP_LEXEME: u8 = 0x01;
const FTS_OP_PREFIX: u8 = 0x02;
const FTS_OP_WEIGHTED: u8 = 0x03;
const FTS_OP_AND: u8 = 0x04;
const FTS_OP_OR: u8 = 0x05;
const FTS_OP_NOT: u8 = 0x06;
const FTS_OP_PHRASE: u8 = 0x07;
const FTS_OP_PHRASE_RANGE: u8 = 0x08;

const PG_QI_VAL: u8 = 1;
const PG_QI_OPR: u8 = 2;
const PG_OP_NOT: u8 = 1;
const PG_OP_AND: u8 = 2;
const PG_OP_OR: u8 = 3;
const PG_OP_PHRASE: u8 = 4;

const MAX_QUERY_DEPTH: usize = 256;
const MAX_QUERY_NODE: usize = 2_048;

#[derive(Clone)]
enum FlatQNode {
  Val {
    text: String,
    prefix: bool,
    weight: u8,
  },
  Not(usize),
  Bin {
    op: u8,
    dist: u16,
    left: usize,
    right: usize,
  },
}

enum FtsParseFrame {
  Weighted(u8),
  Not,
  List {
    op: u8,
    remaining: usize,
    items: Vec<(usize, u16)>,
    pending_gap: u16,
  },
  PhraseRange {
    max_dist: u16,
    ordered: bool,
    left: Option<usize>,
  },
}

fn push_weighted_clone(nodes: &mut Vec<FlatQNode>, root: usize, mask: u8) -> Result<usize> {
  if mask == 0 {
    return Ok(root);
  }
  let base = nodes.len();
  let mut map: Vec<(usize, usize)> = Vec::new();
  let mut stack = vec![root];
  while let Some(src) = stack.pop() {
    if nodes.len() + map.len() >= MAX_QUERY_NODE {
      return Err(ProtoError::BadValue("tsquery"));
    }
    if map.iter().any(|(old, _)| *old == src) {
      continue;
    }
    let idx = base + map.len();
    map.push((src, idx));
    match &nodes[src] {
      FlatQNode::Val { .. } => {}
      FlatQNode::Not(child) => stack.push(*child),
      FlatQNode::Bin { left, right, .. } => {
        stack.push(*right);
        stack.push(*left);
      }
    }
  }
  let remap = |old: usize| -> usize {
    map
      .iter()
      .find(|(k, _)| *k == old)
      .map_or(old, |(_, new_idx)| *new_idx)
  };
  let mut built = Vec::with_capacity(map.len());
  for (src, _) in &map {
    let cloned = match &nodes[*src] {
      FlatQNode::Val {
        text,
        prefix,
        weight,
      } => FlatQNode::Val {
        text: text.clone(),
        prefix: *prefix,
        weight: if *weight == 0 { mask } else { *weight & mask },
      },
      FlatQNode::Not(child) => FlatQNode::Not(remap(*child)),
      FlatQNode::Bin {
        op,
        dist,
        left,
        right,
      } => FlatQNode::Bin {
        op: *op,
        dist: *dist,
        left: remap(*left),
        right: remap(*right),
      },
    };
    built.push(cloned);
  }
  nodes.extend(built);
  Ok(base)
}

fn build_phrase_range(
  nodes: &mut Vec<FlatQNode>,
  left: usize,
  right: usize,
  max_dist: u16,
  ordered: bool,
) -> Result<usize> {
  if max_dist == 0 {
    if !ordered {
      let idx = nodes.len();
      nodes.push(FlatQNode::Bin {
        op: PG_OP_AND,
        dist: 0,
        left,
        right,
      });
      return Ok(idx);
    }
    return Err(ProtoError::BadValue("tsquery"));
  }
  if max_dist > 16 {
    return Err(ProtoError::Unsupported("tsquery", "phrase range"));
  }
  let mut branches = Vec::new();
  for dist in 1..=max_dist {
    let fwd = nodes.len();
    nodes.push(FlatQNode::Bin {
      op: PG_OP_PHRASE,
      dist,
      left,
      right,
    });
    branches.push(fwd);
    if !ordered {
      let rev = nodes.len();
      nodes.push(FlatQNode::Bin {
        op: PG_OP_PHRASE,
        dist,
        left: right,
        right: left,
      });
      branches.push(rev);
    }
  }
  let mut acc = branches[0];
  for next in branches.into_iter().skip(1) {
    let idx = nodes.len();
    nodes.push(FlatQNode::Bin {
      op: PG_OP_OR,
      dist: 0,
      left: acc,
      right: next,
    });
    acc = idx;
  }
  Ok(acc)
}

fn fold_fts_node(
  mut cur: Option<usize>,
  frames: &mut Vec<FtsParseFrame>,
  reader: &mut VarCursor<'_>,
  nodes: &mut Vec<FlatQNode>,
) -> Result<Option<usize>> {
  while let Some(node_idx) = cur {
    let Some(frame) = frames.last_mut() else {
      return Ok(Some(node_idx));
    };
    match frame {
      FtsParseFrame::Weighted(mask) => {
        let mask = *mask;
        frames.pop();
        cur = Some(push_weighted_clone(nodes, node_idx, mask)?);
      }
      FtsParseFrame::Not => {
        frames.pop();
        let idx = nodes.len();
        nodes.push(FlatQNode::Not(node_idx));
        cur = Some(idx);
      }
      FtsParseFrame::List {
        op,
        remaining,
        items,
        pending_gap,
      } => {
        items.push((node_idx, *pending_gap));
        *remaining = remaining.saturating_sub(1);
        if *remaining > 0 {
          if *op == PG_OP_PHRASE {
            let gap = reader.var_u64("tsquery")?;
            *pending_gap = u16::try_from(gap).map_err(|_| ProtoError::BadValue("tsquery"))?;
          }
          return Ok(None);
        }
        let Some(FtsParseFrame::List { op, items, .. }) = frames.pop() else {
          return Err(ProtoError::BadValue("tsquery"));
        };
        let mut iter = items.into_iter();
        let Some((mut acc, _)) = iter.next() else {
          return Err(ProtoError::BadValue("tsquery"));
        };
        for (rhs, gap) in iter {
          let idx = nodes.len();
          nodes.push(FlatQNode::Bin {
            op,
            dist: if op == PG_OP_PHRASE { gap } else { 0 },
            left: acc,
            right: rhs,
          });
          acc = idx;
        }
        cur = Some(acc);
      }
      FtsParseFrame::PhraseRange { left, .. } => {
        if left.is_none() {
          *left = Some(node_idx);
          return Ok(None);
        }
        let Some(FtsParseFrame::PhraseRange {
          max_dist,
          ordered,
          left: Some(lhs),
        }) = frames.pop()
        else {
          return Err(ProtoError::BadValue("tsquery"));
        };
        cur = Some(build_phrase_range(nodes, lhs, node_idx, max_dist, ordered)?);
      }
    }
  }
  Ok(None)
}

/// Writes one `tsquery` in PostgreSQL `tsquerysend` binary wire format.
pub(crate) fn write_tsquery_binary(out: &mut Vec<u8>, tsq: TsQueryRef<'_>) -> Result<()> {
  let mut cur = VarCursor::new(tsq.as_bytes());
  let mut nodes: Vec<FlatQNode> = Vec::new();
  let mut frames: Vec<FtsParseFrame> = Vec::new();
  let root = loop {
    if frames.len() >= MAX_QUERY_DEPTH || nodes.len() >= MAX_QUERY_NODE {
      return Err(ProtoError::BadValue("tsquery"));
    }
    let op = cur.u8("tsquery")?;
    let leaf = match op {
      FTS_OP_LEXEME | FTS_OP_PREFIX => {
        let len = cur.var_usize("tsquery")?;
        let text = from_utf8(cur.take(len, "tsquery")?)?.to_owned();
        if text.is_empty() || text.as_bytes().contains(&0) {
          return Err(ProtoError::BadValue("tsquery"));
        }
        let idx = nodes.len();
        nodes.push(FlatQNode::Val {
          text,
          prefix: op == FTS_OP_PREFIX,
          weight: 0,
        });
        idx
      }
      FTS_OP_WEIGHTED => {
        let mask = cur.u8("tsquery")?;
        if mask & !0x0f != 0 {
          return Err(ProtoError::BadValue("tsquery"));
        }
        frames.push(FtsParseFrame::Weighted(mask));
        continue;
      }
      FTS_OP_NOT => {
        frames.push(FtsParseFrame::Not);
        continue;
      }
      FTS_OP_AND | FTS_OP_OR => {
        let cnt = cur.var_usize("tsquery")?;
        if cnt == 0 {
          if frames.is_empty() && cur.remaining() == 0 {
            out.extend_from_slice(&0_i32.to_be_bytes());
            return Ok(());
          }
          return Err(ProtoError::BadValue("tsquery"));
        }
        frames.push(FtsParseFrame::List {
          op: if op == FTS_OP_AND {
            PG_OP_AND
          } else {
            PG_OP_OR
          },
          remaining: cnt,
          items: Vec::with_capacity(cnt.min(64)),
          pending_gap: 0,
        });
        continue;
      }
      FTS_OP_PHRASE => {
        let cnt = cur.var_usize("tsquery")?;
        if cnt == 0 {
          return Err(ProtoError::BadValue("tsquery"));
        }
        let gap = cur.var_u64("tsquery")?;
        if gap != 0 {
          return Err(ProtoError::BadValue("tsquery"));
        }
        frames.push(FtsParseFrame::List {
          op: PG_OP_PHRASE,
          remaining: cnt,
          items: Vec::with_capacity(cnt.min(64)),
          pending_gap: 0,
        });
        continue;
      }
      FTS_OP_PHRASE_RANGE => {
        let flags = cur.u8("tsquery")?;
        let ordered = flags == 1;
        let max_dist =
          u16::try_from(cur.var_u64("tsquery")?).map_err(|_| ProtoError::BadValue("tsquery"))?;
        frames.push(FtsParseFrame::PhraseRange {
          max_dist,
          ordered,
          left: None,
        });
        continue;
      }
      _ => return Err(ProtoError::BadValue("tsquery")),
    };
    if let Some(root_idx) = fold_fts_node(Some(leaf), &mut frames, &mut cur, &mut nodes)? {
      if cur.remaining() != 0 {
        return Err(ProtoError::BadValue("tsquery"));
      }
      break root_idx;
    }
  };

  let mut body = Vec::new();
  let mut count = 0_i32;
  let mut stack = vec![root];
  while let Some(idx) = stack.pop() {
    count = count
      .checked_add(1)
      .ok_or(ProtoError::BadValue("tsquery"))?;
    match &nodes[idx] {
      FlatQNode::Val {
        text,
        prefix,
        weight,
      } => {
        body.push(PG_QI_VAL);
        body.push(*weight);
        body.push(u8::from(*prefix));
        body.extend_from_slice(text.as_bytes());
        body.push(0);
      }
      FlatQNode::Not(child) => {
        body.push(PG_QI_OPR);
        body.push(PG_OP_NOT);
        stack.push(*child);
      }
      FlatQNode::Bin {
        op,
        dist,
        left,
        right,
      } => {
        body.push(PG_QI_OPR);
        body.push(*op);
        if *op == PG_OP_PHRASE {
          body.extend_from_slice(&dist.to_be_bytes());
        }
        // PostgreSQL wire Polish notation stores right operand before left operand.
        stack.push(*left);
        stack.push(*right);
      }
    }
  }
  out.extend_from_slice(&count.to_be_bytes());
  out.extend_from_slice(&body);
  Ok(())
}

enum PgParseFrame {
  Not,
  Bin {
    op: u8,
    dist: u16,
    right: Option<usize>,
  },
}

fn fold_pg_node(
  mut cur: Option<usize>,
  frames: &mut Vec<PgParseFrame>,
  nodes: &mut Vec<FlatQNode>,
) -> Result<Option<usize>> {
  while let Some(idx) = cur {
    let Some(frame) = frames.last_mut() else {
      return Ok(Some(idx));
    };
    match frame {
      PgParseFrame::Not => {
        frames.pop();
        let next = nodes.len();
        nodes.push(FlatQNode::Not(idx));
        cur = Some(next);
      }
      PgParseFrame::Bin { right, .. } => {
        if right.is_none() {
          *right = Some(idx);
          return Ok(None);
        }
        let Some(PgParseFrame::Bin {
          op,
          dist,
          right: Some(rhs),
        }) = frames.pop()
        else {
          return Err(ProtoError::BadValue("tsquery"));
        };
        let next = nodes.len();
        nodes.push(FlatQNode::Bin {
          op,
          dist,
          left: idx,
          right: rhs,
        });
        cur = Some(next);
      }
    }
  }
  Ok(None)
}

/// Decodes PostgreSQL `tsqueryrecv` binary bytes into compact `fts_kernel` wire bytes.
pub(crate) fn decode_tsquery_binary(raw: &[u8], out: &mut Vec<u8>) -> Result<()> {
  let mut r = Reader::new(raw);
  let size = r.i32()?;
  let cnt = usize::try_from(size).map_err(|_| ProtoError::BadNumber("tsquery", i64::from(size)))?;
  out.clear();
  if cnt == 0 {
    r.finish()?;
    let encoded = TsQuery::parse("")
      .map_err(|_| ProtoError::BadValue("tsquery"))?
      .encode();
    out.extend_from_slice(&encoded);
    return Ok(());
  }
  if cnt > MAX_QUERY_NODE || cnt > r.remaining() / 2 {
    return Err(ProtoError::BadValue("tsquery"));
  }
  let mut nodes: Vec<FlatQNode> = Vec::with_capacity(cnt);
  let mut frames: Vec<PgParseFrame> = Vec::new();
  let mut root = None;
  for step in 0..cnt {
    if frames.len() >= MAX_QUERY_DEPTH {
      return Err(ProtoError::BadValue("tsquery"));
    }
    let kind = r.u8()?;
    let leaf = match kind {
      PG_QI_VAL => {
        let weight = r.u8()?;
        let prefix = r.u8()? != 0;
        let text = r.cstr()?.to_owned();
        if weight > 0x0f || text.is_empty() {
          return Err(ProtoError::BadValue("tsquery"));
        }
        let idx = nodes.len();
        nodes.push(FlatQNode::Val {
          text,
          prefix,
          weight,
        });
        idx
      }
      PG_QI_OPR => {
        let op = r.u8()?;
        match op {
          PG_OP_NOT => frames.push(PgParseFrame::Not),
          PG_OP_AND | PG_OP_OR => frames.push(PgParseFrame::Bin {
            op,
            dist: 0,
            right: None,
          }),
          PG_OP_PHRASE => {
            let dist = r.u16()?;
            if dist > POSITION_MAX {
              return Err(ProtoError::BadValue("tsquery"));
            }
            frames.push(PgParseFrame::Bin {
              op,
              dist,
              right: None,
            });
          }
          _ => return Err(ProtoError::BadValue("tsquery")),
        }
        continue;
      }
      _ => return Err(ProtoError::BadValue("tsquery")),
    };
    if let Some(root_idx) = fold_pg_node(Some(leaf), &mut frames, &mut nodes)? {
      if step + 1 != cnt {
        return Err(ProtoError::BadValue("tsquery"));
      }
      root = Some(root_idx);
      break;
    }
  }
  r.finish()?;
  let Some(root_idx) = root else {
    return Err(ProtoError::BadValue("tsquery"));
  };

  enum EmitStep {
    Node(usize),
    Gap(u16),
  }
  let mut stack = vec![EmitStep::Node(root_idx)];
  while let Some(step) = stack.pop() {
    let idx = match step {
      EmitStep::Gap(gap) => {
        push_var_u64(out, u64::from(gap));
        continue;
      }
      EmitStep::Node(idx) => idx,
    };
    match &nodes[idx] {
      FlatQNode::Val {
        text,
        prefix,
        weight,
      } => {
        if *weight != 0 {
          out.push(FTS_OP_WEIGHTED);
          out.push(*weight);
        }
        out.push(if *prefix {
          FTS_OP_PREFIX
        } else {
          FTS_OP_LEXEME
        });
        push_var_u64(out, text.len() as u64);
        out.extend_from_slice(text.as_bytes());
      }
      FlatQNode::Not(child) => {
        out.push(FTS_OP_NOT);
        stack.push(EmitStep::Node(*child));
      }
      FlatQNode::Bin {
        op: PG_OP_AND | PG_OP_OR,
        left,
        right,
        ..
      } => {
        let is_and = matches!(nodes[idx], FlatQNode::Bin { op: PG_OP_AND, .. });
        out.push(if is_and { FTS_OP_AND } else { FTS_OP_OR });
        push_var_u64(out, 2);
        stack.push(EmitStep::Node(*right));
        stack.push(EmitStep::Node(*left));
      }
      FlatQNode::Bin {
        op: PG_OP_PHRASE,
        dist,
        left,
        right,
      } => {
        out.push(FTS_OP_PHRASE);
        push_var_u64(out, 2);
        push_var_u64(out, 0);
        stack.push(EmitStep::Node(*right));
        stack.push(EmitStep::Gap(*dist));
        stack.push(EmitStep::Node(*left));
      }
      FlatQNode::Bin { .. } => return Err(ProtoError::BadValue("tsquery")),
    }
  }
  Ok(())
}

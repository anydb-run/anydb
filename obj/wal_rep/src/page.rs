//! Ordered catalog scans over versioned quorum slots and immutable payload batches.

use std::{collections::BTreeMap, ops::ControlFlow, slice};

use anydb_spi_obj::{
  ListCursor, ListPageReq, ObjData, ObjErr, ObjKey, ObjResult, ObjStore, PageBudget, ReadPage,
  ReadPageReq,
};
use hio_exec::yield_now;

use crate::{
  quorum::{RaceBudgetOutcome, race_slice, race_slice_budget},
  record::{
    RecordKind, SlotState, StateEntry, blob_key, merge_committed_vote, meta_prefix, strip_meta_key,
  },
  replica::{CommittedRepair, RepairOutcome, WalRepStore},
};

struct SlotPage {
  replica: usize,
  slot_li: Vec<(ObjKey, SlotState, Option<[u8; 16]>)>,
  next: Option<ListCursor>,
}

async fn slot_page(
  replica: usize,
  store: &impl ObjStore,
  scan: &ListPageReq,
) -> ObjResult<SlotPage> {
  let page = store.read_page(ReadPageReq::Scan(scan)).await?;
  let mut prev = scan.start_after.as_ref().map(ListCursor::as_str);
  let mut slot_li = Vec::with_capacity(page.item_li.len());
  for row in &page.item_li {
    let raw = row.meta.key.as_str();
    if !raw.starts_with(scan.prefix.as_ref()) || prev.is_some_and(|p| raw <= p) {
      return Err(ObjErr::Protocol("invalid replica page order".into()));
    }
    prev = Some(raw);
    let key = ObjKey::parse(strip_meta_key(raw).ok_or(ObjErr::InvalidKey)?)?;
    let decoded = SlotState::decode_with_digests(&row.data)?;
    slot_li.push((key, decoded.state, decoded.committed_digest));
  }
  if let Some(next) = &page.next_cursor
    && (slot_li.is_empty() || prev != Some(next.as_str()))
  {
    return Err(ObjErr::Protocol("invalid replica page cursor".into()));
  }
  Ok(SlotPage {
    replica,
    slot_li,
    next: page.next_cursor,
  })
}

#[derive(Default)]
struct Vote {
  best: Option<StateEntry>,
  best_digest: Option<[u8; 16]>,
  best_data: Option<Vec<u8>>,
  holder_li: Vec<usize>,
  prepared: Option<StateEntry>,
}

impl Vote {
  fn add(
    &mut self,
    replica: usize,
    slot: SlotState,
    committed_digest: Option<[u8; 16]>,
  ) -> ObjResult<()> {
    if let Some(prep) = slot.prepared
      && self.prepared.is_none_or(|p| prep.ver > p.ver)
    {
      self.prepared = Some(prep);
    }
    let Some(entry) = slot.committed else {
      return Ok(());
    };
    merge_committed_vote(
      &mut self.best,
      &mut self.best_data,
      &mut self.holder_li,
      replica,
      entry,
      slot.committed_data,
    )?;
    if self.best == Some(entry) && (self.best_digest.is_none() || committed_digest.is_some()) {
      self.best_digest = committed_digest;
    }
    Ok(())
  }

  fn unresolved(&self) -> bool {
    self
      .prepared
      .is_some_and(|p| self.best.is_none_or(|best| p.ver > best.ver))
  }
}

struct Pending {
  key: ObjKey,
  entry: StateEntry,
  digest: Option<[u8; 16]>,
  holder_li: Vec<usize>,
  data: Option<Vec<u8>>,
  is_inline: bool,
}

// Each response is a subset in request order. A missing or damaged blob on one
// peer does not invalidate a verified copy of the same version on another peer.
async fn read_payload<B: ObjStore + Clone>(
  wal: &WalRepStore<B>,
  online: &[(usize, B)],
  keys: &[ObjKey],
  external_idx: &[usize],
  pending: &mut [Pending],
) -> ObjResult<()> {
  if keys.is_empty() {
    return Ok(());
  }
  let budget = wal.resolve_budget();
  let primary = online.iter().find(|(idx, _)| {
    external_idx
      .iter()
      .all(|&pi| pending[pi].holder_li.contains(idx))
  });
  let mut remaining = keys.len();
  let mut accept = |wal: &WalRepStore<B>, rep_idx: usize, res: ObjResult<ReadPage>| {
    wal.record_replica_outcome(rep_idx, &res);
    if let Ok(page) = res
      && page.next_cursor.is_none()
    {
      let mut pos = 0;
      for row in page.item_li {
        while pos < keys.len() && keys[pos] != row.meta.key {
          pos += 1;
        }
        let Some(&pend_idx) = external_idx.get(pos) else {
          break;
        };
        let Some(target) = pending.get_mut(pend_idx) else {
          break;
        };
        if target.data.is_none()
          && row.data.len() as u64 == target.entry.size_byte
          && target.entry.checksum.verify(&row.data).is_ok()
        {
          target.data = Some(row.data);
          remaining -= 1;
        }
        pos += 1;
      }
    }
    if remaining == 0 {
      ControlFlow::Break(())
    } else {
      ControlFlow::Continue(())
    }
  };

  // A healthy page needs one payload batch. Only race other replicas on a slow,
  // incomplete or corrupt reply, or when no one replica owns the entire page.
  if let Some(first) = primary {
    let outcome = race_slice_budget(
      slice::from_ref(first),
      budget,
      |_, (_, store)| store.read_page(ReadPageReq::KeyList(keys)),
      |_, res| accept(wal, first.0, res),
    )
    .await;
    if matches!(outcome, RaceBudgetOutcome::Done(())) {
      return Ok(());
    }
    if matches!(outcome, RaceBudgetOutcome::TimedOut) {
      wal.record_replica_timeout(first.0);
    }
  }
  let done = race_slice(
    online,
    |_, (_, store)| store.read_page(ReadPageReq::KeyList(keys)),
    |idx, res| accept(wal, online[idx].0, res),
  )
  .await;
  done.ok_or(ObjErr::QuorumUnavailable(
    "catalog batch payload unavailable",
  ))
}

impl<B: ObjStore + Clone> WalRepStore<B> {
  async fn slot_quorum(
    &self,
    online: &[(usize, B)],
    scan: &ListPageReq,
  ) -> ObjResult<Vec<SlotPage>> {
    let quorum = self.quorum();
    let mut page_li = Vec::with_capacity(quorum);
    let mut remaining = online.len();
    let ok = race_slice(
      online,
      |_, (idx, store)| slot_page(*idx, store, scan),
      |slice_idx, result| {
        remaining -= 1;
        self.record_replica_outcome(online[slice_idx].0, &result);
        if let Ok(page) = result {
          page_li.push(page);
        }
        if page_li.len() == quorum || page_li.len() + remaining < quorum {
          ControlFlow::Break(page_li.len() == quorum)
        } else {
          ControlFlow::Continue(())
        }
      },
    )
    .await;
    if ok != Some(true) {
      return Err(ObjErr::QuorumUnavailable("catalog page quorum unavailable"));
    }

    // A returning peer can be an entire page behind. Prefer another page
    // over repairing every key that already has a committed majority.
    let diverged = page_li
      .windows(2)
      .any(|pair| pair[0].slot_li != pair[1].slot_li);
    let prepared = page_li.iter().any(|page| {
      page
        .slot_li
        .iter()
        .any(|(_, slot, _)| slot.prepared.is_some())
    });
    if page_li.len() < online.len() && (diverged || prepared) {
      let extra: Vec<_> = online
        .iter()
        .filter(|(idx, _)| !page_li.iter().any(|p| p.replica == *idx))
        .collect();
      let mut completed = vec![false; extra.len()];
      let budget_outcome = race_slice_budget(
        &extra,
        self.resolve_budget(),
        |_, (idx, store)| slot_page(*idx, store, scan),
        |slice_idx, result| {
          completed[slice_idx] = true;
          self.record_replica_outcome(extra[slice_idx].0, &result);
          if let Ok(page) = result {
            page_li.push(page);
          }
          ControlFlow::<()>::Continue(())
        },
      )
      .await;
      if matches!(budget_outcome, RaceBudgetOutcome::TimedOut) {
        for (i, entry) in extra.iter().enumerate() {
          if !completed[i] {
            self.record_replica_timeout(entry.0);
          }
        }
      }
    }
    Ok(page_li)
  }

  pub(crate) async fn read_catalog_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    let ReadPageReq::Scan(query) = req else {
      return Err(ObjErr::InvalidArg(
        "version batches require physical storage".into(),
      ));
    };
    let limit = req.limit()?;
    let mut out = ReadPage::default();
    if limit == 0 {
      return Ok(out);
    }
    let (quorum, mut online) = self.snapshot_online();
    if online.len() < quorum {
      return Err(ObjErr::QuorumUnavailable("catalog quorum unreachable"));
    }
    let mut online_dirty = false;
    let mut scan = ListPageReq {
      prefix: meta_prefix(&query.prefix).into(),
      start_after: query
        .start_after
        .as_ref()
        .map(|c| ListCursor::new(meta_prefix(c.as_str()))),
      limit: limit.max(16),
    };
    let mut budget = PageBudget::default();
    let mut pending = Vec::with_capacity(limit);
    let mut keys = Vec::with_capacity(limit);
    let mut external_idx = Vec::with_capacity(limit);
    let more = 'scan: loop {
      let page_li = self.slot_quorum(&online, &scan).await?;
      let all_replicas = page_li.len() == self.replica_cnt();
      // A peer's short physical page cannot prove absence beyond its last key.
      let upper = page_li
        .iter()
        .filter_map(|p| p.next.as_ref())
        .min()
        .cloned();
      let bound = upper.as_ref().and_then(|c| strip_meta_key(c.as_str()));
      let mut votes = BTreeMap::<ObjKey, Vote>::new();
      for page in page_li {
        for (key, slot, committed_digest) in page.slot_li {
          if bound.is_some_and(|end| key.as_str() > end) {
            break;
          }
          votes
            .entry(key)
            .or_default()
            .add(page.replica, slot, committed_digest)?;
        }
      }
      for (key, vote) in votes {
        let (mut entry, mut best_digest, mut inline_data, mut holder_li) =
          if !all_replicas && vote.unresolved() {
            let disc = self.discover_quorum(&key).await?;
            online_dirty = true;
            let Some(entry) = disc.best_committed else {
              continue;
            };
            (
              entry,
              disc.best_committed_digest,
              disc.best_committed_data,
              disc.committed_holders,
            )
          } else {
            let Some(entry) = vote.best else { continue };
            (entry, vote.best_digest, vote.best_data, vote.holder_li)
          };
        if entry.kind == RecordKind::Tombstone
          && holder_li.len() < quorum
          && matches!(
            self
              .repair_committed(
                &key,
                CommittedRepair {
                  entry,
                  committed_digest: None,
                  holders: &holder_li,
                  payload: None,
                  is_inline: false,
                },
              )
              .await?,
            RepairOutcome::Superseded(_)
          )
        {
          // A concurrent write superseded this tombstone; re-discover once so the scan
          // reflects the newer committed live or tombstone state without failing.
          let disc = self.discover_quorum(&key).await?;
          online_dirty = true;
          let Some(cur) = disc.best_committed else {
            continue;
          };
          entry = cur;
          best_digest = disc.best_committed_digest;
          inline_data = disc.best_committed_data;
          holder_li = disc.committed_holders;
          if entry.kind == RecordKind::Tombstone && holder_li.len() < quorum {
            match self
              .repair_committed(
                &key,
                CommittedRepair {
                  entry,
                  committed_digest: None,
                  holders: &holder_li,
                  payload: None,
                  is_inline: false,
                },
              )
              .await?
            {
              RepairOutcome::Confirmed | RepairOutcome::Superseded(_) => {}
            }
          }
        }
        // A recovered cooled replica may hold the only copy of the payload.
        if holder_li
          .iter()
          .any(|idx| !online.iter().any(|(online_idx, _)| online_idx == idx))
        {
          online_dirty = true;
        }
        if entry.kind == RecordKind::Tombstone {
          continue;
        }
        if pending.len() == limit {
          break 'scan true;
        }
        if let Some(bytes) = inline_data {
          if !budget.reserve(&key, entry.size_byte)? {
            break 'scan true;
          }
          pending.push(Pending {
            key,
            entry,
            digest: best_digest,
            holder_li,
            data: Some(bytes),
            is_inline: true,
          });
        } else {
          let blob = blob_key(&key, entry.ver)?;
          if !budget.reserve(&blob, entry.size_byte)? {
            break 'scan true;
          }
          keys.push(blob);
          external_idx.push(pending.len());
          pending.push(Pending {
            key,
            entry,
            digest: best_digest,
            holder_li,
            data: None,
            is_inline: false,
          });
        }
      }
      let Some(cursor) = upper else { break false };
      if pending.len() == limit {
        break true;
      }
      scan.start_after = Some(cursor);
      yield_now().await;
    };

    if online_dirty {
      let (_, refreshed) = self.snapshot_online();
      if refreshed.len() >= quorum {
        online = refreshed;
      }
    }
    read_payload(self, &online, &keys, &external_idx, &mut pending).await?;
    for row in pending {
      let data = row
        .data
        .ok_or(ObjErr::QuorumUnavailable("missing catalog payload"))?;
      if row.holder_li.len() < quorum {
        // If a concurrent write superseded `row.entry`, keep the already-verified payload
        // from this scan's linearization point without overwriting the newer slot.
        match self
          .repair_committed(
            &row.key,
            CommittedRepair {
              entry: row.entry,
              committed_digest: row.digest,
              holders: &row.holder_li,
              payload: Some(&data),
              is_inline: row.is_inline,
            },
          )
          .await?
        {
          RepairOutcome::Confirmed | RepairOutcome::Superseded(_) => {}
        }
      }
      out.item_li.push(ObjData {
        meta: row.entry.into_meta(row.key),
        data,
      });
    }
    if more {
      out.next_cursor = out
        .item_li
        .last()
        .map(|o| ListCursor::new(o.meta.key.as_str()));
    }
    Ok(out)
  }
}

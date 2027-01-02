//! Cursor-paginated listing and bounded-window streaming over [`WalRepStore`].

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeSet, VecDeque},
  future::{Future, poll_fn},
  ops::ControlFlow,
  pin::{Pin, pin},
  rc::Rc,
  task::{Poll, Waker},
};

use anydb_spi_obj::{
  Checksum, ChecksumHasher, CodecKind, ListCursor, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE,
  ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond, PutMatch, ReadPage,
  ReadPageReq, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use ihash::{HashMap, HashMapExt, hash64};

use crate::{
  ops::MAX_SUPERSEDED_BLOB_RETRY,
  pin_inline_slots,
  quorum::{INLINE_QUORUM_SLOTS, pick_higher_stale, race_slice},
  record::{
    INLINE_META_MAX, RecordKind, SlotState, StateEntry, blob_key, meta_key, meta_prefix,
    strip_meta_key,
  },
  replica::{PayloadWrite, WalRepStore, next_write_ver},
};

struct StreamPipe {
  base_idx: usize,
  chunks: VecDeque<Vec<u8>>,
  cursors: Vec<usize>,
  done: Vec<bool>,
  dropped: Vec<bool>,
  wakers: Vec<Option<Waker>>,
  eof: bool,
  max_inflight: usize,
  quorum: usize,
}

impl StreamPipe {
  fn new(n: usize, max_inflight: usize, quorum: usize) -> Self {
    Self {
      base_idx: 0,
      chunks: VecDeque::new(),
      cursors: vec![0; n],
      done: vec![false; n],
      dropped: vec![false; n],
      wakers: vec![None; n],
      eof: false,
      max_inflight,
      quorum,
    }
  }

  fn wake_all(&mut self) {
    for w in &mut self.wakers {
      if let Some(waker) = w.take() {
        waker.wake();
      }
    }
  }

  fn try_evict(&mut self) -> bool {
    let mut evicted = false;
    while !self.chunks.is_empty() {
      let advanced = self
        .cursors
        .iter()
        .enumerate()
        .filter(|(i, c)| !self.dropped[*i] && (self.done[*i] || **c > self.base_idx))
        .count();
      if advanced < self.quorum {
        break;
      }
      // Evict chunks once a quorum has consumed them; slow laggards are shed so
      // buffer occupancy stays strictly <= max_inflight.
      let all_active_past = self
        .cursors
        .iter()
        .enumerate()
        .all(|(i, c)| self.dropped[i] || self.done[i] || *c > self.base_idx);
      if !all_active_past && self.chunks.len() < self.max_inflight {
        break;
      }
      for i in 0..self.cursors.len() {
        if !self.dropped[i] && !self.done[i] && self.cursors[i] == self.base_idx {
          self.dropped[i] = true;
          if let Some(w) = self.wakers[i].take() {
            w.wake();
          }
        }
      }
      let _ = self.chunks.pop_front();
      self.base_idx += 1;
      evicted = true;
    }
    evicted
  }

  fn needs_pull(&self) -> bool {
    if self.eof || self.chunks.len() >= self.max_inflight {
      return false;
    }
    let tail = self.base_idx + self.chunks.len();
    self
      .cursors
      .iter()
      .enumerate()
      .any(|(i, c)| !self.dropped[i] && !self.done[i] && *c >= tail)
  }

  fn alive_or_done_cnt(&self) -> usize {
    self.dropped.iter().filter(|d| !**d).count()
  }
}

fn pipe_next_chunk(
  pipe: Rc<RefCell<StreamPipe>>,
  idx: usize,
) -> impl Future<Output = ObjResult<Option<Vec<u8>>>> {
  poll_fn(move |cx| {
    let mut p = pipe.borrow_mut();
    if p.dropped[idx] {
      return Poll::Ready(Err(ObjErr::Backend(
        "replica lagged behind stream quorum".into(),
      )));
    }
    let want = p.cursors[idx];
    if want < p.base_idx {
      p.dropped[idx] = true;
      return Poll::Ready(Err(ObjErr::Backend(
        "replica fell behind stream window".into(),
      )));
    }
    let rel = want - p.base_idx;
    if rel < p.chunks.len() {
      // Fanout requires <= N - 1 clones per chunk; the last active reader takes owned Vec.
      let is_last_head_reader = rel == 0
        && p
          .cursors
          .iter()
          .enumerate()
          .all(|(i, c)| i == idx || p.dropped[i] || p.done[i] || *c > p.base_idx);
      let chunk = if is_last_head_reader && let Some(owned) = p.chunks.pop_front() {
        p.base_idx += 1;
        owned
      } else {
        p.chunks[rel].clone()
      };
      p.cursors[idx] = want + 1;
      let _ = p.try_evict();
      return Poll::Ready(Ok(Some(chunk)));
    }
    if p.eof {
      return Poll::Ready(Ok(None));
    }
    p.wakers[idx] = Some(cx.waker().clone());
    Poll::Pending
  })
}

fn verify_replica_meta(meta: &ObjMeta, final_checksum: Checksum, total_bytes: u64) -> bool {
  meta.checksum.verify_match(final_checksum).is_ok() && meta.size_byte == total_bytes
}

fn replica_put_cond(cond: &PutCond) -> PutCond {
  PutCond {
    fence: cond.fence.clone(),
    match_cond: PutMatch::IfAbsent,
    codec: CodecKind::Raw,
    high_entropy_hint: cond.high_entropy_hint,
    stream_class: cond.stream_class,
  }
}

impl<B: ObjStore + Clone> WalRepStore<B> {
  pub(crate) async fn list_page_impl(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    let (quorum, online) = self.snapshot_online();
    if online.len() < quorum {
      return Err(ObjErr::QuorumUnavailable("wal quorum unreachable"));
    }
    let pfx = meta_prefix(&req.prefix);
    let mut phys_cursor = req
      .start_after
      .as_ref()
      .map(|c| ListCursor::new(meta_prefix(c.as_str())));

    let mut item_li = Vec::with_capacity(req.limit.min(256));
    let mut truncated = false;

    loop {
      let batch_limit = if req.limit == 0 {
        0
      } else {
        req
          .limit
          .saturating_sub(item_li.len())
          .saturating_add(1)
          .max(16)
      };
      let sub_req = ListPageReq {
        prefix: pfx.as_str().into(),
        start_after: phys_cursor.clone(),
        limit: batch_limit,
      };
      let total = online.len();
      let mut done = 0_usize;
      let mut pages: Vec<(usize, B, ListPage)> = Vec::with_capacity(quorum);
      let ok = race_slice(
        &online,
        |idx, (_, store)| {
          let sub_req = &sub_req;
          async move { (idx, store.clone(), store.list_page(sub_req).await) }
        },
        |_, (idx, store, r)| {
          done += 1;
          self.record_replica_outcome(online[idx].0, &r);
          if let Ok(page) = r {
            pages.push((idx, store, page));
            if pages.len() >= quorum {
              return ControlFlow::Break(true);
            }
          }
          if pages.len() + (total - done) < quorum {
            return ControlFlow::Break(false);
          }
          ControlFlow::Continue(())
        },
      )
      .await;

      if ok != Some(true) {
        return Err(ObjErr::QuorumUnavailable("wal quorum list_page failed"));
      }
      if req.limit == 0 {
        return Ok(ListPage {
          item_li: Vec::new(),
          next_cursor: None,
          truncated: false,
        });
      }

      type AgreedSlot = Option<(u64, Checksum, usize)>;
      let mut keys = BTreeSet::new();
      let mut agreed: HashMap<String, AgreedSlot> = HashMap::new();
      let mut seen_cnt: HashMap<String, usize> = HashMap::new();
      let mut any_more = false;
      let mut min_next: Option<String> = None;
      for (page_pos, (_, _, page)) in pages.iter().enumerate() {
        for m in &page.item_li {
          if let Some(logical) = strip_meta_key(m.key.as_str()) {
            keys.insert(logical.to_owned());
            *seen_cnt.entry(logical.to_owned()).or_insert(0) += 1;
            match agreed.get_mut(logical) {
              None => {
                agreed.insert(
                  logical.to_owned(),
                  Some((m.size_byte, m.checksum, page_pos)),
                );
              }
              Some(slot @ Some(_)) => {
                if let Some((exp_sz, exp_crc, _)) = slot
                  && (*exp_sz != m.size_byte || *exp_crc != m.checksum)
                {
                  *slot = None;
                }
              }
              Some(None) => {}
            }
          }
        }
        if page.truncated {
          any_more = true;
          if let Some(c) = &page.next_cursor {
            let s = c.as_str().to_owned();
            if min_next.as_ref().is_none_or(|cur| s < *cur) {
              min_next = Some(s);
            }
          }
        }
      }

      let mut candidate_keys = Vec::new();
      let mut fast_meta: Vec<Option<Option<ObjMeta>>> = Vec::new();
      let mut store_chunks: Vec<(usize, Vec<usize>, Vec<ObjKey>)> = Vec::new();
      let (mut cur_store, mut cur_idx, mut cur_keys, mut cur_kb, mut cur_db) =
        (None, Vec::new(), Vec::new(), 0_usize, 0_usize);
      for raw in keys {
        if let Some(ref upper) = min_next
          && meta_prefix(&raw).as_str() > upper.as_str()
        {
          continue;
        }
        let key = ObjKey::parse(&raw)?;
        let pos = candidate_keys.len();
        candidate_keys.push(key);
        fast_meta.push(None);
        if let (Some(&cnt), Some(Some((exp_sz, _, store_pos)))) =
          (seen_cnt.get(&raw), agreed.get(&raw))
          && cnt == pages.len()
        {
          let mkey = meta_key(&candidate_keys[pos])?;
          let klen = mkey.as_str().len();
          let dlen = usize::try_from(*exp_sz)
            .unwrap_or(MAX_SMALL_OBJ_BYTE)
            .min(INLINE_META_MAX + 256);
          if !cur_keys.is_empty()
            && (cur_store != Some(*store_pos)
              || cur_keys.len() >= ReadPageReq::MAX_ITEM
              || cur_kb.saturating_add(klen) > 256 * 1024
              || cur_db.saturating_add(dlen) > MAX_SMALL_OBJ_BYTE)
          {
            let sp = cur_store.unwrap_or(0);
            store_chunks.push((
              sp,
              core::mem::take(&mut cur_idx),
              core::mem::take(&mut cur_keys),
            ));
            (cur_kb, cur_db) = (0, 0);
          }
          cur_store = Some(*store_pos);
          cur_kb = cur_kb.saturating_add(klen);
          cur_db = cur_db.saturating_add(dlen);
          cur_idx.push(pos);
          cur_keys.push(mkey);
        }
      }
      if !cur_keys.is_empty() {
        store_chunks.push((cur_store.unwrap_or(0), cur_idx, cur_keys));
      }

      if !store_chunks.is_empty() {
        let mut chunk_res: Vec<Option<ReadPage>> = vec![None; store_chunks.len()];
        let _ = race_slice(
          &store_chunks,
          |cidx, (store_pos, _, mkeys)| {
            let store = &pages[*store_pos].1;
            async move { (cidx, store.read_page(ReadPageReq::KeyList(mkeys)).await) }
          },
          |_, (cidx, res)| {
            if let Ok(read_page) = res {
              chunk_res[cidx] = Some(read_page);
            }
            ControlFlow::<()>::Continue(())
          },
        )
        .await;
        for ((_, item_pos_li, mkeys), read_opt) in store_chunks.into_iter().zip(chunk_res) {
          let Some(read_page) = read_opt else { continue };
          let mut k = 0_usize;
          for row in read_page.item_li {
            while k < mkeys.len() && mkeys[k] != row.meta.key {
              k += 1;
            }
            if k >= mkeys.len() {
              break;
            }
            let pos = item_pos_li[k];
            k += 1;
            fast_meta[pos] = match SlotState::decode(&row.data) {
              Ok(s) if s.prepared.is_none() => s.committed.map(|e| {
                (e.kind == RecordKind::Live).then(|| e.into_meta(candidate_keys[pos].clone()))
              }),
              _ => None,
            };
          }
        }
      }

      for (key, fast) in candidate_keys.into_iter().zip(fast_meta) {
        let resolved = match fast {
          Some(v) => v,
          None => self.resolve_live_meta(&key).await?,
        };
        if let Some(meta) = resolved {
          if item_li.len() >= req.limit {
            truncated = true;
            break;
          }
          item_li.push(meta);
        }
      }
      if truncated || !any_more {
        break;
      }
      let Some(next_phys) = min_next else {
        break;
      };
      phys_cursor = Some(ListCursor::new(next_phys));
    }

    let next_cursor = truncated
      .then(|| item_li.last().map(|m| ListCursor::new(m.key.as_str())))
      .flatten();
    Ok(ListPage {
      item_li,
      next_cursor,
      truncated,
    })
  }
}

impl<B: ObjStore + ObjStreamStore + Clone> ObjStreamStore for WalRepStore<B> {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    let (writer_id, _, gate) = self.snapshot_cfg();
    let gate_key = Rc::<str>::from(init.key.as_str());
    gate
      .with_lock(gate_key, async {
        let disc = self.discover_quorum(&init.key).await?;
        self.check_put_precond(&init.key, &init.cond, &disc).await?;

        let (quorum, online) = self.snapshot_online();
        if online.len() < quorum {
          return Err(ObjErr::QuorumUnavailable("wal quorum unreachable"));
        }

        let ver = next_write_ver(&init.cond, &disc, writer_id);
        let bkey = blob_key(&init.key, ver)?;
        let r_cond = replica_put_cond(&init.cond);
        let pipe = Rc::new(RefCell::new(StreamPipe::new(
          online.len(),
          init.max_inflight,
          quorum,
        )));

        pin_inline_slots!(inline_futs);
        let total_replicas = online.len();
        let mut overflow_futs: Vec<Pin<Box<Option<_>>>> =
          Vec::with_capacity(total_replicas.saturating_sub(INLINE_QUORUM_SLOTS));
        for (i, (_, store)) in online.iter().enumerate() {
          let r_init = StreamPutInit {
            key: bkey.clone(),
            cond: r_cond.clone(),
            chunk_byte: init.chunk_byte,
            max_inflight: init.max_inflight,
            checksum_alg: init.checksum_alg,
          };
          let p = Rc::clone(&pipe);
          let fut = async move {
            store
              .put_stream(r_init, move || pipe_next_chunk(Rc::clone(&p), i))
              .await
          };
          if i < INLINE_QUORUM_SLOTS {
            inline_futs[i].as_mut().set(Some(fut));
          } else {
            overflow_futs.push(Box::pin(Some(fut)));
          }
        }

        let mut hasher = ChecksumHasher::new(init.checksum_alg);
        let mut total_bytes = 0_u64;
        let mut etag_acc = ver.seq;
        let mut pull_fut = pin!(None::<Fut>);
        let mut verified: Vec<(usize, B)> = Vec::with_capacity(quorum);
        let mut final_checksum_opt: Option<Checksum> = None;
        let mut bad_checksum_seen = false;
        let mut stale_err: Option<ObjErr> = None;

        let stream_res: ObjResult<()> = poll_fn(|cx| {
          loop {
            let mut progress = false;
            for i in 0..total_replicas {
              let is_dropped = pipe.borrow().dropped[i];
              if is_dropped {
                if i < INLINE_QUORUM_SLOTS {
                  if inline_futs[i].is_some() {
                    inline_futs[i].as_mut().set(None);
                    progress = true;
                  }
                } else {
                  let ov = i - INLINE_QUORUM_SLOTS;
                  if overflow_futs[ov].is_some() {
                    overflow_futs[ov].as_mut().set(None);
                    progress = true;
                  }
                }
                continue;
              }

              let ready = if i < INLINE_QUORUM_SLOTS {
                match inline_futs[i].as_mut().as_pin_mut() {
                  Some(fut) => match fut.poll(cx) {
                    Poll::Ready(res) => {
                      inline_futs[i].as_mut().set(None);
                      Some(res)
                    }
                    Poll::Pending => None,
                  },
                  None => None,
                }
              } else {
                let ov = i - INLINE_QUORUM_SLOTS;
                match overflow_futs[ov].as_mut().as_pin_mut() {
                  Some(fut) => match fut.poll(cx) {
                    Poll::Ready(res) => {
                      overflow_futs[ov].as_mut().set(None);
                      Some(res)
                    }
                    Poll::Pending => None,
                  },
                  None => None,
                }
              };

              if let Some(res) = ready {
                progress = true;
                match res {
                  Ok(meta) => {
                    if let Some(final_checksum) = final_checksum_opt {
                      if verify_replica_meta(&meta, final_checksum, total_bytes) {
                        let mut p = pipe.borrow_mut();
                        p.done[i] = true;
                        let _ = p.try_evict();
                        verified.push((online[i].0, online[i].1.clone()));
                      } else {
                        let mut p = pipe.borrow_mut();
                        p.dropped[i] = true;
                        let _ = p.try_evict();
                        bad_checksum_seen = true;
                      }
                    } else {
                      let mut p = pipe.borrow_mut();
                      p.dropped[i] = true;
                      let _ = p.try_evict();
                    }
                  }
                  Err(err @ ObjErr::StaleEpoch { .. }) => {
                    let mut p = pipe.borrow_mut();
                    p.dropped[i] = true;
                    let _ = p.try_evict();
                    stale_err = pick_higher_stale(stale_err.take(), err);
                  }
                  Err(_) => {
                    let mut p = pipe.borrow_mut();
                    p.dropped[i] = true;
                    let _ = p.try_evict();
                  }
                }
              }
            }

            if verified.len() >= quorum && pipe.borrow().eof {
              return Poll::Ready(Ok(()));
            }
            if pipe.borrow().alive_or_done_cnt() < quorum {
              return Poll::Ready(Err(stale_err.take().unwrap_or_else(|| {
                if bad_checksum_seen {
                  ObjErr::Backend("wal quorum put_stream checksum verification failed".into())
                } else {
                  ObjErr::QuorumUnavailable("wal quorum put_stream failed")
                }
              })));
            }

            if pull_fut.is_none() && pipe.borrow().needs_pull() {
              pull_fut.as_mut().set(Some(next_chunk()));
            }
            if let Some(pf) = pull_fut.as_mut().as_pin_mut()
              && let Poll::Ready(res) = pf.poll(cx)
            {
              pull_fut.as_mut().set(None);
              progress = true;
              match res {
                Ok(Some(chunk)) => {
                  if chunk.len() > init.chunk_byte {
                    return Poll::Ready(Err(ObjErr::InvalidArg(
                      format!(
                        "chunk len {} exceeds chunk_byte {}",
                        chunk.len(),
                        init.chunk_byte
                      )
                      .into(),
                    )));
                  }
                  hasher.update(&chunk);
                  total_bytes += chunk.len() as u64;
                  etag_acc = etag_acc.rotate_left(7) ^ hash64(&chunk);
                  let mut p = pipe.borrow_mut();
                  p.chunks.push_back(chunk);
                  p.wake_all();
                }
                Ok(None) => {
                  final_checksum_opt = Some(hasher.clone().finalize());
                  let mut p = pipe.borrow_mut();
                  p.eof = true;
                  p.wake_all();
                  if verified.len() >= quorum {
                    return Poll::Ready(Ok(()));
                  }
                  if p.alive_or_done_cnt() < quorum {
                    return Poll::Ready(Err(stale_err.take().unwrap_or_else(|| {
                      if bad_checksum_seen {
                        ObjErr::Backend("wal quorum put_stream checksum verification failed".into())
                      } else {
                        ObjErr::QuorumUnavailable("wal quorum put_stream failed")
                      }
                    })));
                  }
                }
                Err(err) => {
                  return Poll::Ready(Err(err));
                }
              }
            }

            if !progress {
              return Poll::Pending;
            }
          }
        })
        .await;
        pull_fut.as_mut().set(None);
        for slot in &mut inline_futs {
          slot.as_mut().set(None);
        }
        overflow_futs.clear();
        stream_res?;

        let final_checksum = final_checksum_opt.unwrap_or_else(|| hasher.finalize());

        let entry = StateEntry {
          ver,
          kind: RecordKind::Live,
          size_byte: total_bytes,
          etag: etag_acc,
          checksum: final_checksum,
          codec: init.cond.codec,
          high_entropy_hint: init.cond.high_entropy_hint,
          stream_class: init.cond.stream_class,
        };
        self
          .prepare_and_commit_meta(
            &init.key,
            &init.cond,
            entry,
            PayloadWrite::None,
            Some(verified),
          )
          .await?;
        Ok(entry.into_meta(init.key))
      })
      .await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    req.validate()?;
    let mut disc = self.discover_quorum(&req.key).await?;
    let mut retries = 0_usize;
    loop {
      let Some(best) = disc.best_committed else {
        return Err(ObjErr::NotFound);
      };
      if best.kind == RecordKind::Tombstone {
        if disc.committed_holders.len() < self.quorum() {
          self
            .repair_committed(&req.key, best, &disc.committed_holders, None, false)
            .await?;
        }
        return Err(ObjErr::NotFound);
      }
      let resolved_range = match req.range {
        Some(range) => Some(range.resolve(best.size_byte)?),
        None => None,
      };
      if let Some(inline) = disc.best_committed_data {
        if disc.committed_holders.len() < self.quorum() {
          self
            .repair_committed(&req.key, best, &disc.committed_holders, Some(&inline), true)
            .await?;
        }
        let (start, end) = match resolved_range {
          Some((s, e)) => (s as usize, e as usize),
          None => (0, inline.len()),
        };
        for chunk in inline[start..end].chunks(req.chunk_byte) {
          on_chunk(chunk.to_vec()).await?;
        }
        return Ok((end - start) as u64);
      }
      if disc.committed_holders.len() < self.quorum()
        && let Err(err) = self
          .repair_committed(&req.key, best, &disc.committed_holders, None, false)
          .await
      {
        if matches!(err, ObjErr::QuorumUnavailable(_) | ObjErr::NotFound)
          && retries < MAX_SUPERSEDED_BLOB_RETRY
        {
          let next_disc = self.discover_quorum(&req.key).await?;
          let advanced = next_disc.best_committed.is_some_and(|nb| nb.ver > best.ver);
          if !advanced {
            return Err(err);
          }
          retries += 1;
          disc = next_disc;
          continue;
        }
        return Err(err);
      }

      let (_, online) = self.snapshot_online();
      let bkey = blob_key(&req.key, best.ver)?;
      let holder_stores: Vec<B> = online
        .iter()
        .filter(|(i, _)| disc.committed_holders.contains(i))
        .map(|(_, s)| s.clone())
        .collect();
      let mut last_err = None;
      if !holder_stores.is_empty() {
        let sub_req = StreamGetReq {
          key: bkey,
          range: req.range,
          chunk_byte: req.chunk_byte,
          max_inflight: req.max_inflight,
        };
        for holder_store in holder_stores {
          let sent_any = Cell::new(false);
          let mut hasher = (req.range.is_none()).then(|| ChecksumHasher::new(best.checksum.alg));
          let res = holder_store
            .get_stream(sub_req.clone(), |chunk| {
              if !chunk.is_empty() {
                sent_any.set(true);
              }
              if let Some(h) = hasher.as_mut() {
                h.update(&chunk);
              }
              on_chunk(chunk)
            })
            .await;
          match res {
            Ok(delivered) => {
              if let Some(h) = hasher {
                h.finalize().verify_match(best.checksum)?;
              }
              return Ok(delivered);
            }
            Err(err) if !sent_any.get() => {
              last_err = Some(err);
            }
            Err(err) => return Err(err),
          }
        }
      }

      let err = last_err.unwrap_or(ObjErr::QuorumUnavailable("wal quorum holder unreachable"));
      if matches!(err, ObjErr::QuorumUnavailable(_) | ObjErr::NotFound)
        && retries < MAX_SUPERSEDED_BLOB_RETRY
      {
        let next_disc = self.discover_quorum(&req.key).await?;
        let advanced = next_disc.best_committed.is_some_and(|nb| nb.ver > best.ver);
        if !advanced {
          return Err(err);
        }
        retries += 1;
        disc = next_disc;
        continue;
      }
      return Err(err);
    }
  }
}

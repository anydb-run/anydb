//! Cursor-paginated listing and bounded-window streaming over [`WalRepStore`].

use std::{
  cell::RefCell,
  collections::{BTreeSet, VecDeque},
  future::{Future, poll_fn},
  ops::ControlFlow,
  pin::{Pin, pin},
  rc::Rc,
  task::{Poll, Waker},
};

use anydb_spi_obj::{
  Checksum, ChecksumHasher, CodecKind, ListCursor, ListPage, ListPageReq, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PutCond, PutMatch, StreamGetReq, StreamPutInit,
};
use ihash::hash64;

use crate::{
  pin_inline_slots,
  quorum::{INLINE_QUORUM_SLOTS, pick_higher_stale, race_slice},
  record::{RecordKind, StateEntry, blob_key, meta_prefix, strip_meta_key},
  replica::{WalRepStore, next_write_ver},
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
    if let Some(chunk) = p.chunks.get(rel).cloned() {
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
      return Err(ObjErr::Backend("wal quorum unreachable".into()));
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
      let mut pages = Vec::with_capacity(quorum);
      let ok = race_slice(
        &online,
        |_, (_, store)| {
          let sub_req = &sub_req;
          async move { store.list_page(sub_req).await }
        },
        |_, r| {
          done += 1;
          if let Ok(page) = r {
            pages.push(page);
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
        return Err(ObjErr::Backend("wal quorum list_page failed".into()));
      }
      if req.limit == 0 {
        return Ok(ListPage {
          item_li: Vec::new(),
          next_cursor: None,
          truncated: false,
        });
      }

      let mut keys = BTreeSet::new();
      let mut any_more = false;
      let mut min_next: Option<String> = None;
      for page in &pages {
        for m in &page.item_li {
          if let Some(logical) = strip_meta_key(m.key.as_str()) {
            keys.insert(logical.to_owned());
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

      for raw in keys {
        if let Some(ref upper) = min_next
          && meta_prefix(&raw).as_str() > upper.as_str()
        {
          continue;
        }
        let key = ObjKey::parse(&raw)?;
        if let Some(meta) = self.resolve_live_meta(&key).await? {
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
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    let (writer_id, _, gate) = self.snapshot_cfg();
    let _guard = gate.lock(init.key.as_str()).await;
    let disc = self.discover_quorum(&init.key).await?;
    self.check_put_precond(&init.key, &init.cond, &disc).await?;

    let (quorum, online) = self.snapshot_online();
    if online.len() < quorum {
      return Err(ObjErr::Backend("wal quorum unreachable".into()));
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
    let mut finished_ok: Vec<(usize, B, ObjMeta)> = Vec::with_capacity(quorum);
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
                pipe.borrow_mut().done[i] = true;
                finished_ok.push((online[i].0, online[i].1.clone(), meta));
                let _ = pipe.borrow_mut().try_evict();
              }
              Err(err @ ObjErr::StaleEpoch { .. }) => {
                pipe.borrow_mut().dropped[i] = true;
                stale_err = pick_higher_stale(stale_err.take(), err);
              }
              Err(_) => {
                pipe.borrow_mut().dropped[i] = true;
              }
            }
          }
        }

        if finished_ok.len() >= quorum && pipe.borrow().eof {
          return Poll::Ready(Ok(()));
        }
        if pipe.borrow().alive_or_done_cnt() < quorum {
          return Poll::Ready(Err(
            stale_err
              .take()
              .unwrap_or_else(|| ObjErr::Backend("wal quorum put_stream failed".into())),
          ));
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
              let mut p = pipe.borrow_mut();
              p.eof = true;
              p.wake_all();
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

    let final_checksum: Checksum = hasher.finalize();
    let verified: Vec<(usize, B)> = finished_ok
      .into_iter()
      .filter(|(_, _, m)| {
        m.checksum.verify_match(final_checksum).is_ok() && m.size_byte == total_bytes
      })
      .map(|(idx, store, _)| (idx, store))
      .collect();
    if verified.len() < quorum {
      return Err(ObjErr::Backend(
        "wal quorum put_stream checksum verification failed".into(),
      ));
    }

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
      .prepare_and_commit_meta(&init.key, &init.cond, entry, None, Some(verified))
      .await?;
    Ok(entry.into_meta(init.key))
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    req.validate()?;
    let disc = self.discover_quorum(&req.key).await?;
    let Some(best) = disc.best_committed else {
      return Err(ObjErr::NotFound);
    };
    if best.kind == RecordKind::Tombstone {
      if disc.committed_holders.len() < self.quorum() {
        self
          .repair_committed(&req.key, best, &disc.committed_holders, None)
          .await?;
      }
      return Err(ObjErr::NotFound);
    }
    if let Some(range) = req.range {
      let _ = range.resolve(best.size_byte)?;
    }
    if disc.committed_holders.len() < self.quorum() {
      self
        .repair_committed(&req.key, best, &disc.committed_holders, None)
        .await?;
    }

    let (_, online) = self.snapshot_online();
    let bkey = blob_key(&req.key, best.ver)?;
    let holder_store = online
      .iter()
      .find(|(i, _)| disc.committed_holders.contains(i))
      .map(|(_, s)| s.clone())
      .or_else(|| online.first().map(|(_, s)| s.clone()))
      .ok_or_else(|| ObjErr::Backend("wal quorum unreachable".into()))?;

    let mut hasher = (req.range.is_none()).then(|| ChecksumHasher::new(best.checksum.alg));
    let sub_req = StreamGetReq {
      key: bkey,
      range: req.range,
      chunk_byte: req.chunk_byte,
      max_inflight: req.max_inflight,
    };
    let delivered = holder_store
      .get_stream(sub_req, |chunk| {
        if let Some(h) = hasher.as_mut() {
          h.update(&chunk);
        }
        on_chunk(chunk)
      })
      .await?;
    if let Some(h) = hasher {
      h.finalize().verify_match(best.checksum)?;
    }
    Ok(delivered)
  }
}

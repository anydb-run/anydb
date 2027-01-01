//! One inbound source per tenant resource. Snapshot generations stay hidden until publication.
use anydb_base::{OrgId, now_ms};
use anydb_ddl::{SYS_VALKEY_DOMAIN_PREFIX, VALKEY_SPACE_ROTATION, ValkeyDbHead};
use anydb_spi_kv::{KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, push_unique_fence};
use anydb_valkey_proto::{CmdArg, RespVersion};
use anydb_valkey_repl::{
  Error, MAX_REPLICA_BUFFER_BYTES, ReplPos, ReplicaAction as Action, ReplicaApply, Result,
};
use hio::cold_pin;
use hio_sync::AbortSource;

use crate::{
  Access, Failure,
  cmd::{CmdDesc, CmdId, Entry, ResolveErr, resolve as resolve_cmd},
  storage::{Batch, key, number, stream_read::StreamReadCmd},
};

mod gc;
pub use gc::{
  ReclaimCfg, ReclaimConfig, ReclaimOutcome, list_generation_info, load_generation,
  load_reclaim_progress, reclaim_generation, reclaim_generations,
};
mod gc_codec;
pub use gc_codec::{GenerationInfo, GenerationState, ReclaimBlock, ReclaimProgress};
mod gc_tracker;
pub use gc_tracker::{GenerationTracker, ReaderGuard, ReaderTracker};
mod lease;
use gc_codec::{
  decode_lifecycle, decode_position_generation, encode_lifecycle, lifecycle_key, progress_key,
};
pub use lease::{
  LeaseCheck, LeaseToken, lease_key, release_lease, renew_lease, try_acquire_lease,
  verify_lease_in_txn,
};
mod reader;
pub use reader::{
  READER_LEASE_TTL_MS, ReaderBoard, ReaderLease, ReaderLeaseInfo, ReaderPin, list_reader_leases,
  load_reader_lease, reader_key, reader_owner, save_reader_lease,
};

/// Published position includes SELECT state. A resume must use the same source.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Checkpoint {
  pub generation: u64,
  pub db: u64,
  pub pos: ReplPos,
}

fn control_key(org: OrgId, tag: u8) -> Vec<u8> {
  [SYS_VALKEY_DOMAIN_PREFIX, &org.get().to_be_bytes(), &[tag]].concat()
}

fn position_key(org: OrgId, resource: u64) -> Vec<u8> {
  let mut key = control_key(org, b'p');
  key.extend_from_slice(&resource.to_be_bytes());
  key
}

/// Control key naming the staging generation a receiver currently fills.
fn staging_key(org: OrgId, resource: u64) -> Vec<u8> {
  let mut key = control_key(org, b's');
  key.extend_from_slice(&resource.to_be_bytes());
  key
}

/// Clears the durable staging marker only while `token` owns the resource and
/// the marker still names `generation`.
async fn clear_staging_if_owned<K: KvStore>(
  store: &K,
  org: OrgId,
  resource: u64,
  generation: u64,
  lease: Option<LeaseToken>,
) -> Result<bool> {
  let Some(token) = lease else {
    return Ok(false);
  };
  let key = staging_key(org, resource);
  let mut txn = store.begin(None).await.map_err(storage)?;
  let mut fences = Vec::new();
  let result = async {
    verify_lease_in_txn(
      store,
      &mut txn,
      &mut fences,
      LeaseCheck {
        org,
        resource,
        token,
        now_ms: now_ms(),
      },
    )
    .await?;
    let lock_key_li: [&[u8]; 1] = [key.as_slice()];
    match txn
      .lock_keys(
        &lock_key_li,
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
    {
      Ok(()) => {}
      Err(KvErr::KeyLocked) => return Ok(false),
      Err(err) => return Err(storage(err)),
    }
    let Some(raw) = txn.get(&key, None).await.map_err(storage)? else {
      return Ok(false);
    };
    let marker: [u8; 8] = raw.try_into().map_err(|_| Error::Corrupt)?;
    if u64::from_be_bytes(marker) != generation {
      return Ok(false);
    }
    push_unique_fence(store, &mut fences, &key).map_err(storage)?;
    txn
      .put(key.clone(), 0_u64.to_be_bytes().to_vec())
      .map_err(storage)?;
    Ok::<_, Error>(true)
  }
  .await;
  match result {
    Ok(true) => {
      txn.commit(&fences, None).await.map_err(storage)?;
      Ok(true)
    }
    Ok(false) => {
      let _ = txn.rollback().await;
      Ok(false)
    }
    Err(err) => {
      let _ = txn.rollback().await;
      Err(err)
    }
  }
}

impl Checkpoint {
  fn encode(self, source: &str) -> Vec<u8> {
    [
      &self.pos.repl_id[..],
      &self.pos.offset.to_le_bytes(),
      &self.generation.to_le_bytes(),
      &self.db.to_le_bytes(),
      source.as_bytes(),
    ]
    .concat()
  }
  fn decode(raw: &[u8], source: &str) -> Result<Option<Self>> {
    let (raw, stored) = raw.split_first_chunk::<64>().ok_or(Error::Corrupt)?;
    if stored != source.as_bytes() {
      return Ok(None);
    }
    let word = |i: usize| -> Result<u64> {
      Ok(u64::from_le_bytes(
        raw[i..i + 8].try_into().map_err(|_| Error::Corrupt)?,
      ))
    };
    let generation = word(48)?;
    if matches!(generation, 0 | u64::MAX) {
      return Err(Error::Corrupt);
    }
    Ok(Some(Self {
      pos: ReplPos::parse(&raw[..40], word(40)?)?,
      generation,
      db: word(56)?,
    }))
  }

  pub async fn load(store: &impl KvStore, org: OrgId) -> Result<Option<Self>> {
    Self::load_for(store, org, 0, "").await
  }

  /// Only the currently published endpoint can resume this resource's stream.
  pub async fn load_for(
    store: &impl KvStore,
    org: OrgId,
    resource: u64,
    source: &str,
  ) -> Result<Option<Self>> {
    let raw = store
      .get(&position_key(org, resource), None, None)
      .await
      .map_err(storage)?;
    raw
      .as_deref()
      .map_or(Ok(None), |raw| Self::decode(raw, source))
  }
}

fn storage<T>(_: T) -> Error {
  Error::Link("replica storage operation failed")
}

fn snapshot_err(err: Failure) -> Error {
  match err {
    Failure::Storage => Error::Link("replica storage operation failed"),
    Failure::Command(msg) => Error::Link(msg),
    Failure::Protocol(err) => Error::Resp(err),
    Failure::Oversize => Error::Link("replica snapshot entry exceeds limit"),
    Failure::Script(_) => Error::Link("replica snapshot script error"),
  }
}

/// Drop the receiver on any error. Reopen from the last committed checkpoint.
pub struct Receiver<'a, K: KvStore> {
  store: &'a K,
  org: OrgId,
  resource: u64,
  position_key: Vec<u8>,
  source: Box<str>,
  observed: Option<Vec<u8>>,
  visible: Option<Checkpoint>,
  received: u64,
  acked: Option<u64>,
  failed: bool,
  next: Option<Checkpoint>,
  snapshot: bool,
  multi: bool,
  pending: Vec<Action>,
  bytes: usize,
  staged: Option<u64>,
  tracker: Option<GenerationTracker>,
  staging_lease: Option<ReaderGuard>,
  lease: Option<LeaseToken>,
}

impl<'a, K: KvStore> Receiver<'a, K> {
  pub async fn open(store: &'a K, org: OrgId) -> Result<Self> {
    Self::open_inner(store, org, 0, "", None).await
  }

  /// Opens a receiver that reports active staging generations to `tracker`.
  pub async fn open_tracked(store: &'a K, org: OrgId, tracker: GenerationTracker) -> Result<Self> {
    Self::open_inner(store, org, 0, "", Some(tracker)).await
  }

  /// Use a stable endpoint identity without credentials. A change forces FULLRESYNC.
  pub async fn open_for(store: &'a K, org: OrgId, resource: u64, source: &str) -> Result<Self> {
    Self::open_inner(store, org, resource, source, None).await
  }

  /// Resource-scoped constructor that tracks active staging generations.
  pub async fn open_for_tracked(
    store: &'a K,
    org: OrgId,
    resource: u64,
    source: &str,
    tracker: GenerationTracker,
  ) -> Result<Self> {
    Self::open_inner(store, org, resource, source, Some(tracker)).await
  }

  /// Attaches a tracker before receiving any snapshot generation.
  pub fn with_tracker(mut self, tracker: GenerationTracker) -> Self {
    self.tracker = Some(tracker);
    self
  }

  /// Binds the receiver to a single-writer lease for every reserve and commit.
  pub fn with_lease(mut self, token: LeaseToken) -> Self {
    self.lease = Some(token);
    self
  }

  async fn open_inner(
    store: &'a K,
    org: OrgId,
    resource: u64,
    source: &str,
    tracker: Option<GenerationTracker>,
  ) -> Result<Self> {
    let position_key = position_key(org, resource);
    let observed = store
      .get(&position_key, None, None)
      .await
      .map_err(storage)?;
    let visible = observed
      .as_deref()
      .map_or(Ok(None), |raw| Checkpoint::decode(raw, source))?;
    Ok(Self {
      store,
      org,
      resource,
      position_key,
      source: source.into(),
      observed,
      visible,
      received: 0,
      acked: None,
      failed: false,
      next: None,
      snapshot: false,
      multi: false,
      pending: Vec::new(),
      bytes: 0,
      staged: None,
      tracker,
      staging_lease: None,
      lease: None,
    })
  }

  pub fn checkpoint(&self) -> Option<Checkpoint> {
    self.visible
  }

  async fn reserve(&mut self, pos: ReplPos) -> Result<()> {
    let k = control_key(self.org, b'g');
    let head = ValkeyDbHead::new(self.org, 0, VALKEY_SPACE_ROTATION, 0);
    let mut batch = Batch::begin(self.store, head, now_ms())
      .await
      .map_err(storage)?;
    // All resources of this tenant share the allocator, never the data generation.
    let result = async {
      if let Some(token) = self.lease {
        verify_lease_in_txn(
          self.store,
          &mut batch.txn,
          &mut batch.fences,
          LeaseCheck {
            org: self.org,
            resource: self.resource,
            token,
            now_ms: now_ms(),
          },
        )
        .await?;
      }
      let value = batch.txn.get(&k, None).await.map_err(storage)?;
      let last = match value {
        None => 0,
        Some(raw) => u64::from_le_bytes(raw.try_into().map_err(|_| Error::Corrupt)?),
      };
      let generation = last
        .checked_add(1)
        .filter(|g| *g != u64::MAX)
        .ok_or(Error::Corrupt)?;
      batch
        .put(k, generation.to_le_bytes().to_vec())
        .map_err(storage)?;
      batch
        .put(
          lifecycle_key(self.org, generation),
          encode_lifecycle(GenerationState::Staging, self.resource),
        )
        .map_err(storage)?;
      batch
        .put(
          staging_key(self.org, self.resource),
          generation.to_be_bytes().to_vec(),
        )
        .map_err(storage)?;
      Ok::<_, Error>(generation)
    }
    .await;
    batch.finish(result.is_ok()).await.map_err(storage)?;
    let generation = result?;
    if let Some(tracker) = &self.tracker {
      self.staging_lease = Some(tracker.acquire_staging(generation));
    }
    self.staged = Some(generation);
    self.received = pos.offset;
    self.next = Some(Checkpoint {
      generation,
      db: 0,
      pos,
    });
    self.snapshot = true;
    Ok(())
  }

  async fn commit(&mut self, offset: u64, publish: bool) -> Result<()> {
    let mut state = self.next.ok_or(Error::Corrupt)?;
    let head = ValkeyDbHead::new(self.org, state.generation, VALKEY_SPACE_ROTATION, state.db);
    // Validate all queued writes before opening a transaction so unknown,
    // forbidden, or malformed replication commands incur zero transactions.
    for action in &self.pending {
      if let Action::Write(write) = action
        && let Err(err) = resolve_replica_write(&write.arg_li)
      {
        self.pending.clear();
        self.bytes = 0;
        return Err(err);
      }
    }
    // A replica follows the primary's explicit expiry deletions. Never drop a
    // value during replay merely because the local wall clock has advanced.
    let mut batch = Batch::begin(self.store, head, 0).await.map_err(storage)?;
    let staging = self.staged == Some(state.generation);
    let result = async {
      if let Some(token) = self.lease {
        verify_lease_in_txn(
          self.store,
          &mut batch.txn,
          &mut batch.fences,
          LeaseCheck {
            org: self.org,
            resource: self.resource,
            token,
            now_ms: now_ms(),
          },
        )
        .await?;
      }
      if staging {
        let meta_key = lifecycle_key(self.org, state.generation);
        let lock_key_li: [&[u8]; 1] = [meta_key.as_slice()];
        match batch
          .txn
          .lock_keys(
            &lock_key_li,
            LockMode::Exclusive,
            LockWaitPolicy::NoWait,
            None,
          )
          .await
        {
          Ok(()) => {}
          Err(KvErr::KeyLocked) => {
            return Err(Error::Link(
              "replication staging generation is being reclaimed",
            ));
          }
          Err(err) => return Err(storage(err)),
        }
        let lifecycle = batch.txn.get(&meta_key, None).await.map_err(storage)?;
        let Some(lifecycle) = lifecycle else {
          return Err(Error::Link("replication staging generation is missing"));
        };
        if decode_lifecycle(&lifecycle)?.0 != GenerationState::Staging {
          return Err(Error::Link("replication generation is not staged"));
        }
        let progress = batch
          .txn
          .get(&progress_key(self.org, state.generation), None)
          .await
          .map_err(storage)?;
        if progress.is_some() {
          return Err(Error::Link("replication staging generation was reclaimed"));
        }
      }
      let access = Access {
        read: true,
        write: true,
        ..Access::default()
      };
      for action in self.pending.drain(..) {
        match action {
          Action::Snapshot(entry) => {
            let expiry = match entry.expire_at_ms {
              None => 0,
              Some(n) if n > i64::MAX as u64 => return Err(Error::Corrupt),
              // Zero denotes a persistent value in storage. Preserve the
              // distinction from an expiry at the start of the Unix epoch.
              Some(n) => n.max(1),
            };
            let head = ValkeyDbHead {
              db_id: entry.db_id,
              ..head
            };
            let stored = match cold_pin(|| {
              batch.put_snapshot_value(key(head, &entry.key), &entry.value, expiry)
            })
            .await
            {
              Ok(stored) => stored,
              Err(err) => return Err(snapshot_err(err)),
            };
            if !stored {
              continue;
            }
          }
          Action::Write(write) => {
            let (desc, args) = resolve_replica_write(&write.arg_li)?;
            if matches!(desc.id, CmdId::Select) {
              state.db = number(&args[0]).map_err(|_| Error::Corrupt)?;
              batch.head.db_id = state.db;
            } else if matches!(desc.id, CmdId::XreadGroup) {
              let args = args.iter().map(|v| CmdArg::Borrowed(v)).collect::<Vec<_>>();
              cold_pin(|| {
                batch.stream_read_script(
                  StreamReadCmd::XreadGroup,
                  &access,
                  &args,
                  RespVersion::Resp2,
                )
              })
              .await
              .map_err(|_| Error::Link("failed to apply replicated command"))?;
            } else {
              let args = args.iter().map(|v| CmdArg::Borrowed(v)).collect::<Vec<_>>();
              let abort = AbortSource::new();
              let abort_token = abort.token();
              cold_pin(|| batch.run_cmd(&access, desc, &args, &abort_token))
                .await
                .map_err(|_| Error::Link("failed to apply replicated command"))?;
            }
          }
          _ => return Err(Error::Corrupt),
        }
      }
      if publish {
        let prior = batch
          .txn
          .get(&self.position_key, None)
          .await
          .map_err(storage)?;
        if prior != self.observed {
          return Err(Error::Link("replication checkpoint changed"));
        }
        if let Some(prior) = prior.as_deref() {
          let old_generation = decode_position_generation(prior)?;
          if old_generation != state.generation {
            batch
              .put(
                lifecycle_key(self.org, old_generation),
                encode_lifecycle(GenerationState::Retired, self.resource),
              )
              .map_err(storage)?;
          }
        }
        batch
          .put(
            lifecycle_key(self.org, state.generation),
            encode_lifecycle(GenerationState::Visible, self.resource),
          )
          .map_err(storage)?;
        // The published generation is complete; no staging marker remains.
        batch
          .put(
            staging_key(self.org, self.resource),
            0_u64.to_be_bytes().to_vec(),
          )
          .map_err(storage)?;
        state.pos.offset = offset;
        let encoded = state.encode(&self.source);
        batch
          .put(self.position_key.clone(), encoded.clone())
          .map_err(storage)?;
        return Ok(Some(encoded));
      }
      Ok(None)
    }
    .await;
    batch.finish(result.is_ok()).await.map_err(storage)?;
    let encoded = result?;
    self.next = Some(state);
    if let Some(encoded) = encoded {
      self.observed = Some(encoded);
      self.visible = Some(state);
      if self.staged == Some(state.generation) {
        self.staged = None;
        self.staging_lease = None;
      }
    }
    self.bytes = 0;
    Ok(())
  }

  async fn receive(&mut self, action_li: Vec<Action>, offset: u64) -> Result<Option<u64>> {
    let mut publish = false;
    for action in action_li {
      match action {
        Action::FullResync(pos) if self.next.is_none() => {
          self
            .reserve(ReplPos::parse(&pos.repl_id, pos.offset)?)
            .await?;
        }
        Action::Continue(id) if self.next.is_none() => {
          let mut pos = self.visible.ok_or(Error::Corrupt)?;
          if let Some(id) = id {
            pos.pos = ReplPos::parse(&id, pos.pos.offset)?;
            publish = true;
          }
          self.received = pos.pos.offset;
          self.next = Some(pos);
        }
        Action::Snapshot(_) if self.snapshot && !self.multi => self.pending.push(action),
        Action::Streaming if self.snapshot && !self.multi => {
          self.snapshot = false;
          publish = true;
        }
        Action::Write(ref w) if self.next.is_some() && w.offset.is_none() == self.snapshot => {
          if let Some(end) = w.offset {
            // Reject replayed mutations even across split MULTI/EXEC batches.
            if end <= self.received || end > offset {
              return Err(Error::Corrupt);
            }
            self.received = end;
          }
          let name = w.arg_li.first().ok_or(Error::Corrupt)?;
          if name.eq_ignore_ascii_case(b"MULTI") {
            if self.multi || w.arg_li.len() != 1 {
              return Err(Error::Corrupt);
            }
            self.multi = true;
          } else if name.eq_ignore_ascii_case(b"EXEC") {
            if !self.multi || w.arg_li.len() != 1 {
              return Err(Error::Corrupt);
            }
            self.multi = false;
            publish = true;
          } else {
            for arg in &w.arg_li {
              self.bytes = self.bytes.saturating_add(arg.len() + size_of::<Vec<u8>>());
            }
            if self.bytes > MAX_REPLICA_BUFFER_BYTES {
              return Err(Error::Link("replicated transaction too large"));
            }
            self.pending.push(action);
          }
        }
        _ => return Err(Error::Corrupt),
      }
    }
    if offset < self.received {
      return Err(Error::Corrupt);
    }
    self.received = offset;
    if self.multi || self.next.is_none() {
      return Ok(None);
    }
    if self.snapshot {
      if !self.pending.is_empty() {
        self.commit(offset, false).await?
      }
      return Ok(None);
    }
    if publish || !self.pending.is_empty() {
      self.commit(offset, true).await?;
    }
    // Heartbeats have no mutations. Their bytes can be replayed after a crash.
    Ok(Some(offset))
  }
}

type ResolvedWrite<'a> = (&'static CmdDesc, &'a [Vec<u8>]);

fn resolve_replica_write(arg_li: &[Vec<u8>]) -> Result<ResolvedWrite<'_>> {
  let (name, args) = arg_li.split_first().ok_or(Error::Corrupt)?;
  let sub = args.first().map(Vec::as_slice);
  let resolved = resolve_cmd(Entry::Replica, name, sub, args.len()).map_err(|err| match err {
    ResolveErr::NotAllowed => Error::Link("unsupported replication command"),
    ResolveErr::Unsupported | ResolveErr::Syntax => Error::Corrupt,
  })?;
  Ok((resolved.desc, args))
}

impl<K: KvStore> ReplicaApply for Receiver<'_, K> {
  async fn apply(&mut self, action_li: Vec<Action>, offset: u64) -> Result<Option<u64>> {
    if self.failed {
      return Err(Error::Link("reopen failed replica receiver"));
    }
    // An error or cancelled commit must be recovered from durable state.
    self.failed = true;
    let result = cold_pin(|| self.receive(action_li, offset)).await;
    if result.is_err() {
      // A failed receiver can never publish its staged generation again.
      self.staging_lease = None;
      if let Some(generation) = self.staged {
        let _ = cold_pin(|| {
          clear_staging_if_owned(self.store, self.org, self.resource, generation, self.lease)
        })
        .await;
      }
    } else if let Ok(Some(ack)) = &result {
      self.acked = Some(*ack);
    }
    self.failed = result.is_err();
    result
  }

  fn ack_offset(&self) -> Option<u64> {
    self.acked
  }
}

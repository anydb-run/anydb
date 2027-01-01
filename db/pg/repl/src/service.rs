//! Replication command handler exposed through `pg/proto`.
//!
//! [`PgReplService`] implements [`ReplHandlerSpi`] for any [`ReplBackend`]. It
//! owns no socket: `pg/server` keeps the connection, routes a simple-query frame
//! either to SQL or here, and feeds later `CopyData` frames to the stream this
//! module returns.

use core::mem::take;
use std::borrow::Cow;

use anydb_base::{PgDiag, tso_physical_ms};
use anydb_pg_proto::{
  FieldDescription, FormatCode, PgOutputVersion, PgResult, ReplHandlerSpi, ReplOutcome,
};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::SqlType;
use hio_sync::AbortToken;

use crate::{
  backend::{ReplBackend, ReplConfig, ReplWrite},
  backup_root::{
    BackupRootManifest, BackupRootUpgrade, RestoreEnv, RestorePlan, RestorePreflightSink,
    export_backup_root, preflight_restore, upgrade_and_reexport,
  },
  command::{BaseBackupReq, CreateSlotReq, ReplCommand, StartReplReq, StreamingMode, parse},
  error::{Error, Result},
  lsn::{LsnTsoCodec, lsn_text, system_id},
  publisher::{PgReplStream, StreamSetup},
  sink::SlotLeaseGuard,
  slot::{SlotIdentity, SlotState, safe_point, service_id, slot_key, validate_ident},
  snapshot::{SnapshotAction, SnapshotRecord},
};

/// Number of optimistic lease attempts before reporting contention.
const LEASE_ATTEMPT_CNT: usize = 4;

/// Replication command handler for one database.
pub struct PgReplService<B: ReplBackend + 'static> {
  backend: B,
  cfg: ReplConfig,
  row_li: Vec<Vec<Option<Vec<u8>>>>,
  /// Temporary slot creations of this connection, dropped on disconnect.
  temporary_slot_li: Vec<SlotIdentity>,
  /// Active backup root served by `BASE_BACKUP`.
  backup_root: Option<BackupRootManifest>,
  /// Root the active backup root was incrementally derived from.
  prev_backup_root: Option<BackupRootManifest>,
  /// First error observed during connection-close temporary slot cleanup.
  last_cleanup_err: Option<Error>,
}

impl<B: ReplBackend + 'static> PgReplService<B> {
  /// Creates a handler bound to one backend and database.
  #[must_use]
  pub fn new(backend: B, cfg: ReplConfig) -> Self {
    Self {
      backend,
      cfg,
      row_li: Vec::new(),
      temporary_slot_li: Vec::new(),
      backup_root: None,
      prev_backup_root: None,
      last_cleanup_err: None,
    }
  }

  /// Attaches the active backup root manifest used by `BASE_BACKUP`.
  #[must_use]
  pub fn with_backup_root(mut self, root: BackupRootManifest) -> Self {
    self.set_backup_root(root);
    self
  }

  /// Attaches the active and parent backup roots used by `BASE_BACKUP`.
  #[must_use]
  pub fn with_backup_pair(
    mut self,
    root: BackupRootManifest,
    prev: Option<BackupRootManifest>,
  ) -> Self {
    self.set_backup_root(root);
    self.set_prev_backup_root(prev);
    self
  }

  /// Replaces the active backup root manifest.
  pub fn set_backup_root(&mut self, root: BackupRootManifest) {
    self.backup_root = Some(root);
  }

  /// Replaces the parent backup root manifest.
  pub fn set_prev_backup_root(&mut self, prev: Option<BackupRootManifest>) {
    self.prev_backup_root = prev;
  }

  /// Active backup root manifest, when one is configured.
  #[must_use]
  pub const fn backup_root(&self) -> Option<&BackupRootManifest> {
    self.backup_root.as_ref()
  }

  /// Runs the fail-closed restore preflight over the active backup root.
  pub fn preflight_backup_root(
    &self,
    env: &RestoreEnv,
    sink: &mut impl RestorePreflightSink,
  ) -> Result<RestorePlan> {
    let root = self
      .backup_root
      .as_ref()
      .ok_or(Error::Unsupported("BASE_BACKUP backup root not configured"))?;
    preflight_restore(root, env, sink)
  }

  /// Upgrades the active backup root and shifts the old root behind it.
  ///
  /// The previous active root becomes the parent for later incremental
  /// exports, so `BASE_BACKUP ... INCREMENTAL` keeps exporting deltas.
  pub fn upgrade_backup_root(
    &mut self,
    env: &RestoreEnv,
    spec: BackupRootUpgrade<'_>,
  ) -> Result<BackupRootManifest> {
    let Some(prev) = self.backup_root.as_ref() else {
      return Err(Error::Unsupported("BASE_BACKUP backup root not configured"));
    };
    let next = upgrade_and_reexport(prev, env, spec)?;
    self.prev_backup_root = self.backup_root.replace(next.clone());
    Ok(next)
  }

  /// Drops every temporary slot this connection created, returning the first failure.
  pub async fn cleanup_temporary_slot_li(&mut self) -> Result<()> {
    let identity_li = take(&mut self.temporary_slot_li);
    let mut first_err: Option<Error> = None;
    for identity in identity_li {
      if let Err(err) = self.delete_temporary_slot(&identity).await
        && first_err.is_none()
      {
        first_err = Some(err);
      }
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  /// Last error recorded by [`ReplHandlerSpi::cleanup`], if any.
  #[must_use]
  pub const fn last_cleanup_error(&self) -> Option<&Error> {
    self.last_cleanup_err.as_ref()
  }

  /// Deletes one temporary slot only while its saved creation identity lives.
  async fn delete_temporary_slot(&mut self, identity: &SlotIdentity) -> Result<()> {
    let key = slot_key(self.cfg.org_id.get(), self.cfg.db_id.get(), &identity.name);
    let Some(raw) = self.backend.get(&key).await? else {
      return Ok(());
    };
    let state = SlotState::decode(&raw)?;
    if !identity.matches(&state) {
      return Ok(());
    }
    let snapshot = state.snapshot_key(self.cfg.org_id.get(), self.cfg.db_id.get());
    let write_li = [
      ReplWrite::Delete { key: key.clone() },
      ReplWrite::Delete { key: snapshot },
    ];
    let guard_li = [(key, Some(raw))];
    // The CAS can lose against a concurrent takeover of the same slot. In that
    // case the new owner is alive and its GC safe point must stay in place;
    // deleting it would drop the GC barrier of a running replication stream.
    if !self.backend.write_atomic(&guard_li, &write_li).await? {
      return Err(Error::Corrupt("replication slot changed during delete"));
    }
    let service = service_id(
      self.backend.keyspace_id(),
      self.cfg.org_id.get(),
      self.cfg.db_id.get(),
      state.slot_id,
      state.creation_gen,
    );
    self.backend.delete_service_safe_point(&service).await?;
    Ok(())
  }

  /// Backend used by the handler.
  #[inline]
  pub const fn backend(&self) -> &B {
    &self.backend
  }

  /// Configuration of the handler.
  #[inline]
  pub const fn config(&self) -> &ReplConfig {
    &self.cfg
  }

  /// Asserts that the current TSO still fits the LSN window.
  pub async fn assert_startup(&self) -> Result<()> {
    let tso = self.backend.current_tso().await?;
    LsnTsoCodec::assert_commit_ts(tso).map(|_| ())
  }

  /// Loads one slot plus the exact raw row it was decoded from.
  ///
  /// Callers that delete the slot guard their CAS on this raw value, so the
  /// liveness decision and the commit compare the same version.
  async fn load_slot_raw(&mut self, name: &str) -> Result<(SlotState, Vec<u8>)> {
    let key = slot_key(self.cfg.org_id.get(), self.cfg.db_id.get(), name);
    let Some(raw) = self.backend.get(&key).await? else {
      return Err(Error::SlotMissing(name.to_owned()));
    };
    let state = SlotState::decode(&raw)?;
    if state.name != name {
      return Err(Error::Corrupt("slot name mismatch"));
    }
    Ok((state, raw))
  }

  /// Loads one slot from `SYS_REPL_SLOT`.
  async fn load_slot(&mut self, name: &str) -> Result<SlotState> {
    self.load_slot_raw(name).await.map(|(state, _)| state)
  }

  /// Handles `IDENTIFY_SYSTEM`.
  async fn identify_system(&mut self) -> Result<()> {
    let tso = self.backend.current_tso().await?;
    let identity = system_id(self.backend.cluster_id(), self.backend.keyspace_id());
    let xlogpos = lsn_text(LsnTsoCodec::end_lsn(tso));
    self.row_li = vec![vec![
      Some(identity.to_string().into_bytes()),
      Some(self.cfg.timeline.to_string().into_bytes()),
      Some(xlogpos.into_bytes()),
      Some(self.cfg.db_name.clone().into_bytes()),
    ]];
    Ok(())
  }

  /// Handles `TIMELINE_HISTORY`.
  fn timeline_history(&mut self, timeline: u32) -> Result<()> {
    if timeline != self.cfg.timeline {
      return Err(Error::Unsupported("foreign timeline history"));
    }
    let filename = format!("{timeline:08X}.history");
    self.row_li = vec![vec![Some(filename.into_bytes()), Some(Vec::new())]];
    Ok(())
  }

  /// Handles `CREATE_REPLICATION_SLOT`.
  async fn create_slot(&mut self, req: &CreateSlotReq<'_>) -> Result<()> {
    if self.cfg.owner_id == 0 {
      return Err(Error::CsprngUnavailable);
    }
    if !req.plugin.eq_ignore_ascii_case("pgoutput") {
      return Err(Error::Unsupported("output plugin"));
    }
    let name = req.name.as_ref();
    validate_ident(name)?;
    let tso = self.backend.current_tso().await?;
    LsnTsoCodec::assert_commit_ts(tso)?;
    let now_ms = tso_physical_ms(tso);
    let snapshot_ts = match req.option.snapshot {
      SnapshotAction::Nothing => 0,
      SnapshotAction::Use => {
        return Err(Error::Unsupported(
          "SNAPSHOT 'use' is unavailable on this connection; use SNAPSHOT 'export' with SET TRANSACTION SNAPSHOT",
        ));
      }
      SnapshotAction::Export => tso,
    };
    let key = slot_key(self.cfg.org_id.get(), self.cfg.db_id.get(), name);
    let mut state = SlotState::try_new(name, req.plugin.as_ref(), LsnTsoCodec::end_lsn(tso))?;
    state.acquire(self.cfg.owner_id, now_ms, self.cfg.lease_ttl_ms)?;
    // Creation only assigns the first epoch; the lease stays free so another
    // `SO_REUSEPORT` core can claim the slot on `START_REPLICATION` or
    // `DROP_REPLICATION_SLOT`.
    state.release();
    state.two_phase = req.option.two_phase;
    state.failover = req.option.failover;
    state.temporary = req.temporary;
    state.session_id = if req.temporary { self.cfg.owner_id } else { 0 };
    state.snapshot_ts = snapshot_ts;

    let snapshot_name = state.snapshot_name();
    let snapshot = (req.option.snapshot == SnapshotAction::Export).then(|| {
      SnapshotRecord::new(
        &snapshot_name,
        snapshot_ts,
        state.lease_epoch,
        now_ms.saturating_add(self.cfg.snapshot_ttl_ms),
        self.cfg.db_id.get(),
      )
    });
    let state_raw = state.encode()?;
    let snapshot_key_val = state.snapshot_key(self.cfg.org_id.get(), self.cfg.db_id.get());
    let snapshot_raw = snapshot.as_ref().map(SnapshotRecord::encode).transpose()?;
    let mut write_li = Vec::with_capacity(1 + usize::from(snapshot_raw.is_some()));
    write_li.push(ReplWrite::Put {
      key: key.clone(),
      value: state_raw.clone(),
    });
    if let Some(record) = &snapshot_raw {
      write_li.push(ReplWrite::Put {
        key: snapshot_key_val.clone(),
        value: record.clone(),
      });
    }
    let guard_li = [(key.clone(), None)];
    if !self.backend.write_atomic(&guard_li, &write_li).await? {
      return Err(Error::SlotExists(name.to_owned()));
    }
    // Register the GC barrier for every snapshot mode: even `SNAPSHOT nothing`
    // needs history from its creation point, and a missing barrier would let
    // GC discard the rows the slot still has to decode.
    let ttl_s = self
      .cfg
      .snapshot_ttl_ms
      .div_ceil(1_000)
      .max(1)
      .min(i64::MAX as u64) as i64;
    let service = service_id(
      self.backend.keyspace_id(),
      self.cfg.org_id.get(),
      self.cfg.db_id.get(),
      state.slot_id,
      state.creation_gen,
    );
    if let Err(err) = self
      .backend
      .update_service_safe_point(&service, safe_point(state.confirmed_commit_ts), ttl_s)
      .await
    {
      // The GC barrier plane is not part of the KV transaction; remove exactly the rows this
      // call wrote behind CAS guards so a concurrent new owner is never deleted.
      let mut rollback_guard_li = vec![(key.clone(), Some(state_raw))];
      let mut rollback_write_li = vec![ReplWrite::Delete { key }];
      if let Some(record_raw) = snapshot_raw {
        rollback_guard_li.push((snapshot_key_val.clone(), Some(record_raw)));
        rollback_write_li.push(ReplWrite::Delete {
          key: snapshot_key_val,
        });
      }
      if let Err(rollback_err) = self
        .backend
        .write_atomic(&rollback_guard_li, &rollback_write_li)
        .await
      {
        return Err(Error::with_abort(err, Err(rollback_err)));
      }
      return Err(err);
    }
    if req.temporary {
      self.temporary_slot_li.push(SlotIdentity::of(&state));
    }

    let consistent_point = lsn_text(state.confirmed_flush_lsn);
    let snapshot_payload = snapshot
      .as_ref()
      .map(|record| record.name.clone().into_bytes());
    self.row_li = vec![vec![
      Some(state.name.clone().into_bytes()),
      Some(consistent_point.into_bytes()),
      snapshot_payload,
      Some(state.plugin.clone().into_bytes()),
    ]];
    Ok(())
  }

  /// Handles `READ_REPLICATION_SLOT`.
  async fn read_slot(&mut self, name: &str) -> Result<()> {
    let state = self.load_slot(name).await?;
    // Only a slot whose confirmed position still equals its consistent point
    // can hand its exported snapshot to a consumer: once any consumer advanced
    // `confirmed_flush_lsn`, the cutover point is already behind the stream.
    let snapshot_name = if state.snapshot_ts == 0
      || state.confirmed_flush_lsn != state.restart_lsn
      || state.confirmed_commit_ts > state.snapshot_ts
    {
      None
    } else {
      let key = state.snapshot_key(self.cfg.org_id.get(), self.cfg.db_id.get());
      match self.backend.get(&key).await? {
        Some(raw) => {
          let record = SnapshotRecord::decode(&raw)?;
          let now_ms = tso_physical_ms(self.backend.current_tso().await?);
          (record.is_live(now_ms)
            && record.db_id == self.cfg.db_id.get()
            && record.snapshot_ts == state.snapshot_ts
            && record.name == state.snapshot_name())
          .then(|| record.name.into_bytes())
        }
        None => None,
      }
    };
    self.row_li = vec![vec![
      Some(b"logical".to_vec()),
      Some(lsn_text(state.restart_lsn).into_bytes()),
      Some(self.cfg.timeline.to_string().into_bytes()),
      snapshot_name,
    ]];
    Ok(())
  }

  /// Handles `DROP_REPLICATION_SLOT`.
  async fn drop_slot(&mut self, name: &str, wait: bool) -> Result<()> {
    if wait {
      return Err(Error::Unsupported("DROP_REPLICATION_SLOT ... WAIT"));
    }
    let (state, raw) = self.load_slot_raw(name).await?;
    let tso = self.backend.current_tso().await?;
    if state.is_live(tso_physical_ms(tso)) {
      return Err(Error::SlotInUse(state.name.clone()));
    }
    let key = slot_key(self.cfg.org_id.get(), self.cfg.db_id.get(), name);
    let snapshot = state.snapshot_key(self.cfg.org_id.get(), self.cfg.db_id.get());
    let write_li = [
      ReplWrite::Delete { key: key.clone() },
      ReplWrite::Delete {
        key: snapshot.clone(),
      },
    ];
    let guard_li = [(key, Some(raw))];
    if !self.backend.write_atomic(&guard_li, &write_li).await? {
      return Err(Error::SlotInUse(state.name.clone()));
    }
    let service = service_id(
      self.backend.keyspace_id(),
      self.cfg.org_id.get(),
      self.cfg.db_id.get(),
      state.slot_id,
      state.creation_gen,
    );
    self.backend.delete_service_safe_point(&service).await?;
    self
      .temporary_slot_li
      .retain(|saved| !saved.matches(&state));
    Ok(())
  }

  /// Handles `START_REPLICATION ... LOGICAL`.
  async fn start_replication(&mut self, req: &StartReplReq<'_>) -> Result<PgReplStream<B>> {
    if self.cfg.owner_id == 0 {
      return Err(Error::CsprngUnavailable);
    }
    let name = req
      .slot_name
      .as_deref()
      .ok_or_else(|| Error::Syntax("START_REPLICATION requires SLOT".into()))?;
    let publication_name_li = req
      .option
      .publication_li
      .iter()
      .map(|name| name.as_ref().to_owned())
      .collect::<Vec<_>>();
    self
      .backend
      .set_publication_name_li(&publication_name_li)
      .await?;
    let publication_oid_li = self
      .backend
      .publication_oid_li(&publication_name_li)
      .await?;
    let version = req.option.proto_version;
    // `pgoutput` gates each optional message family on the negotiated version.
    // Validate before taking the lease so a rejected command never pins a slot.
    if req.option.streaming.is_streaming() && version < PgOutputVersion::V2 {
      return Err(Error::Protocol(
        "streaming requires pgoutput protocol version 2 or higher".into(),
      ));
    }
    if req.option.streaming == StreamingMode::Parallel && version < PgOutputVersion::V4 {
      return Err(Error::Protocol(
        "parallel streaming requires pgoutput protocol version 4".into(),
      ));
    }
    if req.option.two_phase && version < PgOutputVersion::V3 {
      return Err(Error::Protocol(
        "two_phase requires pgoutput protocol version 3 or higher".into(),
      ));
    }
    // A non-zero start LSN must be a position this codec produced.
    let start_ts = if req.start_lsn == 0 {
      0
    } else {
      LsnTsoCodec::lsn_to_commit_ts(req.start_lsn)?
    };
    let key = slot_key(self.cfg.org_id.get(), self.cfg.db_id.get(), name);
    let mut acquired = None;
    for _ in 0..LEASE_ATTEMPT_CNT {
      let mut state = self.load_slot(name).await?;
      if state.temporary && state.session_id != self.cfg.owner_id {
        return Err(Error::SlotInUse(name.to_owned()));
      }
      if req.option.two_phase && !state.two_phase {
        return Err(Error::Protocol(
          "two_phase requires a replication slot created with two_phase enabled".into(),
        ));
      }
      // A slot whose confirmed position moved past the requested start cannot
      // resume at that start without silently skipping the gap between them.
      if start_ts != 0 && state.confirmed_commit_ts > start_ts {
        return Err(Error::Protocol(format!(
          "replication slot \"{name}\" confirmed flush position {} is ahead of requested start {}",
          lsn_text(state.confirmed_flush_lsn),
          lsn_text(req.start_lsn)
        )));
      }
      let tso = self.backend.current_tso().await?;
      let now_ms = tso_physical_ms(tso);
      if state.is_live(now_ms) {
        return Err(Error::SlotInUse(name.to_owned()));
      }
      let expected = state.encode()?;
      // Every START takes a new epoch, which fences a stream left behind by an
      // earlier connection even when the same worker owns the slot.
      state.acquire(self.cfg.owner_id, now_ms, self.cfg.lease_ttl_ms)?;
      let encoded = state.encode()?;
      if self
        .backend
        .compare_and_put(&key, Some(&expected), &encoded)
        .await?
      {
        acquired = Some(state);
        break;
      }
    }
    let state =
      acquired.ok_or_else(|| Error::Backend("replication slot lease contention".into()))?;
    let mut lease_guard = SlotLeaseGuard::for_slot(&self.backend, &self.cfg, &state);
    let setup = StreamSetup {
      version,
      origin: req.option.origin,
      publication_oid_li,
      binary: req.option.binary,
      streaming: req.option.streaming,
      two_phase: req.option.two_phase,
      logical_message: req.option.logical_message,
      // The effective start is the later of the durable slot waterline and the
      // subscriber's requested seek position.
      start_lsn: LsnTsoCodec::commit_lsn(state.confirmed_commit_ts.max(start_ts)),
    };
    match PgReplStream::try_new(self.backend.clone(), self.cfg.clone(), state, setup) {
      Ok(stream) => {
        if let Some(guard) = lease_guard.as_mut() {
          guard.disarm();
        }
        Ok(stream)
      }
      Err(err) => {
        let release_res = match lease_guard.as_mut() {
          Some(guard) => guard.release_now().await,
          None => Ok(()),
        };
        Err(Error::with_abort(err, release_res))
      }
    }
  }

  /// Handles `BASE_BACKUP` from the configured backup root manifest.
  ///
  /// Every check runs before the result row is built, so a rejected backup
  /// request never exposes a manifest or an object list.
  fn base_backup(&mut self, req: &BaseBackupReq<'_>) -> Result<()> {
    if !req.incremental && req.parent_root_epoch.is_some() {
      return Err(Error::Syntax(String::from(
        "PARENT_ROOT_EPOCH requires INCREMENTAL",
      )));
    }
    let root = self
      .backup_root
      .clone()
      .ok_or(Error::Unsupported("BASE_BACKUP backup root not configured"))?;
    if root.cluster_id != self.backend.cluster_id()
      || root.keyspace_id != self.backend.keyspace_id()
    {
      return Err(Error::PermissionDenied);
    }
    let prev = if req.incremental {
      let parent_epoch = req
        .parent_root_epoch
        .or(root.parent_root_epoch)
        .ok_or(Error::Corrupt("backup root parent epoch missing"))?;
      if root.parent_root_epoch != Some(parent_epoch) {
        return Err(Error::Corrupt("backup root parent epoch mismatch"));
      }
      let prev = self.prev_backup_root.clone();
      if let Some(prev) = prev.as_ref()
        && prev.root_epoch != parent_epoch
      {
        return Err(Error::Corrupt("backup root parent epoch mismatch"));
      }
      prev
    } else {
      None
    };
    let export = export_backup_root(&root, prev.as_ref())?;
    let root_epoch = export.root.root_epoch.to_string().into_bytes();
    let read_ts = export.root.consistent_read_ts.to_string().into_bytes();
    let shard_cnt = export.root.shard_li.len().to_string().into_bytes();
    let obj_cnt = export.export_obj_li.len().to_string().into_bytes();
    let manifest = req.manifest.then_some(export.encoded);
    self.row_li = vec![vec![
      Some(root_epoch),
      Some(read_ts),
      Some(shard_cnt),
      Some(obj_cnt),
      manifest,
    ]];
    Ok(())
  }

  /// Builds one row set outcome over the payload rows set by the command.
  fn row_set<'a>(
    &'a self,
    col_li: Vec<FieldDescription<'a>>,
    tag: &'static str,
  ) -> ReplOutcome<'a, PgReplStream<B>> {
    let row_li = self
      .row_li
      .iter()
      .map(|row| {
        Cow::Owned(
          row
            .iter()
            .map(|value| value.as_ref().map(Vec::as_slice))
            .collect(),
        )
      })
      .collect();
    ReplOutcome::RowSet {
      col_li,
      row_li,
      tag,
    }
  }
}

impl<B: ReplBackend + 'static> ReplHandlerSpi for PgReplService<B> {
  type Stream = PgReplStream<B>;

  async fn cleanup(&mut self) {
    self.last_cleanup_err = self.cleanup_temporary_slot_li().await.err();
  }

  fn has_temporary_slot(&self) -> bool {
    !self.temporary_slot_li.is_empty()
  }

  async fn handle_command<'s>(
    &'s mut self,
    session: &SessionIdentity,
    cmd: &str,
    _timeout: anydb_base::TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
    if !session.can_replicate && !session.is_superuser {
      return Err(Box::new(PgDiag::from(Error::PermissionDenied)));
    }
    if session.tenant_id.get() != self.cfg.org_id.get()
      || session.db_id.get() != self.cfg.db_id.get()
    {
      return Err(Box::new(PgDiag::from(Error::PermissionDenied)));
    }
    match parse(cmd).map_err(|err| Box::new(PgDiag::from(err)))? {
      ReplCommand::IdentifySystem => {
        self
          .identify_system()
          .await
          .map_err(|err| Box::new(PgDiag::from(err)))?;
        Ok(self.row_set(
          vec![
            text_column("systemid"),
            typed_column("timeline", SqlType::Int4),
            typed_column("xlogpos", SqlType::PgLsn),
            text_column("dbname"),
          ],
          "IDENTIFY_SYSTEM",
        ))
      }
      ReplCommand::TimelineHistory { timeline } => {
        self
          .timeline_history(timeline)
          .map_err(|err| Box::new(PgDiag::from(err)))?;
        Ok(self.row_set(
          vec![text_column("filename"), bytea_column("content")],
          "TIMELINE_HISTORY",
        ))
      }
      ReplCommand::CreateSlot(req) => {
        self
          .create_slot(&req)
          .await
          .map_err(|err| Box::new(PgDiag::from(err)))?;
        Ok(self.row_set(
          vec![
            text_column("slot_name"),
            typed_column("consistent_point", SqlType::PgLsn),
            text_column("snapshot_name"),
            text_column("output_plugin"),
          ],
          "CREATE_REPLICATION_SLOT",
        ))
      }
      ReplCommand::DropSlot { name, wait } => {
        self
          .drop_slot(name.as_ref(), wait)
          .await
          .map_err(|err| Box::new(PgDiag::from(err)))?;
        Ok(ReplOutcome::Done {
          tag: "DROP_REPLICATION_SLOT",
        })
      }
      ReplCommand::ReadSlot { name } => {
        self
          .read_slot(name.as_ref())
          .await
          .map_err(|err| Box::new(PgDiag::from(err)))?;
        Ok(self.row_set(
          vec![
            text_column("slot_type"),
            typed_column("restart_lsn", SqlType::PgLsn),
            typed_column("restart_tli", SqlType::Int4),
            text_column("snapshot_name"),
          ],
          "READ_REPLICATION_SLOT",
        ))
      }
      ReplCommand::StartReplication(req) => {
        let stream = self
          .start_replication(&req)
          .await
          .map_err(|err| Box::new(PgDiag::from(err)))?;
        Ok(ReplOutcome::Stream(stream))
      }
      ReplCommand::BaseBackup(req) => {
        self
          .base_backup(&req)
          .map_err(|err| Box::new(PgDiag::from(err)))?;
        Ok(self.row_set(
          vec![
            typed_column("root_epoch", SqlType::Int8),
            typed_column("consistent_read_ts", SqlType::Int8),
            typed_column("shard_cnt", SqlType::Int4),
            typed_column("export_obj_cnt", SqlType::Int4),
            bytea_column("manifest"),
          ],
          "BASE_BACKUP",
        ))
      }
    }
  }
}

/// Text `RowDescription` column.
fn text_column(name: &str) -> FieldDescription<'_> {
  FieldDescription::new(name, SqlType::Text, FormatCode::Text)
}

/// Text-format `RowDescription` column of an explicit type.
fn typed_column(name: &str, sql_type: SqlType) -> FieldDescription<'_> {
  FieldDescription::new(name, sql_type, FormatCode::Text)
}

/// Binary `bytea` `RowDescription` column.
fn bytea_column(name: &str) -> FieldDescription<'_> {
  FieldDescription::new(name, SqlType::Bytea, FormatCode::Binary)
}

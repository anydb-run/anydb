//! Replication command handler exposed through `pg/proto`.
//!
//! [`PgReplService`] implements [`ReplHandlerSpi`] for any [`ReplBackend`]. It
//! owns no socket: `pg/server` keeps the connection, routes a simple-query frame
//! either to SQL or here, and feeds later `CopyData` frames to the stream this
//! module returns.

use std::borrow::Cow;

use anydb_base::SqlType;
use anydb_engine_spi::SessionIdentity;
use anydb_pg_err::PgDiag;
use anydb_pg_proto::{
  FieldDescription, FormatCode, PgOutputVersion, PgResult, ReplHandlerSpi, ReplOutcome,
};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

use crate::{
  backend::{ReplBackend, ReplConfig},
  command::{CreateSlotReq, ReplCommand, StartReplReq, parse},
  error::{Error, Result},
  lsn::{LsnTsoCodec, lsn_text, now_stamp, system_id},
  publisher::{PgReplStream, StreamSetup},
  slot::{SlotState, safe_point, service_id, slot_key},
  snapshot::{SnapshotAction, SnapshotRecord, snapshot_key},
};

/// Number of optimistic lease attempts before reporting contention.
const LEASE_ATTEMPT_CNT: usize = 4;

/// Replication command handler for one database.
pub struct PgReplService<B: ReplBackend> {
  backend: B,
  cfg: ReplConfig,
  slot_map: HashMap<u64, SlotState>,
  row_li: Vec<Vec<Option<Vec<u8>>>>,
}

impl<B: ReplBackend> PgReplService<B> {
  /// Creates a handler bound to one backend and database.
  #[must_use]
  pub fn new(backend: B, cfg: ReplConfig) -> Self {
    Self {
      backend,
      cfg,
      slot_map: HashMap::new(),
      row_li: Vec::new(),
    }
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

  /// Asserts that the current TSO still fits the 59-bit LSN window.
  pub fn assert_startup(&self) -> Result<()> {
    LsnTsoCodec::assert_commit_ts(self.backend.current_tso()).map(|_| ())
  }

  /// Loads one slot from `SYS_REPL_SLOT`.
  async fn load_slot(&mut self, name: &str) -> Result<SlotState> {
    let key = slot_key(self.cfg.tenant_id.get(), self.cfg.db_id.get(), name);
    let raw = self.backend.get(&key).await?;
    let Some(raw) = raw else {
      return Err(Error::SlotMissing(name.to_owned()));
    };
    let state = SlotState::decode(&raw)?;
    self.slot_map.insert(state.slot_id, state.clone());
    Ok(state)
  }

  /// Handles `IDENTIFY_SYSTEM`.
  fn identify_system(&mut self) {
    let identity = system_id(self.backend.cluster_id(), self.backend.keyspace_id());
    let xlogpos = lsn_text(self.backend.current_lsn());
    self.row_li = vec![vec![
      Some(identity.to_string().into_bytes()),
      Some(self.cfg.timeline.to_string().into_bytes()),
      Some(xlogpos.into_bytes()),
      Some(self.cfg.db_name.clone().into_bytes()),
    ]];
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
    if !req.plugin.eq_ignore_ascii_case("pgoutput") {
      return Err(Error::Unsupported("output plugin"));
    }
    if req.name.is_empty() {
      return Err(Error::Syntax("empty slot name".into()));
    }
    let now = now_stamp();
    let key = slot_key(self.cfg.tenant_id.get(), self.cfg.db_id.get(), req.name);
    let snapshot_ts = match req.option.snapshot {
      SnapshotAction::Nothing => 0,
      SnapshotAction::Export | SnapshotAction::Use => self.backend.current_tso(),
    };
    // A fresh slot always starts at its own snapshot position. Reusing an old
    // slot position here would make the initial COPY skip rows that changed
    // between the two exports.
    let mut state = SlotState::new(req.name, req.plugin, self.backend.current_lsn());
    state.acquire(self.cfg.owner_id, now, self.cfg.lease_ttl_us)?;
    // Creation only assigns the first epoch; the lease stays free so another
    // `SO_REUSEPORT` core can claim the slot on `START_REPLICATION` or
    // `DROP_REPLICATION_SLOT`. `SnapshotRecord.owner_lease` still records
    // epoch 1 below.
    state.release();
    state.two_phase = req.option.two_phase;
    state.failover = req.option.failover;
    state.temporary = req.temporary;
    let consistent_ts = if snapshot_ts == 0 {
      self.backend.current_tso()
    } else {
      snapshot_ts
    };
    state.snapshot_ts = snapshot_ts;
    state.confirmed_commit_ts = consistent_ts;
    state.confirmed_flush_lsn = LsnTsoCodec::commit_lsn(consistent_ts);
    state.restart_lsn = state.confirmed_flush_lsn;

    let encoded = state.encode();
    if !self.backend.compare_and_put(&key, None, &encoded).await? {
      return Err(Error::SlotExists(req.name.to_owned()));
    }
    self.slot_map.insert(state.slot_id, state.clone());

    let snapshot_name = if snapshot_ts == 0 {
      None
    } else {
      let record = SnapshotRecord::new(
        req.name,
        snapshot_ts,
        state.lease_epoch,
        now.saturating_add(self.cfg.snapshot_ttl_us),
        self.cfg.db_id.get(),
      );
      let snapshot = snapshot_key(self.cfg.tenant_id.get(), self.cfg.db_id.get(), req.name);
      self.backend.put(&snapshot, &record.encode()).await?;
      // Pin the exported snapshot against PD GC until the record expires or a
      // subscriber acknowledgement advances the slot.
      let ttl_s = (self.cfg.snapshot_ttl_us / 1_000_000).min(i64::MAX as u64) as i64;
      self
        .backend
        .update_service_safe_point(
          &service_id(self.backend.keyspace_id(), state.slot_id),
          safe_point(snapshot_ts),
          ttl_s,
        )
        .await?;
      Some(req.name.to_owned())
    };

    let consistent_point = lsn_text(state.confirmed_flush_lsn);
    let snapshot_payload = snapshot_name.map(String::into_bytes);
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
    self.row_li = vec![vec![
      Some(b"logical".to_vec()),
      Some(lsn_text(state.restart_lsn).into_bytes()),
      Some(self.cfg.timeline.to_string().into_bytes()),
    ]];
    Ok(())
  }

  /// Handles `DROP_REPLICATION_SLOT`.
  async fn drop_slot(&mut self, name: &str) -> Result<()> {
    let state = self.load_slot(name).await?;
    let now = now_stamp();
    if state.is_live(now) && state.lease_owner != self.cfg.owner_id {
      return Err(Error::SlotInUse(state.name.clone()));
    }
    let key = slot_key(self.cfg.tenant_id.get(), self.cfg.db_id.get(), &state.name);
    self.backend.delete(&key).await?;
    let snapshot = snapshot_key(self.cfg.tenant_id.get(), self.cfg.db_id.get(), &state.name);
    self.backend.delete(&snapshot).await?;
    self.slot_map.remove(&state.slot_id);
    Ok(())
  }

  /// Handles `START_REPLICATION ... LOGICAL`.
  async fn start_replication(&mut self, req: &StartReplReq<'_>) -> Result<PgReplStream<B>> {
    let name = req
      .slot_name
      .ok_or_else(|| Error::Syntax("START_REPLICATION requires SLOT".into()))?;
    let publication_oid_li = self
      .backend
      .publication_oid_li(
        &req
          .option
          .publication_li
          .iter()
          .map(|name| name.as_ref().to_owned())
          .collect::<Vec<_>>(),
      )
      .await?;
    let version = req.option.proto_version;
    // `pgoutput` gates each optional message family on the negotiated version.
    // Validate before taking the lease so a rejected command never pins a slot.
    if req.option.streaming && version < PgOutputVersion::V2 {
      return Err(Error::Protocol(
        "streaming requires pgoutput protocol version 2 or higher".into(),
      ));
    }
    if req.option.two_phase && version < PgOutputVersion::V3 {
      return Err(Error::Protocol(
        "two_phase requires pgoutput protocol version 3 or higher".into(),
      ));
    }
    let key = slot_key(self.cfg.tenant_id.get(), self.cfg.db_id.get(), name);
    let mut acquired = None;
    for _ in 0..LEASE_ATTEMPT_CNT {
      let mut state = self.load_slot(name).await?;
      if req.option.two_phase && !state.two_phase {
        return Err(Error::Protocol(
          "two_phase requires a replication slot created with two_phase enabled".into(),
        ));
      }
      let now = now_stamp();
      if state.is_live(now) && state.lease_owner != self.cfg.owner_id {
        return Err(Error::SlotInUse(name.to_owned()));
      }
      let expected = state.encode();
      // Every START takes a new epoch, which fences a stream left behind by an
      // earlier connection even when the same worker owns the slot.
      state.acquire(self.cfg.owner_id, now, self.cfg.lease_ttl_us)?;
      let encoded = state.encode();
      if self
        .backend
        .compare_and_put(&key, Some(&expected), &encoded)
        .await?
      {
        self.slot_map.insert(state.slot_id, state.clone());
        acquired = Some(state);
        break;
      }
    }
    let state =
      acquired.ok_or_else(|| Error::Backend("replication slot lease contention".into()))?;
    let setup = StreamSetup {
      version,
      origin: req.option.origin,
      publication_oid_li,
      binary: req.option.binary,
      streaming: req.option.streaming,
      two_phase: req.option.two_phase,
      logical_message: req.option.logical_message,
    };
    Ok(PgReplStream::new(
      self.backend.clone(),
      self.cfg.clone(),
      state,
      setup,
    ))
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

impl<B: ReplBackend> ReplHandlerSpi for PgReplService<B> {
  type Stream = PgReplStream<B>;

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
    if session.tenant_id != self.cfg.tenant_id || session.db_id != self.cfg.db_id {
      return Err(Box::new(PgDiag::from(Error::PermissionDenied)));
    }
    match parse(cmd).map_err(|err| Box::new(PgDiag::from(err)))? {
      ReplCommand::IdentifySystem => {
        self.identify_system();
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
      ReplCommand::DropSlot { name, .. } => {
        self
          .drop_slot(name)
          .await
          .map_err(|err| Box::new(PgDiag::from(err)))?;
        Ok(ReplOutcome::Done {
          tag: "DROP_REPLICATION_SLOT",
        })
      }
      ReplCommand::ReadSlot { name } => {
        self
          .read_slot(name)
          .await
          .map_err(|err| Box::new(PgDiag::from(err)))?;
        Ok(self.row_set(
          vec![
            text_column("slot_type"),
            typed_column("restart_lsn", SqlType::PgLsn),
            typed_column("restart_tli", SqlType::Int4),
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

impl<B: ReplBackend> PgReplService<B> {
  /// PD service identifier used by the slot safe point.
  #[must_use]
  pub fn slot_service_id(&self, slot: &SlotState) -> String {
    service_id(self.backend.keyspace_id(), slot.slot_id)
  }
}

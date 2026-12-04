//! Inbound subscriber: standard PostgreSQL 19 `pgoutput` to TiKV.
//!
//! The subscriber dials a PostgreSQL publisher through [`PgReplClient`],
//! performs `IDENTIFY_SYSTEM`, creates the slot, streams the initial `COPY`,
//! and then applies `pgoutput` v1-v4 messages. Every write reaches the sink with
//! `txn_source = REPL_INBOUND_SOURCE` so the outbound CDC feeds can filter
//! the echo, and `session_replication_role` is switched to `replica` before
//! the first row is applied.

use core::{future::Future, str::FromStr};

use anydb_base::{EngineKind, Oid, OwnedDatum, SqlType, Tso};
use anydb_engine_spi::{CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, ReplSourceSpi};
use anydb_pg_err::OidMap;
use anydb_pg_net::{Error as NetError, OwnedReplMsg, PgReplClient, ReplCfg};
use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, DecodeBuf, DynamicOidMap, OldTuple, PgLsn, PgOutputColumn, PgOutputMsg,
  PgOutputVersion, ReplMsg, TupleData, TupleValue, decode_pg_array_binary_with,
  decode_pg_array_text,
};
use hio::{Either, select, tls::TlsConnector};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{Error, Result},
  lsn::{LsnTsoCodec, lsn_text},
  source::{PgReplSource, REPL_INBOUND_SOURCE, REPL_SOURCE_TAG},
};

/// Whether a publisher rejection reports that it requires TLS.
fn reports_tls_required(message: &str) -> bool {
  ["SSL", "ssl", "TLS", "tls"]
    .iter()
    .any(|hint| message.contains(hint))
}

/// Wire character of `REPLICA IDENTITY FULL`.
const REPLICA_IDENTITY_FULL: u8 = b'f';

/// PostgreSQL `sslmode` setting of a subscription connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SslMode {
  /// Never negotiate TLS.
  Disable,
  /// Use TLS when the connection succeeds, otherwise plaintext.
  Allow,
  /// Prefer TLS, falling back to plaintext.
  #[default]
  Prefer,
  /// Require TLS without a certificate check.
  Require,
  /// Require TLS and verify the certificate authority.
  VerifyCa,
  /// Require TLS and verify the authority and host name.
  VerifyFull,
}

impl SslMode {
  /// Whether a usable connector is mandatory.
  #[inline]
  pub const fn requires_tls(self) -> bool {
    matches!(self, Self::Require | Self::VerifyCa | Self::VerifyFull)
  }

  /// Whether a plaintext fallback is acceptable.
  #[inline]
  pub const fn allows_plaintext(self) -> bool {
    matches!(self, Self::Allow | Self::Prefer)
  }

  /// Wire spelling used in connection strings.
  #[inline]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Disable => "disable",
      Self::Allow => "allow",
      Self::Prefer => "prefer",
      Self::Require => "require",
      Self::VerifyCa => "verify-ca",
      Self::VerifyFull => "verify-full",
    }
  }
}

impl FromStr for SslMode {
  type Err = Error;

  fn from_str(text: &str) -> Result<Self> {
    match text.trim().to_ascii_lowercase().as_str() {
      "disable" => Ok(Self::Disable),
      "allow" => Ok(Self::Allow),
      "prefer" => Ok(Self::Prefer),
      "require" => Ok(Self::Require),
      "verify-ca" => Ok(Self::VerifyCa),
      "verify-full" => Ok(Self::VerifyFull),
      _ => Err(Error::Syntax(format!("unknown sslmode {text}"))),
    }
  }
}

/// Connection settings of one subscription.
#[derive(Clone)]
pub struct SubscriberCfg {
  /// Publisher host.
  pub host: String,
  /// Publisher port.
  pub port: u16,
  /// Login role.
  pub user: String,
  /// Publisher database.
  pub database: String,
  /// Login password.
  pub password: String,
  /// Reported `application_name`.
  pub application_name: Option<String>,
  /// TLS policy.
  pub ssl_mode: SslMode,
  /// TLS connector for every mode except `disable`.
  pub tls: Option<TlsConnector>,
  /// Certificate host name override.
  pub server_name: Option<String>,
  /// Slot to create or reuse.
  pub slot_name: String,
  /// Negotiated `pgoutput` version.
  pub proto_version: PgOutputVersion,
  /// Publications to replicate.
  pub publication_li: Vec<String>,
  /// Whether `START_REPLICATION` and initial `COPY` negotiate binary format.
  pub binary: bool,
}

impl SubscriberCfg {
  /// Builds a plaintext configuration.
  #[must_use]
  pub fn new(
    host: &str,
    port: u16,
    user: &str,
    database: &str,
    password: &str,
    slot_name: &str,
  ) -> Self {
    Self {
      host: host.to_owned(),
      port,
      user: user.to_owned(),
      database: database.to_owned(),
      password: password.to_owned(),
      application_name: Some("anydb".into()),
      ssl_mode: SslMode::Prefer,
      tls: None,
      server_name: None,
      slot_name: slot_name.to_owned(),
      proto_version: PgOutputVersion::V4,
      publication_li: Vec::new(),
      binary: false,
    }
  }

  /// Validates the TLS policy and materializes the client configuration.
  ///
  /// `prefer`, `require`, `verify-ca` and `verify-full` dial TLS first;
  /// `allow` starts in plaintext, as libpq does.
  fn repl_cfg(&self) -> Result<ReplCfg> {
    let use_tls = matches!(
      self.ssl_mode,
      SslMode::Prefer | SslMode::Require | SslMode::VerifyCa | SslMode::VerifyFull
    );
    self.repl_cfg_with(use_tls)
  }

  /// Whether a failed first dial should be retried with a TLS connector.
  ///
  /// `allow` starts in plaintext, so a publisher that rejects plaintext must be
  /// retried over TLS. `prefer` starts over TLS, so a publisher that declines
  /// the upgrade falls back to plaintext. Every other mode has no fallback.
  #[must_use]
  pub fn tls_retry_use_tls(&self, error: &NetError) -> Option<bool> {
    let tls_required = match error {
      NetError::TlsRequired => true,
      // A plaintext startup rejected by `hostssl` arrives as the server's
      // `ErrorResponse`, not as `TlsRequired`.
      NetError::ReplRejected(message) => reports_tls_required(message),
      _ => false,
    };
    if !tls_required {
      return None;
    }
    match self.ssl_mode {
      SslMode::Allow => Some(true),
      SslMode::Prefer => Some(false),
      SslMode::Disable | SslMode::Require | SslMode::VerifyCa | SslMode::VerifyFull => None,
    }
  }

  /// Materializes the configuration with or without a TLS connector.
  fn repl_cfg_with(&self, use_tls: bool) -> Result<ReplCfg> {
    if use_tls && self.ssl_mode.requires_tls() && self.tls.is_none() {
      return Err(Error::Protocol(format!(
        "sslmode={} requires a TLS connector",
        self.ssl_mode.as_str()
      )));
    }
    let mut cfg = ReplCfg::new(
      self.host.as_str(),
      self.port,
      self.user.as_str(),
      self.database.as_str(),
      self.password.as_str(),
    );
    if let Some(name) = self.application_name.as_deref() {
      cfg = cfg.with_application_name(name);
    }
    if use_tls
      && self.ssl_mode != SslMode::Disable
      && let Some(connector) = self.tls.clone()
    {
      cfg = cfg.with_tls(connector);
    }
    if let Some(name) = self.server_name.as_deref() {
      cfg = cfg.with_server_name(name);
    }
    Ok(cfg)
  }
}

/// One column of a `Relation` message received from the publisher.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboundColumn {
  /// Column name.
  pub name: String,
  /// `pgoutput` column flag, `0x01` for a replica-identity key.
  pub flag: u8,
  /// Publisher type OID.
  pub remote_oid: u32,
  /// Type modifier.
  pub type_modifier: i32,
  /// Local type resolved from a builtin OID or a preceding `Type` message.
  pub sql_type: Option<SqlType>,
  /// Element type when `sql_type` is `SqlType::AnyArray`.
  pub elem_type: Option<SqlType>,
}

/// One relation registered by a `Relation` message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboundRelation {
  /// Relation OID.
  pub rel_id: u32,
  /// Schema name.
  pub nspname: String,
  /// Relation name.
  pub relname: String,
  /// Replica identity character.
  pub replica_identity: u8,
  /// Columns in wire order.
  pub col_li: Vec<InboundColumn>,
}

impl InboundRelation {
  /// Identity columns in wire order.
  ///
  /// `REPLICA IDENTITY FULL` marks no individual column as a key, so every
  /// column is part of the identity in that mode.
  #[must_use]
  pub fn key_index_li(&self) -> Vec<usize> {
    if self.replica_identity == REPLICA_IDENTITY_FULL {
      return (0..self.col_li.len()).collect();
    }
    self
      .col_li
      .iter()
      .enumerate()
      .filter(|(_, column)| column.flag & COLUMN_FLAG_PART_OF_KEY != 0)
      .map(|(index, _)| index)
      .collect()
  }
}

/// One decoded tuple value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundValue {
  /// SQL `NULL`.
  Null,
  /// Unchanged TOAST column (`'u'`).
  Toast,
  /// Text or binary payload with explicit format flag.
  Payload {
    /// `true` when sent in wire binary (`'b'`), `false` when text (`'t'`).
    binary: bool,
    /// Raw payload bytes.
    data: Vec<u8>,
  },
}

/// One row ready for the apply hook.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InboundRow {
  /// Values in relation column order.
  pub value_li: Vec<Option<Vec<u8>>>,
  /// Per-column format flag (`true` = binary, `false` = text).
  pub binary_li: Vec<bool>,
}

impl InboundRow {
  /// Whether column `index` carries wire binary bytes (`false` = text).
  #[inline]
  pub fn is_binary(&self, index: usize) -> bool {
    self.binary_li.get(index).copied().unwrap_or(false)
  }
}

/// Consumer of decoded changes.
///
/// An implementation writes each change as one TiKV transaction with
/// `TxnCfg::txn_source = REPL_INBOUND_SOURCE`.
pub trait InboundSink {
  /// Starts one inbound transaction tagged with `txn_source`.
  ///
  /// The engine always passes [`REPL_INBOUND_SOURCE`]; a sink that ignores it
  /// would let the outbound CDC feeds echo writes back to the publisher.
  fn begin(&mut self, txn_source: u64) -> impl Future<Output = Result<()>>;

  /// Commits the current transaction.
  fn commit(&mut self) -> impl Future<Output = Result<()>>;

  /// Rolls back the current transaction.
  fn abort(&mut self) -> impl Future<Output = Result<()>>;

  /// Learns a relation descriptor.
  fn relation(&mut self, relation: &InboundRelation) -> impl Future<Output = Result<()>>;

  /// Inserts one row.
  fn insert(
    &mut self,
    relation: &InboundRelation,
    row: &InboundRow,
  ) -> impl Future<Output = Result<()>>;

  /// Updates one row.
  fn update(
    &mut self,
    relation: &InboundRelation,
    old: Option<&InboundRow>,
    row: &InboundRow,
  ) -> impl Future<Output = Result<()>>;

  /// Deletes one row.
  ///
  /// `key` holds only the replica-identity columns, in
  /// [`InboundRelation::key_index_li`] order; with `REPLICA IDENTITY FULL`
  /// that is the whole row.
  fn delete(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
  ) -> impl Future<Output = Result<()>>;

  /// Truncates relations.
  fn truncate(&mut self, rel_id_li: &[u32], option: u8) -> impl Future<Output = Result<()>>;

  /// Reads the current row selected by `key`, used to preserve `'u'` columns.
  ///
  /// `key` holds only the replica-identity columns, in
  /// [`InboundRelation::key_index_li`] order; with `REPLICA IDENTITY FULL`
  /// that is the whole row. The returned row must be full relation width.
  fn read_row(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
  ) -> impl Future<Output = Result<Option<InboundRow>>>;

  /// Applies one row of the initial `COPY` stream.
  fn copy_row(&mut self, raw: &[u8]) -> impl Future<Output = Result<()>>;

  /// Sets `session_replication_role = replica`.
  fn set_session_replication_role(&mut self, replica: bool) -> impl Future<Output = Result<()>>;

  /// Prepares a two-phase transaction.
  fn prepare(&mut self, _xid: u32, _gid: &str) -> impl Future<Output = Result<()>> {
    async { Ok::<(), Error>(()) }
  }

  /// Commits a prepared transaction.
  fn commit_prepared(&mut self, _xid: u32, _gid: &str) -> impl Future<Output = Result<()>> {
    async { Ok::<(), Error>(()) }
  }

  /// Rolls back a prepared transaction.
  fn rollback_prepared(&mut self, _xid: u32, _gid: &str) -> impl Future<Output = Result<()>> {
    async { Ok::<(), Error>(()) }
  }
}

/// Decoding state shared by a live subscriber and its unit tests.
pub struct InboundState {
  version: PgOutputVersion,
  relation_map: HashMap<u32, InboundRelation>,
  oid_map: DynamicOidMap,
  applied_lsn: u64,
  streaming_xid: Option<u32>,
  last_origin: Option<(u64, String)>,
}

impl InboundState {
  /// Creates empty decoding state.
  #[must_use]
  pub fn new(version: PgOutputVersion) -> Self {
    Self {
      version,
      relation_map: HashMap::new(),
      oid_map: DynamicOidMap::new(),
      applied_lsn: 0,
      streaming_xid: None,
      last_origin: None,
    }
  }

  /// Most recent replication `Origin` record received by this subscriber.
  #[inline]
  pub fn last_origin(&self) -> Option<(u64, &str)> {
    self
      .last_origin
      .as_ref()
      .map(|(lsn, name)| (*lsn, name.as_str()))
  }

  /// Last commit LSN applied successfully.
  #[inline]
  pub const fn applied_lsn(&self) -> u64 {
    self.applied_lsn
  }

  /// Dynamic extension OID registry learned from `Type ('Y')` or `pg_type`.
  #[inline]
  pub const fn oid_map(&self) -> &DynamicOidMap {
    &self.oid_map
  }

  /// Seeds the resume position, for example from `confirmed_flush_lsn`.
  #[inline]
  pub fn set_applied_lsn(&mut self, lsn: u64) {
    self.applied_lsn = lsn;
  }

  /// Creates decoding state resumed at `lsn`.
  #[must_use]
  pub fn with_applied_lsn(version: PgOutputVersion, lsn: u64) -> Self {
    let mut state = Self::new(version);
    state.applied_lsn = lsn;
    state
  }

  /// Registered relation, if any.
  #[inline]
  pub fn relation(&self, rel_id: u32) -> Option<&InboundRelation> {
    self.relation_map.get(&rel_id)
  }

  /// Applies one `pgoutput` message with the default replica source tag.
  pub async fn apply<S: InboundSink>(&mut self, raw: &[u8], sink: &mut S) -> Result<()> {
    self.apply_with_tag(raw, sink, REPL_SOURCE_TAG).await
  }

  /// Applies one `pgoutput` message, tagging every write with `tag`.
  pub async fn apply_with_tag<S: InboundSink>(
    &mut self,
    raw: &[u8],
    sink: &mut S,
    tag: u8,
  ) -> Result<()> {
    let txn_source = u64::from(tag);
    let message = PgOutputMsg::parse_in_stream(self.version, self.streaming_xid.is_some(), raw)
      .map_err(|err| Error::Protocol(err.to_string()))?;
    match message {
      PgOutputMsg::Begin { .. } => {
        sink.begin(txn_source).await?;
      }
      PgOutputMsg::Commit {
        commit_lsn,
        end_lsn,
        ..
      } => {
        sink.commit().await?;
        self.applied_lsn = end_lsn.max(commit_lsn);
      }
      PgOutputMsg::Origin { origin_lsn, name } => {
        self.last_origin = Some((origin_lsn, name.to_owned()));
      }
      PgOutputMsg::Message { .. } => {
        // Logical decoding messages carry application data the sink does not
        // subscribe to; consuming them keeps the stream positioned correctly.
      }
      PgOutputMsg::Type {
        remote_oid,
        typname,
        ..
      } => {
        self.oid_map.learn(remote_oid, typname);
      }
      PgOutputMsg::Relation {
        rel_id,
        nspname,
        relname,
        replica_identity,
        col_li,
        ..
      } => {
        let relation = self.build_relation(rel_id, nspname, relname, replica_identity, &col_li);
        self.relation_map.insert(rel_id, relation.clone());
        sink.relation(&relation).await?;
      }
      PgOutputMsg::Insert { rel_id, tuple } => {
        let relation = self.require_relation(rel_id)?;
        check_width(relation, &tuple)?;
        let row = row_from_tuple(&tuple)?;
        sink.insert(relation, &row).await?;
      }
      PgOutputMsg::Update { rel_id, old, tuple } => {
        let relation = self.require_relation(rel_id)?;
        check_width(relation, &tuple)?;
        let old_row = old.as_ref().map(old_row).transpose()?;
        // The sink always receives a key-only row, whether the publisher sent
        // an old tuple or the key has to be extracted from the new one.
        let key = match old_row.as_ref() {
          Some(row) => key_row_from_row(relation, row)?,
          None => key_row(relation, &tuple_value_li(&tuple))?,
        };
        let row = self.merge_toast(relation, &tuple, &key, sink).await?;
        sink.update(relation, old_row.as_ref(), &row).await?;
      }
      PgOutputMsg::Delete { rel_id, old } => {
        let relation = self.require_relation(rel_id)?;
        let full = old_row(&old)?;
        let key = key_row_from_row(relation, &full)?;
        sink.delete(relation, &key).await?;
      }
      PgOutputMsg::Truncate { rel_id_li, opt, .. } => {
        sink.truncate(&rel_id_li, opt).await?;
      }
      PgOutputMsg::StreamAbort { subxid, .. } => {
        // A subtransaction abort must not roll back the top-level sink
        // transaction. Streaming is not negotiated by `start_replication`
        // today, so this branch is defensive.
        if subxid == 0 {
          sink.abort().await?;
        }
      }
      PgOutputMsg::StreamStart { xid, .. } => {
        self.streaming_xid = Some(xid);
        sink.begin(txn_source).await?;
      }
      PgOutputMsg::StreamStop => {
        // The transaction boundary arrives as `StreamCommit`.
        self.streaming_xid = None;
      }
      PgOutputMsg::StreamCommit { end_lsn, .. } => {
        self.streaming_xid = None;
        sink.commit().await?;
        self.applied_lsn = end_lsn;
      }
      // `BeginPrepare` opens the prepared transaction; `Prepare` closes it.
      PgOutputMsg::BeginPrepare { .. } => {
        sink.begin(txn_source).await?;
      }
      PgOutputMsg::Prepare { xid, gid, .. } | PgOutputMsg::StreamPrepare { xid, gid, .. } => {
        sink.prepare(xid, gid).await?;
      }
      PgOutputMsg::CommitPrepared {
        xid, gid, end_lsn, ..
      } => {
        sink.commit_prepared(xid, gid).await?;
        self.applied_lsn = end_lsn;
      }
      PgOutputMsg::RollbackPrepared {
        xid,
        gid,
        rollback_end_lsn,
        ..
      } => {
        sink.rollback_prepared(xid, gid).await?;
        self.applied_lsn = rollback_end_lsn;
      }
    }
    Ok(())
  }

  /// Builds a relation descriptor, resolving each column type.
  ///
  /// Checks dynamic extension mappings learned from `Type ('Y')` or `pg_type`
  /// **before** static [`OidMap`] constants so a remote PostgreSQL cluster's
  /// dynamic OIDs can never collide with `OidMap::EXT_BASE`.
  fn build_relation(
    &self,
    rel_id: u32,
    nspname: &str,
    relname: &str,
    replica_identity: u8,
    col_li: &[PgOutputColumn<'_>],
  ) -> InboundRelation {
    InboundRelation {
      rel_id,
      nspname: nspname.to_owned(),
      relname: relname.to_owned(),
      replica_identity,
      col_li: col_li
        .iter()
        .map(|column| {
          let (sql_type, elem_type) = resolve_wire_type(&self.oid_map, column.data_type);
          InboundColumn {
            name: column.name.to_owned(),
            flag: column.flag,
            remote_oid: column.data_type,
            type_modifier: column.type_modifier,
            sql_type,
            elem_type,
          }
        })
        .collect(),
    }
  }

  /// Resolves a registered relation or reports a protocol failure.
  fn require_relation(&self, rel_id: u32) -> Result<&InboundRelation> {
    self
      .relation_map
      .get(&rel_id)
      .ok_or_else(|| Error::Protocol(format!("no Relation message for relation {rel_id}")))
  }

  /// Replaces every `'u'` TOAST column with the value already stored in TiKV.
  async fn merge_toast<S: InboundSink>(
    &self,
    relation: &InboundRelation,
    tuple: &TupleData<'_>,
    key: &InboundRow,
    sink: &mut S,
  ) -> Result<InboundRow> {
    let mut value_li = tuple_value_li(tuple);
    if !value_li
      .iter()
      .any(|value| matches!(value, InboundValue::Toast))
    {
      return row_from_values(value_li);
    }
    let existing = sink.read_row(relation, key).await?.ok_or_else(|| {
      Error::Hook(format!(
        "cannot preserve unchanged TOAST columns of {}.{}: row missing",
        relation.nspname, relation.relname
      ))
    })?;
    if existing.value_li.len() != value_li.len() {
      return Err(Error::Protocol("existing row width mismatch".into()));
    }
    for (index, value) in value_li.iter_mut().enumerate() {
      if matches!(value, InboundValue::Toast) {
        *value = match existing.value_li.get(index) {
          Some(Some(raw)) => InboundValue::Payload {
            binary: existing.is_binary(index),
            data: raw.clone(),
          },
          _ => InboundValue::Null,
        };
      }
    }
    row_from_values(value_li)
  }
}

/// Live subscriber connection.
pub struct PgReplSubscriber {
  client: PgReplClient,
  cfg: SubscriberCfg,
  state: InboundState,
}

impl PgReplSubscriber {
  /// Last commit position applied by this subscriber.
  #[inline]
  pub const fn applied_lsn(&self) -> u64 {
    self.state.applied_lsn()
  }

  /// Seeds the position a later `start_replication` should resume from.
  #[inline]
  pub fn resume_from(&mut self, lsn: u64) {
    self.state.set_applied_lsn(lsn);
  }

  /// Borrows the decoder state.
  #[inline]
  pub const fn state(&self) -> &InboundState {
    &self.state
  }

  /// Borrows the dynamic extension OID map learned from `Type ('Y')` or `pg_type`.
  #[inline]
  pub const fn oid_map(&self) -> &DynamicOidMap {
    self.state.oid_map()
  }

  /// Dials and authenticates the publisher.
  pub async fn connect(cfg: SubscriberCfg) -> Result<Self> {
    let version = cfg.proto_version;
    let repl_cfg = cfg.repl_cfg()?;
    let client = match PgReplClient::connect(repl_cfg).await {
      Ok(client) => client,
      Err(err) => {
        // `allow` retries the rejected plaintext dial over TLS; `prefer`
        // retries a declined TLS upgrade in plaintext. An authentication
        // failure is never retried.
        let Some(use_tls) = cfg.tls_retry_use_tls(&err) else {
          return Err(Error::Backend(err.to_string()));
        };
        if use_tls && cfg.tls.is_none() {
          return Err(Error::Backend(err.to_string()));
        }
        PgReplClient::connect(cfg.repl_cfg_with(use_tls)?)
          .await
          .map_err(|err| Error::Backend(err.to_string()))?
      }
    };
    Ok(Self {
      client,
      cfg,
      state: InboundState::new(version),
    })
  }

  /// Publisher identity returned by `IDENTIFY_SYSTEM`.
  pub async fn identify_system(&mut self) -> Result<SystemIdentity> {
    let row_li = self.query("IDENTIFY_SYSTEM").await?;
    let row = row_li
      .first()
      .ok_or_else(|| Error::Protocol("IDENTIFY_SYSTEM returned no row".into()))?;
    let system_id = text(row.first().and_then(Option::as_deref), "systemid")?;
    let timeline = text(row.get(1).and_then(Option::as_deref), "timeline")?;
    let xlogpos = text(row.get(2).and_then(Option::as_deref), "xlogpos")?;
    let dbname = text(row.get(3).and_then(Option::as_deref), "dbname")?;
    Ok(SystemIdentity {
      system_id,
      timeline: timeline
        .parse()
        .map_err(|_| Error::Protocol("invalid timeline".into()))?,
      xlogpos: PgLsn::from_str(&xlogpos)
        .map_err(|_| Error::Protocol("invalid xlogpos".into()))?
        .as_u64(),
      dbname,
    })
  }

  /// Creates the logical slot and returns its consistent point.
  pub async fn create_replication_slot(&mut self) -> Result<SlotCreated> {
    let query = format!(
      "CREATE_REPLICATION_SLOT {} LOGICAL pgoutput (SNAPSHOT 'export')",
      quote_ident(&self.cfg.slot_name)
    );
    let row_li = self.query(&query).await?;
    let row = row_li
      .first()
      .ok_or_else(|| Error::Protocol("CREATE_REPLICATION_SLOT returned no row".into()))?;
    let consistent_point = text(row.get(1).and_then(Option::as_deref), "consistent_point")?;
    Ok(SlotCreated {
      slot_name: text(row.first().and_then(Option::as_deref), "slot_name")?,
      consistent_point: PgLsn::from_str(&consistent_point)
        .map_err(|_| Error::Protocol("invalid consistent_point".into()))?
        .as_u64(),
      snapshot_name: row
        .get(2)
        .and_then(Option::as_deref)
        .map(|raw| String::from_utf8_lossy(raw).into_owned()),
    })
  }

  /// Drops the logical slot.
  pub async fn drop_replication_slot(&mut self) -> Result<()> {
    let query = format!("DROP_REPLICATION_SLOT {}", quote_ident(&self.cfg.slot_name));
    self.query(&query).await.map(|_| ())
  }

  /// Streams one initial `COPY` query into `sink`.
  pub async fn copy_initial<S: InboundSink>(&mut self, query: &str, sink: &mut S) -> Result<()> {
    sink.set_session_replication_role(true).await?;
    let mut body = query.as_bytes().to_vec();
    body.push(0);
    self
      .client
      .stream_mut()
      .write_frame(b'Q', &body)
      .await
      .map_err(|err| Error::Backend(err.to_string()))?;
    self
      .client
      .flush()
      .await
      .map_err(|err| Error::Backend(err.to_string()))?;
    let mut err_msg: Option<String> = None;
    loop {
      let Some(frame) = self
        .client
        .stream_mut()
        .read_frame()
        .await
        .map_err(|err| Error::Backend(err.to_string()))?
      else {
        return Err(Error::Protocol("COPY stream ended unexpectedly".into()));
      };
      match frame.tag {
        b'd' if err_msg.is_none() => sink.copy_row(frame.body).await?,
        b'Z' => {
          return match err_msg {
            Some(msg) => Err(Error::Protocol(msg)),
            None => Ok(()),
          };
        }
        b'E' => err_msg = Some(error_text(frame.body)),
        _ => {}
      }
    }
  }

  /// Sends `START_REPLICATION ... LOGICAL` with `origin 'none'`.
  pub async fn start_replication(&mut self, start_lsn: u64) -> Result<()> {
    let publication = if self.cfg.publication_li.is_empty() {
      String::new()
    } else {
      let joined = self
        .cfg
        .publication_li
        .iter()
        .map(|name| quote_ident(name))
        .collect::<Vec<String>>()
        .join(",");
      let escaped = joined.replace('\'', "''");
      format!(", publication_names '{escaped}'")
    };
    let binary_opt = if self.cfg.binary {
      ", binary 'true'"
    } else {
      ""
    };
    let query = format!(
      "START_REPLICATION SLOT {} LOGICAL {} (proto_version '{}', origin 'none'{publication}{binary_opt})",
      quote_ident(&self.cfg.slot_name),
      lsn_text(start_lsn),
      self.cfg.proto_version.as_u8(),
    );
    self
      .client
      .start_replication(&query)
      .await
      .map_err(|err| Error::Backend(err.to_string()))
  }

  /// Runs a simple SQL command without returning rows (for `BEGIN`/`SET`/`COMMIT`).
  pub async fn exec_sql(&mut self, sql: &str) -> Result<()> {
    self.query(sql).await.map(|_| ())
  }

  /// Queries remote `pg_type` for `anydb_pgext` scalar and array OIDs and
  /// pre-seeds [`DynamicOidMap`].
  pub async fn load_remote_extension_types(&mut self) -> Result<usize> {
    let sql = "SELECT t.oid, t.typname \
               FROM pg_catalog.pg_type t \
               JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace \
               WHERE t.typname IN ('i8','u8','u16','u32','u64','i128','u128','vector',\
                                   '_i8','_u8','_u16','_u32','_u64','_i128','_u128','_vector') \
                 AND n.nspname IN ('public','pg_catalog')";
    let row_li = self.query(sql).await?;
    let mut learned = 0_usize;
    for row in row_li {
      let oid_txt = text(row.first().and_then(Option::as_deref), "pg_type.oid")?;
      let name = text(row.get(1).and_then(Option::as_deref), "pg_type.typname")?;
      if let Ok(oid) = oid_txt.parse::<u32>()
        && self.state.oid_map.learn(oid, &name).is_some()
      {
        learned += 1;
      }
    }
    Ok(learned)
  }

  /// Discovers `(schemaname, tablename)` pairs published by `self.cfg.publication_li`.
  pub async fn discover_publication_tables(&mut self) -> Result<Vec<(String, String)>> {
    if self.cfg.publication_li.is_empty() {
      return Ok(Vec::new());
    }
    let quoted_li: Vec<String> = self
      .cfg
      .publication_li
      .iter()
      .map(|name| format!("'{}'", name.replace('\'', "''")))
      .collect();
    let sql = format!(
      "SELECT DISTINCT schemaname, tablename \
       FROM pg_catalog.pg_publication_tables \
       WHERE pubname IN ({}) \
       ORDER BY schemaname, tablename",
      quoted_li.join(", ")
    );
    let row_li = self.query(&sql).await?;
    let mut out = Vec::with_capacity(row_li.len());
    for row in row_li {
      let schema = text(row.first().and_then(Option::as_deref), "schemaname")?;
      let table = text(row.get(1).and_then(Option::as_deref), "tablename")?;
      out.push((schema, table));
    }
    Ok(out)
  }

  /// Performs initial snapshot `COPY` synchronization of one remote table into `sink`.
  pub async fn copy_initial_table<S: InboundSink>(
    &mut self,
    schema: &str,
    table: &str,
    sink: &mut S,
  ) -> Result<u64> {
    let schema_lit = schema.replace('\'', "''");
    let table_lit = table.replace('\'', "''");
    let meta_sql = format!(
      "SELECT c.oid, c.relreplident, a.attname, a.atttypid, \
              COALESCE(a.attnum = ANY(i.indkey), false) \
       FROM pg_catalog.pg_class c \
       JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
       JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
       LEFT JOIN pg_catalog.pg_index i ON i.indexrelid = pg_get_replica_identity_index(c.oid) \
       WHERE n.nspname = '{schema_lit}' AND c.relname = '{table_lit}' \
         AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' \
       ORDER BY a.attnum"
    );
    let meta_row_li = self.query(&meta_sql).await?;
    if meta_row_li.is_empty() {
      return Ok(0);
    }
    let rel_id = text(meta_row_li[0].first().and_then(Option::as_deref), "c.oid")?
      .parse::<u32>()
      .map_err(|_| Error::Protocol("invalid remote relation oid".into()))?;
    let replica_identity = meta_row_li[0]
      .get(1)
      .and_then(Option::as_deref)
      .and_then(|raw| raw.first().copied())
      .unwrap_or(b'd');
    let mut col_li = Vec::with_capacity(meta_row_li.len());
    let mut col_name_li = Vec::with_capacity(meta_row_li.len());
    for row in &meta_row_li {
      let name = text(row.get(2).and_then(Option::as_deref), "attname")?;
      let remote_oid = text(row.get(3).and_then(Option::as_deref), "atttypid")?
        .parse::<u32>()
        .map_err(|_| Error::Protocol("invalid remote atttypid".into()))?;
      let is_key = row
        .get(4)
        .and_then(Option::as_deref)
        .is_some_and(|raw| raw == b"t" || raw == b"true");
      let (sql_type, elem_type) = resolve_wire_type(&self.state.oid_map, remote_oid);
      col_name_li.push(quote_ident(&name));
      col_li.push(InboundColumn {
        name,
        flag: if is_key { COLUMN_FLAG_PART_OF_KEY } else { 0 },
        remote_oid,
        type_modifier: -1,
        sql_type,
        elem_type,
      });
    }
    let relation = InboundRelation {
      rel_id,
      nspname: schema.to_owned(),
      relname: table.to_owned(),
      replica_identity,
      col_li,
    };
    sink.relation(&relation).await?;
    let fmt_opt = if self.cfg.binary {
      " WITH (FORMAT binary)"
    } else {
      ""
    };
    let copy_sql = format!(
      "COPY {}.{} ({}) TO STDOUT{}",
      quote_ident(schema),
      quote_ident(table),
      col_name_li.join(", "),
      fmt_opt,
    );
    sink.set_session_replication_role(true).await?;
    sink.begin(REPL_INBOUND_SOURCE).await?;
    let mut body = copy_sql.into_bytes();
    body.push(0);
    self
      .client
      .stream_mut()
      .write_frame(b'Q', &body)
      .await
      .map_err(|err| Error::Backend(err.to_string()))?;
    self
      .client
      .flush()
      .await
      .map_err(|err| Error::Backend(err.to_string()))?;

    let mut applied_cnt = 0_u64;
    let mut is_binary_stream = self.cfg.binary;
    let mut bin_buf = Vec::new();
    let mut bin_header_done = false;
    let mut bin_trailer_done = false;
    let mut text_buf = Vec::new();
    let col_cnt = relation.col_li.len();

    let mut err_msg: Option<String> = None;
    let copy_res: Result<()> = async {
      loop {
        let Some(frame) = self
          .client
          .stream_mut()
          .read_frame()
          .await
          .map_err(|err| Error::Backend(err.to_string()))?
        else {
          return Err(Error::Protocol("COPY stream ended unexpectedly".into()));
        };
        match frame.tag {
          b'H' if err_msg.is_none() => {
            if let Some(&mode) = frame.body.first() {
              is_binary_stream = mode != 0;
            }
          }
          b'd' if err_msg.is_none() => {
            if is_binary_stream {
              bin_buf.extend_from_slice(frame.body);
              applied_cnt = applied_cnt.saturating_add(
                drain_binary_copy_rows(
                  &mut bin_buf,
                  &mut bin_header_done,
                  &mut bin_trailer_done,
                  col_cnt,
                  &relation,
                  sink,
                )
                .await?,
              );
            } else {
              text_buf.extend_from_slice(frame.body);
              applied_cnt = applied_cnt.saturating_add(
                drain_text_copy_rows(&mut text_buf, col_cnt, &relation, sink).await?,
              );
            }
          }
          b'c' if err_msg.is_none() => {
            if is_binary_stream {
              if !bin_buf.is_empty() || !bin_trailer_done {
                return Err(Error::Protocol("truncated binary COPY stream".into()));
              }
            } else if !text_buf.is_empty() {
              text_buf.push(b'\n');
              applied_cnt = applied_cnt.saturating_add(
                drain_text_copy_rows(&mut text_buf, col_cnt, &relation, sink).await?,
              );
            }
          }
          b'C' | b'T' | b'N' | b'S' | b'A' => {}
          b'Z' => {
            return match err_msg {
              Some(msg) => Err(Error::Protocol(msg)),
              None => Ok(()),
            };
          }
          b'E' => err_msg = Some(error_text(frame.body)),
          _ => {}
        }
      }
    }
    .await;
    match copy_res {
      Ok(()) => {
        sink.commit().await?;
        Ok(applied_cnt)
      }
      Err(err) => {
        let _ = sink.abort().await;
        Err(err)
      }
    }
  }

  /// Applies `pgoutput` frames until the publisher closes the stream.
  pub async fn run<S: InboundSink>(&mut self, sink: &mut S, abort: &AbortToken) -> Result<()> {
    sink.set_session_replication_role(true).await?;
    let mut last_report = LsnTsoCodec::now_micro();
    loop {
      if abort.is_aborted() {
        return Ok(());
      }
      let message = match select(abort.aborted(), self.client.recv_owned()).await {
        Either::Left(()) => return Ok(()),
        Either::Right(Ok(Some(message))) => message,
        Either::Right(Ok(None)) => return Ok(()),
        Either::Right(Err(err)) => return Err(Error::Backend(err.to_string())),
      };
      match message {
        OwnedReplMsg::XLogData {
          data,
          wal_start,
          wal_end,
          ..
        } => {
          let start_ts = LsnTsoCodec::lsn_to_commit_ts(wal_start)?;
          let commit_ts = LsnTsoCodec::lsn_to_commit_ts(wal_end)?;
          let record = LogicalMutation {
            op: ChangeOp::Put,
            key: &[],
            value: Some(&data),
            old_value: None,
            start_ts: Tso::new(start_ts),
            commit_ts: Tso::new(commit_ts),
            origin: CdcOrigin::Replica(REPL_SOURCE_TAG),
          };
          let mutation_li = [record];
          let batch = LogicalBatch {
            engine: EngineKind::Pg,
            resolved_ts: Tso::new(commit_ts),
            mutation_li: &mutation_li,
          };
          let mut source = PgReplSource::new(&mut self.state, &mut *sink);
          source
            .apply_batch(&batch, abort)
            .await
            .map_err(|err| Error::Backend(err.to_string()))?;
        }
        OwnedReplMsg::PrimaryKeepalive {
          reply_requested, ..
        } => {
          let now = LsnTsoCodec::now_micro();
          if reply_requested || now.saturating_sub(last_report) >= REPORT_INTERVAL_MICRO {
            self.send_status().await?;
            last_report = now;
          }
        }
        OwnedReplMsg::StandbyStatusUpdate { .. } | OwnedReplMsg::HotStandbyFeedback { .. } => {}
      }
    }
  }

  /// Sends one `StandbyStatusUpdate` with the last applied position.
  async fn send_status(&mut self) -> Result<()> {
    let message = standby_status(self.state.applied_lsn(), LsnTsoCodec::now_micro());
    self
      .client
      .send(&message)
      .await
      .map_err(|err| Error::Backend(err.to_string()))?;
    self
      .client
      .flush()
      .await
      .map_err(|err| Error::Backend(err.to_string()))
  }

  /// Runs a simple query and returns its data rows.
  async fn query(&mut self, sql: &str) -> Result<Vec<Vec<Option<Vec<u8>>>>> {
    let mut body = sql.as_bytes().to_vec();
    body.push(0);
    self
      .client
      .stream_mut()
      .write_frame(b'Q', &body)
      .await
      .map_err(|err| Error::Backend(err.to_string()))?;
    self
      .client
      .flush()
      .await
      .map_err(|err| Error::Backend(err.to_string()))?;
    let mut row_li = Vec::new();
    let mut err_msg: Option<String> = None;
    loop {
      let Some(frame) = self
        .client
        .stream_mut()
        .read_frame()
        .await
        .map_err(|err| Error::Backend(err.to_string()))?
      else {
        return Err(Error::Protocol(
          "replication query ended unexpectedly".into(),
        ));
      };
      match frame.tag {
        b'D' if err_msg.is_none() => row_li.push(parse_data_row(frame.body)?),
        b'E' => err_msg = Some(error_text(frame.body)),
        b'Z' => {
          return match err_msg {
            Some(msg) => Err(Error::Protocol(msg)),
            None => Ok(row_li),
          };
        }
        _ => {}
      }
    }
  }
}

/// Identity row of `IDENTIFY_SYSTEM`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemIdentity {
  /// Publisher system identifier.
  pub system_id: String,
  /// Timeline.
  pub timeline: u32,
  /// Current end position.
  pub xlogpos: u64,
  /// Database name.
  pub dbname: String,
}

/// Row returned by `CREATE_REPLICATION_SLOT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotCreated {
  /// Slot name.
  pub slot_name: String,
  /// Consistent point.
  pub consistent_point: u64,
  /// Exported snapshot name, if any.
  pub snapshot_name: Option<String>,
}

/// Interval between unsolicited status updates.
const REPORT_INTERVAL_MICRO: i64 = 10_000_000;

/// Builds a `StandbyStatusUpdate` acknowledging only applied work.
///
/// A keepalive's `wal_end` may point past an open transaction. Acknowledging
/// it would advance the publisher's confirmed position over rows that were
/// only received, not committed, losing them after a reconnect; every LSN field
/// therefore repeats [`InboundState::applied_lsn`].
#[must_use]
pub fn standby_status(applied_lsn: u64, reply_time: i64) -> ReplMsg<'static> {
  ReplMsg::StandbyStatusUpdate {
    write_lsn: applied_lsn,
    flush_lsn: applied_lsn,
    apply_lsn: applied_lsn,
    reply_time,
    reply_requested: false,
  }
}

/// Rejects a tuple whose column count does not match its relation.
fn check_width(relation: &InboundRelation, tuple: &TupleData<'_>) -> Result<()> {
  if tuple.col_li.len() == relation.col_li.len() {
    Ok(())
  } else {
    Err(Error::Protocol(format!(
      "tuple has {} columns but relation {} has {}",
      tuple.col_li.len(),
      relation.rel_id,
      relation.col_li.len()
    )))
  }
}

/// Converts one tuple into wire values.
fn tuple_value_li(tuple: &TupleData<'_>) -> Vec<InboundValue> {
  tuple
    .col_li
    .iter()
    .map(|value| match value {
      TupleValue::Null => InboundValue::Null,
      TupleValue::Toast => InboundValue::Toast,
      TupleValue::Text(raw) => InboundValue::Payload {
        binary: false,
        data: raw.to_vec(),
      },
      TupleValue::Binary(raw) => InboundValue::Payload {
        binary: true,
        data: raw.to_vec(),
      },
    })
    .collect()
}

fn row_from_values(value_li: Vec<InboundValue>) -> Result<InboundRow> {
  let mut data_li = Vec::with_capacity(value_li.len());
  let mut binary_li = Vec::with_capacity(value_li.len());
  for value in value_li {
    match value {
      InboundValue::Payload { binary, data } => {
        data_li.push(Some(data));
        binary_li.push(binary);
      }
      InboundValue::Null => {
        data_li.push(None);
        binary_li.push(false);
      }
      InboundValue::Toast => {
        return Err(Error::Protocol(
          "'u' is only valid in the new tuple of an UPDATE".into(),
        ));
      }
    }
  }
  Ok(InboundRow {
    value_li: data_li,
    binary_li,
  })
}

/// Converts one tuple into a row, rejecting `'u'` outside an update.
fn row_from_tuple(tuple: &TupleData<'_>) -> Result<InboundRow> {
  row_from_values(tuple_value_li(tuple))
}

/// Identity column indices, rejecting a relation that has no identity at all.
fn identity_index_li(relation: &InboundRelation) -> Result<Vec<usize>> {
  let key_index_li = relation.key_index_li();
  if key_index_li.is_empty() {
    return Err(Error::Protocol(format!(
      "relation {} has no replica identity",
      relation.rel_id
    )));
  }
  Ok(key_index_li)
}

/// Builds the key-only row of a tuple in `key_index_li` order.
fn key_row(relation: &InboundRelation, value_li: &[InboundValue]) -> Result<InboundRow> {
  let key_index_li = identity_index_li(relation)?;
  let mut key_li = Vec::with_capacity(key_index_li.len());
  let mut binary_li = Vec::with_capacity(key_index_li.len());
  for index in key_index_li {
    let value = value_li
      .get(index)
      .ok_or_else(|| Error::Protocol("key tuple width mismatch".into()))?;
    match value {
      InboundValue::Payload { binary, data } => {
        key_li.push(Some(data.clone()));
        binary_li.push(*binary);
      }
      InboundValue::Null => {
        key_li.push(None);
        binary_li.push(false);
      }
      InboundValue::Toast => {
        return Err(Error::Protocol("'u' cannot appear in a key column".into()));
      }
    }
  }
  Ok(InboundRow {
    value_li: key_li,
    binary_li,
  })
}

/// Extracts the key-only row from a full-width tuple row.
fn key_row_from_row(relation: &InboundRelation, row: &InboundRow) -> Result<InboundRow> {
  let key_index_li = identity_index_li(relation)?;
  let mut key_li = Vec::with_capacity(key_index_li.len());
  let mut binary_li = Vec::with_capacity(key_index_li.len());
  for index in key_index_li {
    let value = row
      .value_li
      .get(index)
      .ok_or_else(|| Error::Protocol("key tuple width mismatch".into()))?;
    key_li.push(value.clone());
    binary_li.push(row.is_binary(index));
  }
  Ok(InboundRow {
    value_li: key_li,
    binary_li,
  })
}

fn resolve_wire_type(
  oid_map: &DynamicOidMap,
  remote_oid: u32,
) -> (Option<SqlType>, Option<SqlType>) {
  if let Some(elem) = oid_map.resolve_array_elem(remote_oid) {
    (Some(SqlType::AnyArray), Some(elem))
  } else if let Some(ext_ty) = oid_map.resolve(remote_oid) {
    (Some(ext_ty), None)
  } else if let Some(elem) = OidMap::element_type(Oid(remote_oid)) {
    (Some(SqlType::AnyArray), Some(elem))
  } else {
    (SqlType::from_oid(Oid(remote_oid)), None)
  }
}

/// Decodes one [`InboundRow`] into typed [`OwnedDatum`] values using `oid_map`.
pub fn decode_inbound_row(
  relation: &InboundRelation,
  row: &InboundRow,
  oid_map: &DynamicOidMap,
) -> Result<Vec<OwnedDatum>> {
  let mut out = Vec::with_capacity(relation.col_li.len());
  let mut buf = DecodeBuf::new();
  for (index, col) in relation.col_li.iter().enumerate() {
    let Some(raw) = row.value_li.get(index).and_then(Option::as_deref) else {
      out.push(OwnedDatum::Null);
      continue;
    };
    let is_bin = row.is_binary(index);
    let datum = if col.sql_type == Some(SqlType::AnyArray) {
      let arr = if is_bin {
        decode_pg_array_binary_with(raw, |elem_oid| {
          oid_map
            .resolve(elem_oid)
            .or(col.elem_type)
            .or_else(|| SqlType::from_oid(Oid(elem_oid)))
        })
      } else {
        decode_pg_array_text(col.elem_type.unwrap_or(SqlType::Text), raw)
      }
      .map_err(|err| Error::Protocol(err.to_string()))?;
      OwnedDatum::Array(arr)
    } else {
      let sql_type = col.sql_type.unwrap_or(SqlType::Text);
      let decoded = if is_bin {
        buf.decode_binary(sql_type, raw)
      } else {
        buf.decode_text(sql_type, raw)
      }
      .map_err(|err| Error::Protocol(err.to_string()))?;
      OwnedDatum::from(decoded)
    };
    out.push(datum);
  }
  Ok(out)
}

const PG_COPY_BINARY_HEADER_LEN: usize = 19;

async fn drain_binary_copy_rows<S: InboundSink>(
  buf: &mut Vec<u8>,
  header_done: &mut bool,
  trailer_done: &mut bool,
  expected_col_cnt: usize,
  relation: &InboundRelation,
  sink: &mut S,
) -> Result<u64> {
  let mut pos = 0_usize;
  if !*header_done {
    if buf.len() < PG_COPY_BINARY_HEADER_LEN {
      return Ok(0);
    }
    if &buf[..11] != b"PGCOPY\n\xff\r\n\0" {
      return Err(Error::Protocol("invalid binary COPY header".into()));
    }
    let ext_len = u32::from_be_bytes([buf[15], buf[16], buf[17], buf[18]]) as usize;
    let hdr_end = PG_COPY_BINARY_HEADER_LEN
      .checked_add(ext_len)
      .ok_or_else(|| Error::Protocol("binary COPY header extension overflow".into()))?;
    if buf.len() < hdr_end {
      return Ok(0);
    }
    pos = hdr_end;
    *header_done = true;
  }
  let mut applied = 0_u64;
  while !*trailer_done {
    if pos + 2 > buf.len() {
      break;
    }
    let ncol = i16::from_be_bytes([buf[pos], buf[pos + 1]]);
    if ncol == -1 {
      pos += 2;
      *trailer_done = true;
      break;
    }
    if ncol < 0 || ncol as usize != expected_col_cnt {
      return Err(Error::Protocol("binary COPY column count mismatch".into()));
    }
    let mut scan = pos + 2;
    let mut complete = true;
    let mut value_li = Vec::with_capacity(expected_col_cnt);
    for _ in 0..expected_col_cnt {
      if scan + 4 > buf.len() {
        complete = false;
        break;
      }
      let len = i32::from_be_bytes([buf[scan], buf[scan + 1], buf[scan + 2], buf[scan + 3]]);
      scan += 4;
      if len == -1 {
        value_li.push(None);
      } else if len < -1 {
        return Err(Error::Protocol("negative binary COPY field length".into()));
      } else {
        let size = len as usize;
        let Some(end) = scan.checked_add(size) else {
          return Err(Error::Protocol("binary COPY field length overflow".into()));
        };
        if end > buf.len() {
          complete = false;
          break;
        }
        value_li.push(Some(buf[scan..end].to_vec()));
        scan = end;
      }
    }
    if !complete {
      break;
    }
    pos = scan;
    let row = InboundRow {
      value_li,
      binary_li: vec![true; expected_col_cnt],
    };
    sink.insert(relation, &row).await?;
    applied += 1;
  }
  if pos > 0 {
    buf.drain(..pos);
  }
  Ok(applied)
}

async fn drain_text_copy_rows<S: InboundSink>(
  buf: &mut Vec<u8>,
  expected_col_cnt: usize,
  relation: &InboundRelation,
  sink: &mut S,
) -> Result<u64> {
  let mut start = 0_usize;
  let mut applied = 0_u64;
  while let Some(rel_nl) = buf[start..].iter().position(|byte| *byte == b'\n') {
    let end = start + rel_nl;
    let mut line = &buf[start..end];
    if line.last() == Some(&b'\r') {
      line = &line[..line.len() - 1];
    }
    start = end + 1;
    if line == b"\\." {
      continue;
    }
    let row = parse_text_copy_line(line, expected_col_cnt)?;
    sink.insert(relation, &row).await?;
    applied += 1;
  }
  if start > 0 {
    buf.drain(..start);
  }
  Ok(applied)
}

/// Parses one tab-delimited text COPY line with PostgreSQL backslash, octal and hex escapes.
pub fn parse_text_copy_line(line: &[u8], expected_col_cnt: usize) -> Result<InboundRow> {
  let mut value_li = Vec::with_capacity(expected_col_cnt);
  for raw_field in line.split(|byte| *byte == b'\t') {
    if raw_field == b"\\N" {
      value_li.push(None);
    } else {
      let mut out = Vec::with_capacity(raw_field.len());
      let mut idx = 0_usize;
      while idx < raw_field.len() {
        if raw_field[idx] == b'\\' && idx + 1 < raw_field.len() {
          idx += 1;
          match raw_field[idx] {
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'b' => out.push(8),
            b'f' => out.push(12),
            b'v' => out.push(11),
            b'\\' => out.push(b'\\'),
            b'0'..=b'7' => {
              let mut val = raw_field[idx] - b'0';
              for _ in 0..2 {
                if let Some(&next) = raw_field.get(idx + 1)
                  && matches!(next, b'0'..=b'7')
                {
                  idx += 1;
                  val = val.wrapping_mul(8).wrapping_add(next - b'0');
                } else {
                  break;
                }
              }
              out.push(val);
            }
            b'x' => {
              if let Some(first) = raw_field.get(idx + 1).and_then(|b| hex_nibble(*b)) {
                idx += 1;
                let mut val = first;
                if let Some(second) = raw_field.get(idx + 1).and_then(|b| hex_nibble(*b)) {
                  idx += 1;
                  val = (val << 4) | second;
                }
                out.push(val);
              } else {
                out.push(b'x');
              }
            }
            other => out.push(other),
          }
        } else {
          out.push(raw_field[idx]);
        }
        idx += 1;
      }
      value_li.push(Some(out));
    }
  }
  if value_li.len() != expected_col_cnt {
    return Err(Error::Protocol("text COPY field count mismatch".into()));
  }
  Ok(InboundRow {
    value_li,
    binary_li: vec![false; expected_col_cnt],
  })
}

#[inline]
const fn hex_nibble(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

/// Builds a row from an old tuple.
fn old_row(old: &OldTuple<'_>) -> Result<InboundRow> {
  match old {
    OldTuple::Key(tuple) | OldTuple::Full(tuple) => row_from_tuple(tuple),
  }
}

/// Decodes a `DataRow` body.
fn parse_data_row(raw: &[u8]) -> Result<Vec<Option<Vec<u8>>>> {
  let mut r = WireReader::new(raw);
  let count = r.i16()?;
  if count < 0 {
    return Err(Error::Protocol("negative column count".into()));
  }
  let mut out = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
  for _ in 0..count {
    let len = r.i32()?;
    if len < 0 {
      out.push(None);
    } else {
      out.push(Some(r.take(usize::try_from(len).unwrap_or(0))?.to_vec()));
    }
  }
  Ok(out)
}

/// Extracts the primary message of an `ErrorResponse`.
fn error_text(raw: &[u8]) -> String {
  let mut pos = 0;
  let mut message = String::from("replication error");
  while pos < raw.len() {
    let tag = raw[pos];
    pos += 1;
    if tag == 0 {
      break;
    }
    let end = raw[pos..]
      .iter()
      .position(|byte| *byte == 0)
      .map_or(raw.len(), |offset| pos + offset);
    if tag == b'M' {
      message = String::from_utf8_lossy(raw.get(pos..end).unwrap_or_default()).into_owned();
    }
    pos = end.saturating_add(1);
  }
  message
}

/// Reads the optional text column `what`.
fn text(raw: Option<&[u8]>, what: &str) -> Result<String> {
  let raw = raw.ok_or_else(|| Error::Protocol(format!("{what} is null")))?;
  String::from_utf8(raw.to_vec()).map_err(|_| Error::Protocol(format!("{what} is not UTF-8")))
}

/// Quotes an identifier for a replication command.
fn quote_ident(name: &str) -> String {
  let mut out = String::with_capacity(name.len() + 2);
  out.push('"');
  for ch in name.chars() {
    if ch == '"' {
      out.push('"');
    }
    out.push(ch);
  }
  out.push('"');
  out
}

/// Minimal big-endian wire reader.
struct WireReader<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> WireReader<'a> {
  const fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .ok_or_else(|| Error::Protocol("data row length overflow".into()))?;
    let chunk = self
      .raw
      .get(self.pos..end)
      .ok_or_else(|| Error::Protocol("data row truncated".into()))?;
    self.pos = end;
    Ok(chunk)
  }

  fn i16(&mut self) -> Result<i16> {
    let chunk: [u8; 2] = self
      .take(2)?
      .try_into()
      .map_err(|_| Error::Protocol("data row i16".into()))?;
    Ok(i16::from_be_bytes(chunk))
  }

  fn i32(&mut self) -> Result<i32> {
    let chunk: [u8; 4] = self
      .take(4)?
      .try_into()
      .map_err(|_| Error::Protocol("data row i32".into()))?;
    Ok(i32::from_be_bytes(chunk))
  }
}

//! Upstream binlog subscriber: dial, authentication, master session setup
//! and event framing.
//!
//! The setup follows the order the MariaDB replica IO thread uses: read the
//! global collation, time zone, binlog storage engine, GTID domain id and
//! server id, pin the binlog checksum into `@master_binlog_checksum`, read it
//! back, register the replica, then request the dump. Any failure in that
//! sequence is reported as `ER_MASTER_FATAL_ERROR_READING_BINLOG` so the caller
//! can reconnect instead of silently downgrading to a positionless stream.

use core::{future::Future, str::from_utf8};

use anydb_mariadb_proto::{
  AUTH_CACHING_SHA2_PASSWORD, AUTH_MYSQL_NATIVE_PASSWORD, BinlogDecoder, BinlogDump, BinlogEvent,
  CLIENT_CONNECT_WITH_DB, CLIENT_MULTI_RESULTS, CLIENT_PLUGIN_AUTH, CLIENT_PROTOCOL_41,
  CLIENT_PS_MULTI_RESULTS, CLIENT_SECURE_CONNECTION, CLIENT_TRANSACTIONS, ChecksumAlg,
  ColumnDefinition41, Command, DEFAULT_MAX_PACKET_SIZE, EVENT_HEADER_LEN, ErrPacket, EventHeader,
  HandshakeResponse41, HandshakeV10, MAX_PAYLOAD_LEN, RegisterSlave, TextRow,
  binlog::EventBody,
  buf::{Reader, read_lenenc_int},
  caching_sha2_password, is_eof_packet, mysql_native_password,
};
use anydb_net::{
  Endpoint, Error as AnydbNetError, FrameCfg, FrameCodec, FrameHead, FramedStream, IoStream, dial,
};

use crate::{
  Error, Gtid, Result,
  error::{ER_MASTER_FATAL_ERROR_READING_BINLOG, gtid_of_with_server_id},
};

/// Session statements executed before registering the replica, in order.
pub const MASTER_INFO_QUERY_LI: [&str; 6] = [
  "SELECT @@GLOBAL.COLLATION_SERVER",
  "SELECT @@GLOBAL.TIME_ZONE",
  "SELECT @@GLOBAL.binlog_storage_engine",
  "SELECT @@GLOBAL.gtid_domain_id",
  "SELECT @@GLOBAL.server_id",
  "SELECT @master_binlog_checksum",
];
/// Statement that pins the checksum algorithm the master should use.
pub const SET_CHECKSUM_SQL: &str = "SET @master_binlog_checksum= @@global.binlog_checksum";
/// Default first position of a binlog file.
pub const START_POS: u32 = 4;
/// Largest logical message the client reassembles.
const MAX_MESSAGE_LEN: usize = 0x4000_0000;
/// Largest frame the transport accepts.
const MAX_FRAME_LEN: usize = MAX_MESSAGE_LEN + MAX_PAYLOAD_LEN + 4;

/// Connection and start position of one subscriber.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplCfg {
  /// Master host name or numeric address.
  pub host: String,
  /// Master port.
  pub port: u16,
  /// Replication user.
  pub user: String,
  /// Replication password, never written to logs or status rows.
  pub password: String,
  /// Server id this replica registers.
  pub server_id: u32,
  /// Optional default schema.
  pub database: Option<String>,
  /// Binlog file to resume from when no GTID position is available.
  pub binlog_file: String,
  /// Position inside `binlog_file`.
  pub binlog_pos: u32,
  /// Durable GTID position; takes precedence over file and position.
  pub checkpoint: Option<Gtid>,
}

impl ReplCfg {
  /// Builds a configuration with an empty file name and no GTID position.
  pub fn new(
    host: impl Into<String>,
    port: u16,
    user: impl Into<String>,
    password: impl Into<String>,
    server_id: u32,
  ) -> Self {
    Self {
      host: host.into(),
      port,
      user: user.into(),
      password: password.into(),
      server_id,
      database: None,
      binlog_file: String::new(),
      binlog_pos: START_POS,
      checkpoint: None,
    }
  }

  /// Resumes from a durable GTID position.
  #[must_use]
  pub fn with_checkpoint(mut self, checkpoint: Gtid) -> Self {
    self.checkpoint = Some(checkpoint);
    self
  }

  /// Resumes from a binlog file position.
  #[must_use]
  pub fn with_position(mut self, file: impl Into<String>, pos: u32) -> Self {
    self.binlog_file = file.into();
    self.binlog_pos = pos;
    self
  }

  /// Sets the default schema sent with the handshake.
  #[must_use]
  pub fn with_database(mut self, database: impl Into<String>) -> Self {
    self.database = Some(database.into());
    self
  }
}

/// Values the master reported during session setup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MasterInfo {
  /// Master server id.
  pub server_id: u32,
  /// Master GTID domain id.
  pub gtid_domain_id: u32,
  /// Checksum algorithm the master keeps on the stream.
  pub checksum: ChecksumAlg,
  /// Master `collation_server`.
  pub collation_server: String,
  /// Master `time_zone`.
  pub time_zone: String,
  /// Master `binlog_storage_engine`.
  pub binlog_storage_engine: String,
  /// Position the stream resumes from.
  pub checkpoint: Option<Gtid>,
}

impl MasterInfo {
  /// Text form of the GTID position used by `@slave_connect_state`.
  #[must_use]
  pub fn gtid_text(&self) -> Option<String> {
    self
      .checkpoint
      .map(|gtid| format!("{}-{}-{}", gtid.domain, gtid.server_id, gtid.seq))
  }
}

/// One logical packet transport used by the subscriber setup.
pub trait ReplPacketIo {
  /// Reads one complete logical packet.
  fn read_packet(&mut self) -> impl Future<Output = Result<Vec<u8>>>;
  /// Writes one logical packet with the current sequence id.
  fn write_packet(&mut self, payload: &[u8]) -> impl Future<Output = Result<()>>;
  /// Resets the sequence id before a new command.
  fn begin_command(&mut self);
}

/// MariaDB packet framing: three-byte little-endian length and a sequence id.
pub struct MariaDbCodec;

impl FrameCodec for MariaDbCodec {
  const HEAD_LEN: usize = 4;

  fn parse(head: &[u8], max_frame: usize) -> anydb_net::Result<FrameHead> {
    let len = u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize;
    let total = Self::HEAD_LEN + len;
    if total > max_frame {
      return Err(AnydbNetError::FrameTooLarge {
        len: total,
        limit: max_frame,
      });
    }
    Ok(FrameHead {
      tag: head[3],
      total,
      body_at: Self::HEAD_LEN,
    })
  }

  fn encode(tag: u8, body_len: usize, head: &mut [u8; anydb_net::FRAME_HEAD_MAX]) {
    let raw = (body_len as u32).to_le_bytes();
    head[..3].copy_from_slice(&raw[..3]);
    head[3] = tag;
  }
}

/// Packet channel over one dialed transport.
struct WireIo {
  stream: FramedStream<IoStream, MariaDbCodec>,
  next_seq: u8,
}

impl WireIo {
  fn new(stream: FramedStream<IoStream, MariaDbCodec>) -> Self {
    Self {
      stream,
      next_seq: 0,
    }
  }
}

/// Frame tuning shared by every subscriber connection.
fn frame_cfg() -> FrameCfg {
  FrameCfg {
    max_frame: MAX_FRAME_LEN,
    ..FrameCfg::default()
  }
}

impl ReplPacketIo for WireIo {
  async fn read_packet(&mut self) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
      let Some(frame) = self.stream.read_frame().await? else {
        return Err(Error::StreamClosed);
      };
      if EVENT_HEADER_LEN + frame.body.len() > MAX_FRAME_LEN {
        return Err(Error::Protocol("binlog packet exceeds limit".to_owned()));
      }
      self.next_seq = frame.tag.wrapping_add(1);
      let done = frame.body.len() < MAX_PAYLOAD_LEN;
      out.extend_from_slice(frame.body);
      if done {
        return Ok(out);
      }
    }
  }

  async fn write_packet(&mut self, payload: &[u8]) -> Result<()> {
    if payload.len() > MAX_PAYLOAD_LEN {
      return Err(Error::Protocol("outbound packet exceeds 16 MiB".to_owned()));
    }
    self.stream.write_frame(self.next_seq, payload).await?;
    self.next_seq = self.next_seq.wrapping_add(1);
    self.stream.flush().await?;
    Ok(())
  }

  fn begin_command(&mut self) {
    self.next_seq = 0;
  }
}

/// Connected subscriber that has already registered and requested the dump.
pub struct BinlogClient {
  io: WireIo,
  master: MasterInfo,
  decoder: BinlogDecoder,
}

impl BinlogClient {
  /// Dials, authenticates and starts the binlog stream.
  ///
  /// # Errors
  ///
  /// Returns `ER_MASTER_FATAL_ERROR_READING_BINLOG` for any setup failure.
  pub async fn connect(cfg: &ReplCfg) -> Result<Self> {
    let stream = dial::<MariaDbCodec>(
      Endpoint::Tcp {
        host: &cfg.host,
        port: cfg.port,
      },
      frame_cfg(),
    )
    .await?;
    let mut io = WireIo::new(stream);
    let master = setup(&mut io, cfg).await?;
    let decoder = BinlogDecoder::new(master.checksum);
    Ok(Self {
      io,
      master,
      decoder,
    })
  }

  /// Values the master reported during setup.
  pub const fn master(&self) -> &MasterInfo {
    &self.master
  }

  /// Reads and decodes the next binlog event.
  ///
  /// # Errors
  ///
  /// Returns a framing or decoding failure; a closed stream returns
  /// [`Error::StreamClosed`].
  pub async fn next_event(&mut self) -> Result<BinlogEvent> {
    let packet = self.io.read_packet().await.map_err(fatal)?;
    self.decoder.decode(&packet).map_err(Error::Proto)
  }

  /// Decoder state, including the current table map.
  pub const fn decoder(&self) -> &BinlogDecoder {
    &self.decoder
  }
}

/// Runs authentication and the master session setup on any packet transport.
///
/// # Errors
///
/// Any failure is reported as `ER_MASTER_FATAL_ERROR_READING_BINLOG`.
pub async fn setup<I: ReplPacketIo>(io: &mut I, cfg: &ReplCfg) -> Result<MasterInfo> {
  setup_inner(io, cfg).await.map_err(fatal)
}

async fn setup_inner<I: ReplPacketIo>(io: &mut I, cfg: &ReplCfg) -> Result<MasterInfo> {
  authenticate(io, cfg).await?;
  let mut master = collect_master_info(io, cfg).await?;
  if let Some(gtid) = cfg.checkpoint {
    master.checkpoint = Some(gtid);
    let text = format!("{}-{}-{}", gtid.domain, gtid.server_id, gtid.seq);
    run_statement(io, &format!("SET @slave_connect_state='{text}'")).await?;
  }
  register(io, cfg).await?;
  dump(io, cfg).await?;
  Ok(master)
}

async fn authenticate<I: ReplPacketIo>(io: &mut I, cfg: &ReplCfg) -> Result<()> {
  let handshake_packet = io.read_packet().await?;
  let handshake = HandshakeV10::decode(&handshake_packet)?;
  let mut scramble = [0_u8; 32];
  let scramble_len = handshake.scramble_copy(&mut scramble);
  let mut plugin = handshake.auth_plugin_name.to_owned();
  let mut token = auth_token(&plugin, cfg.password.as_bytes(), &scramble[..scramble_len])?;

  let mut capability = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION;
  capability |= CLIENT_PLUGIN_AUTH;
  capability |= CLIENT_TRANSACTIONS;
  capability |= CLIENT_MULTI_RESULTS;
  capability |= CLIENT_PS_MULTI_RESULTS;
  if cfg.database.is_some() {
    capability |= CLIENT_CONNECT_WITH_DB;
  }
  let mut response = HandshakeResponse41::new(
    capability,
    DEFAULT_MAX_PACKET_SIZE,
    handshake.character_set,
    &cfg.user,
    &token,
  );
  response.auth_plugin_name = Some(&plugin);
  response.database = cfg.database.as_deref();
  let mut payload = Vec::new();
  response.encode(&mut payload)?;
  io.write_packet(&payload).await?;

  loop {
    let reply = io.read_packet().await?;
    match reply.first().copied() {
      Some(0x00) => return Ok(()),
      Some(0xff) => return Err(server_error(&reply)),
      // Authentication switch request.
      Some(0xfe) if reply.len() > 1 => {
        let (name, rest) = split_auth_switch(&reply[1..])?;
        plugin = name.to_owned();
        let len = rest
          .len()
          .saturating_sub(usize::from(rest.last() == Some(&0)));
        token = auth_token(&plugin, cfg.password.as_bytes(), &rest[..len])?;
        io.write_packet(&token).await?;
      }
      // caching_sha2_password more-data packet.
      Some(0x01) => match reply.get(1).copied() {
        Some(0x03) => {}
        Some(0x04) => return Err(Error::FullAuthRequired),
        _ => {
          return Err(Error::Protocol(
            "unknown authentication more-data status".to_owned(),
          ));
        }
      },
      _ => {
        return Err(Error::Protocol(
          "unexpected authentication response".to_owned(),
        ));
      }
    }
  }
}

fn split_auth_switch(body: &[u8]) -> Result<(&str, &[u8])> {
  let end = body
    .iter()
    .position(|&byte| byte == 0)
    .ok_or_else(|| Error::Protocol("unterminated authentication plugin name".to_owned()))?;
  let name = from_utf8(&body[..end])
    .map_err(|_| Error::Protocol("authentication plugin name is not UTF-8".to_owned()))?;
  Ok((name, &body[end + 1..]))
}

fn auth_token(plugin: &str, password: &[u8], scramble: &[u8]) -> Result<Vec<u8>> {
  match plugin {
    "" | AUTH_MYSQL_NATIVE_PASSWORD => Ok(mysql_native_password(password, scramble).to_vec()),
    AUTH_CACHING_SHA2_PASSWORD => Ok(caching_sha2_password(password, scramble).to_vec()),
    other => Err(Error::UnsupportedAuthPlugin(other.to_owned())),
  }
}

async fn collect_master_info<I: ReplPacketIo>(io: &mut I, cfg: &ReplCfg) -> Result<MasterInfo> {
  run_statement(io, SET_CHECKSUM_SQL).await?;
  let values = query_all(io, &MASTER_INFO_QUERY_LI).await?;
  let collation_server = text_value(&values[0], "COLLATION_SERVER")?;
  let time_zone = text_value(&values[1], "TIME_ZONE")?;
  let binlog_storage_engine = text_value(&values[2], "binlog_storage_engine")?;
  let gtid_domain_id = number_value(&values[3], "gtid_domain_id")?;
  let server_id = number_value(&values[4], "server_id")?;
  let checksum_text = text_value(&values[5], "@master_binlog_checksum")?;
  let checksum = checksum_of(&checksum_text)?;
  Ok(MasterInfo {
    server_id,
    gtid_domain_id,
    checksum,
    collation_server,
    time_zone,
    binlog_storage_engine,
    checkpoint: cfg.checkpoint,
  })
}

fn checksum_of(text: &str) -> Result<ChecksumAlg> {
  match text.to_ascii_uppercase().as_str() {
    "CRC32" => Ok(ChecksumAlg::Crc32),
    "NONE" | "OFF" | "" => Ok(ChecksumAlg::Off),
    other => Err(Error::BadMasterValue {
      name: "binlog_checksum",
      value: other.to_owned(),
    }),
  }
}

async fn register<I: ReplPacketIo>(io: &mut I, cfg: &ReplCfg) -> Result<()> {
  let slave = RegisterSlave {
    server_id: cfg.server_id,
    hostname: "",
    user: &cfg.user,
    password: "",
    port: 0,
    replication_rank: 0,
    master_id: 0,
  };
  let mut payload = Vec::new();
  Command::RegisterSlave(slave).encode(&mut payload)?;
  io.begin_command();
  io.write_packet(&payload).await?;
  let reply = io.read_packet().await?;
  expect_ok(&reply)
}

async fn dump<I: ReplPacketIo>(io: &mut I, cfg: &ReplCfg) -> Result<()> {
  let dump = if cfg.checkpoint.is_some() {
    // A GTID resume carries no file name; the position lives in
    // `@slave_connect_state`, which `setup` already set.
    BinlogDump {
      pos: START_POS,
      flags: 0,
      server_id: cfg.server_id,
      log_name: "",
    }
  } else {
    BinlogDump {
      pos: cfg.binlog_pos,
      flags: 0,
      server_id: cfg.server_id,
      log_name: &cfg.binlog_file,
    }
  };
  let mut payload = Vec::new();
  Command::BinlogDump(dump).encode(&mut payload)?;
  io.begin_command();
  io.write_packet(&payload).await?;
  Ok(())
}

async fn run_statement<I: ReplPacketIo>(io: &mut I, sql: &str) -> Result<()> {
  io.begin_command();
  let mut payload = Vec::new();
  Command::Query(sql.as_bytes()).encode(&mut payload)?;
  io.write_packet(&payload).await?;
  let reply = io.read_packet().await?;
  expect_ok(&reply)
}

async fn query_all<I: ReplPacketIo>(io: &mut I, sql_li: &[&str]) -> Result<Vec<Vec<Vec<u8>>>> {
  let mut out = Vec::with_capacity(sql_li.len());
  for sql in sql_li {
    out.push(query_first_column(io, sql).await?);
  }
  Ok(out)
}

async fn query_first_column<I: ReplPacketIo>(io: &mut I, sql: &str) -> Result<Vec<Vec<u8>>> {
  io.begin_command();
  let mut payload = Vec::new();
  Command::Query(sql.as_bytes()).encode(&mut payload)?;
  io.write_packet(&payload).await?;
  let first = io.read_packet().await?;
  match first.first().copied() {
    Some(0x00) => Ok(Vec::new()),
    Some(0xff) => Err(server_error(&first)),
    None => Err(Error::Protocol("empty result packet".to_owned())),
    Some(_) => {
      let count = packet_lenenc(&first)?;
      for _ in 0..count {
        let definition = io.read_packet().await?;
        ColumnDefinition41::decode(&definition)?;
      }
      let eof = io.read_packet().await?;
      if !is_eof_packet(&eof) {
        return Err(Error::Protocol(
          "missing result set header terminator".to_owned(),
        ));
      }
      let mut rows = Vec::new();
      loop {
        let packet = io.read_packet().await?;
        if is_eof_packet(&packet) {
          return Ok(rows);
        }
        if packet.first() == Some(&0xff) {
          return Err(server_error(&packet));
        }
        let row = TextRow::decode(&packet, count)?;
        let value = row.get(0)?.map(<[u8]>::to_vec).unwrap_or_default();
        rows.push(value);
      }
    }
  }
}

fn packet_lenenc(packet: &[u8]) -> Result<usize> {
  let mut r = Reader::new(packet);
  let value = read_lenenc_int(&mut r)?;
  usize::try_from(value).map_err(|_| Error::Protocol("column count overflow".to_owned()))
}

fn text_value(value_li: &[Vec<u8>], name: &'static str) -> Result<String> {
  let raw = value_li.first().ok_or(Error::MissingMasterValue(name))?;
  String::from_utf8(raw.clone()).map_err(|_| Error::BadMasterValue {
    name,
    value: String::from_utf8_lossy(raw).into_owned(),
  })
}

fn number_value(value_li: &[Vec<u8>], name: &'static str) -> Result<u32> {
  let text = text_value(value_li, name)?;
  text
    .parse()
    .map_err(|_| Error::BadMasterValue { name, value: text })
}

fn expect_ok(reply: &[u8]) -> Result<()> {
  match reply.first().copied() {
    Some(0x00) => Ok(()),
    Some(0xff) => Err(server_error(reply)),
    _ => Err(Error::Protocol("expected an OK packet".to_owned())),
  }
}

fn server_error(packet: &[u8]) -> Error {
  match ErrPacket::decode(packet) {
    Ok(err) => Error::Server {
      code: err.code,
      message: String::from_utf8_lossy(err.message).into_owned(),
    },
    Err(_) => Error::Protocol("malformed ERR packet".to_owned()),
  }
}

fn fatal(err: Error) -> Error {
  match err {
    Error::MasterFatal(_) => err,
    other => Error::MasterFatal(other.to_string()),
  }
}

/// GTID helper kept next to the session setup.
pub fn gtid_from_event(header: &EventHeader, body: &EventBody) -> Result<Gtid> {
  match body {
    EventBody::Gtid(event) => Ok(Gtid {
      domain: event.domain_id,
      server_id: header.server_id,
      seq: event.seq_no,
    }),
    _ => Err(Error::Protocol("event is not a GTID event".to_owned())),
  }
}

/// Decodes a GTID position from a raw event body.
///
/// # Errors
///
/// Returns [`Error::ShortGtid`] when fewer than twelve bytes exist.
pub fn gtid_of_event(header: &EventHeader, payload: &[u8]) -> Result<Gtid> {
  gtid_of_with_server_id(payload, header.server_id)
}

/// Native error number reported for setup failures.
pub const fn master_fatal_errno() -> u32 {
  ER_MASTER_FATAL_ERROR_READING_BINLOG
}

//! Blocking-free MariaDB wire client used by the integration tests.

use core::fmt::Display;
use std::{io, net::SocketAddr};

use anydb_mariadb_proto::{
  AuthPlugin, BinaryRow, BinaryValue, CLIENT_CONNECT_ATTRS, CLIENT_CONNECT_WITH_DB,
  CLIENT_DEPRECATE_EOF, CLIENT_PLUGIN_AUTH, CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA,
  CLIENT_PROTOCOL_41, CLIENT_SECURE_CONNECTION, CLIENT_SSL, COM_FIELD_LIST, COM_INIT_DB, COM_PING,
  COM_QUERY, COM_QUIT, COM_RESET_CONNECTION, COM_STMT_CLOSE, COM_STMT_FETCH, COM_STMT_PREPARE,
  COM_STMT_RESET, CURSOR_TYPE_NO_CURSOR, CURSOR_TYPE_READ_ONLY, ColumnDefinition41, ErrPacket,
  HandshakeResponse41, HandshakeV10, MAX_SCRAMBLE_LEN, OkPacket, PacketHeader, PacketSplitter,
  SERVER_STATUS_MORE_RESULTS_EXISTS, SslRequest, TextRow, caching_sha2_password,
  mysql_native_password, write_stmt_execute,
};
use hio::{
  IoError as HioError,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core,
  tcp::TcpStream,
  tls::{TlsConnector, TlsStream},
};
use rustls::ClientConfig;

use super::snapshot::Identity;

/// Maximum packet size advertised by the test client.
const MAX_PACKET: u32 = 0x0100_0000;
/// Collation id advertised by the test client.
const CHARSET: u8 = 0x2d;
/// Bytes of one socket read used to refill the frame buffer.
const READ_CHUNK_BYTE: usize = 8 * 1024;

/// Two byte slices returned by one splitting helper.
type BytePair<'a> = (&'a [u8], &'a [u8]);

/// Server handshake facts retained for the login and any TLS upgrade.
#[derive(Clone)]
pub struct HandshakeInfo {
  /// Scramble sent by the server.
  pub scramble: Vec<u8>,
  /// Connection identifier advertised by the server.
  pub connection_id: u32,
  /// Plugin advertised by the server.
  pub plugin: String,
}

/// Options of one login attempt.
pub struct LoginOpt<'a> {
  /// Login user name.
  pub user: &'a str,
  /// Selected database.
  pub db: &'a str,
  /// Plain password.
  pub password: &'a str,
  /// Plugin the client claims, overriding the account plugin.
  pub claim: Option<AuthPlugin>,
  /// Raw plugin name sent to the server; overrides [`Self::claim`] on the wire.
  pub claim_name: Option<&'a str>,
  /// Explicit tenant carried in `CLIENT_CONNECT_ATTRS`.
  pub tenant_attr: Option<&'a str>,
  /// Whether the transport is already protected by TLS.
  pub is_tls: bool,
}

/// Facts read from one prepare response.
pub struct PrepareOk {
  /// Server-assigned statement id.
  pub stmt_id: u32,
  /// Number of result columns.
  pub column_cnt: usize,
  /// Number of parameters.
  pub param_cnt: usize,
}

/// Blocking-free MariaDB client over one async transport.
pub struct Client<S = TcpStream> {
  io: S,
  buf: Vec<u8>,
  handshake: Option<HandshakeInfo>,
  seq: u8,
}

impl Client<TcpStream> {
  /// Connects to one loopback MariaDB listener.
  pub async fn dial(addr: SocketAddr) -> io::Result<Self> {
    Ok(Self::new(
      TcpStream::connect(current_net_core(), addr).await?,
    ))
  }

  /// Connects and completes TLS before the MariaDB handshake.
  pub async fn dial_tls(
    addr: SocketAddr,
    host: &str,
    cfg: ClientConfig,
  ) -> io::Result<Client<TlsStream<TcpStream>>> {
    let io = TcpStream::connect(current_net_core(), addr).await?;
    let connector = TlsConnector::new(cfg.into(), current_net_core().shared_pool());
    let tls = connector
      .connect(host, io)
      .await
      .map_err(io::Error::other)?;
    Ok(Client {
      io: tls,
      buf: Vec::new(),
      handshake: None,
      seq: 1,
    })
  }

  /// Upgrades the connection to TLS after sending one `SslRequest`.
  pub async fn start_tls(
    self,
    host: &str,
    cfg: ClientConfig,
  ) -> io::Result<Client<TlsStream<TcpStream>>> {
    let mut client = self;
    let request = SslRequest::new(MAX_PACKET, CHARSET);
    let mut body = Vec::with_capacity(32);
    request.encode(&mut body).map_err(proto_err)?;
    let seq = client.seq;
    client.seq = client.seq.wrapping_add(1);
    client.write_packet(&body, seq).await?;
    let connector = TlsConnector::new(cfg.into(), current_net_core().shared_pool());
    let tls = connector
      .connect(host, client.io)
      .await
      .map_err(io::Error::other)?;
    Ok(Client {
      io: tls,
      buf: Vec::new(),
      handshake: client.handshake,
      seq: client.seq,
    })
  }
}

impl<S: AsyncReadRent + AsyncWriteRent> Client<S> {
  /// Wraps one connected transport.
  pub fn new(io: S) -> Self {
    Self {
      io,
      buf: Vec::new(),
      handshake: None,
      seq: 1,
    }
  }

  /// Handshake facts read from the server, when already available.
  #[must_use]
  pub fn handshake(&self) -> Option<&HandshakeInfo> {
    self.handshake.as_ref()
  }

  /// Reads the server handshake if it has not been read yet.
  pub async fn read_handshake(&mut self) -> io::Result<()> {
    if self.handshake.is_some() {
      return Ok(());
    }
    let (_, payload) = self.read_packet().await?;
    let handshake = HandshakeV10::decode(&payload).map_err(proto_err)?;
    let mut scramble = [0_u8; MAX_SCRAMBLE_LEN];
    let len = handshake.scramble_copy(&mut scramble);
    self.handshake = Some(HandshakeInfo {
      scramble: scramble[..len].to_vec(),
      connection_id: handshake.connection_id,
      plugin: handshake.auth_plugin_name.to_owned(),
    });
    self.seq = 1;
    Ok(())
  }

  /// Performs the login and returns the native errno of a server rejection.
  pub async fn login(
    &mut self,
    identity: &Identity,
    opt: &LoginOpt<'_>,
  ) -> io::Result<Option<u16>> {
    self.read_handshake().await?;
    let scramble = self
      .handshake
      .as_ref()
      .map(|info| info.scramble.clone())
      .ok_or_else(|| proto_err("missing handshake"))?;
    let plugin = opt.claim.unwrap_or(identity.plugin);
    let claim_name = opt.claim_name.unwrap_or_else(|| plugin.name());
    let response = auth_response(identity, plugin, &scramble, opt.password)?;
    let capability = client_capability(opt.is_tls);
    let attr_payload = connect_attr_payload(opt.tenant_attr);
    let mut message =
      HandshakeResponse41::new(capability, MAX_PACKET, CHARSET, opt.user, &response);
    message.database = Some(opt.db);
    message.auth_plugin_name = Some(claim_name);
    message.connect_attr = Some(&attr_payload);
    let mut body = Vec::with_capacity(96);
    message.encode(&mut body).map_err(proto_err)?;
    let seq = self.seq;
    self.seq = self.seq.wrapping_add(1);
    self.write_packet(&body, seq).await?;
    loop {
      let (seq, reply) = self.read_packet().await?;
      match reply.first() {
        Some(&0x00) => return Ok(None),
        Some(&0xff) => {
          let err = ErrPacket::decode(&reply).map_err(proto_err)?;
          return Ok(Some(err.code));
        }
        Some(&0xfe) => {
          let (plugin, scramble) = auth_switch(&reply)?;
          let response = auth_response(identity, plugin, scramble, opt.password)?;
          self.write_packet(&response, seq.wrapping_add(1)).await?;
        }
        Some(&0x01) => match reply.get(1) {
          // Fast-authentication success; the final OK follows.
          Some(&0x03) => {}
          // Full authentication: the server only asks this over TLS.
          Some(&0x04) if opt.is_tls => {
            let mut password = opt.password.as_bytes().to_vec();
            password.push(0);
            self.write_packet(&password, seq.wrapping_add(1)).await?;
          }
          _ => return Err(proto_err("unexpected auth more data")),
        },
        _ => return Err(proto_err("unexpected login reply")),
      }
    }
  }

  /// Sends one command and returns every response frame.
  pub async fn request(&mut self, payload: &[u8]) -> io::Result<Vec<Vec<u8>>> {
    self.write_packet(payload, 0).await?;
    self.response().await
  }

  /// Sends one command without waiting for its response.
  pub async fn send(&mut self, payload: &[u8]) -> io::Result<()> {
    self.write_packet(payload, 0).await
  }

  /// Sends one text query without waiting for its response.
  pub async fn send_query(&mut self, sql: &str) -> io::Result<()> {
    let mut payload = Vec::with_capacity(sql.len() + 1);
    payload.push(COM_QUERY);
    payload.extend_from_slice(sql.as_bytes());
    self.send(&payload).await
  }

  /// Reads every frame of one pending command response.
  pub async fn recv(&mut self) -> io::Result<Vec<Vec<u8>>> {
    self.response().await
  }

  /// Sends `COM_PING` and returns its OK payload.
  pub async fn ping(&mut self) -> io::Result<Vec<u8>> {
    let frame_li = self.request(&[COM_PING]).await?;
    single(frame_li)
  }

  /// Sends `COM_QUIT` without awaiting a reply.
  pub async fn quit(&mut self) -> io::Result<()> {
    self.write_packet(&[COM_QUIT], 0).await
  }

  /// Sends `COM_INIT_DB`.
  pub async fn init_db(&mut self, name: &str) -> io::Result<Vec<u8>> {
    // COM_INIT_DB carries a `string<EOF>`, so the database name is not NUL
    // terminated.
    let mut payload = Vec::with_capacity(name.len() + 1);
    payload.push(COM_INIT_DB);
    payload.extend_from_slice(name.as_bytes());
    single(self.request(&payload).await?)
  }

  /// Sends `COM_RESET_CONNECTION`.
  pub async fn reset_connection(&mut self) -> io::Result<Vec<u8>> {
    single(self.request(&[COM_RESET_CONNECTION]).await?)
  }

  /// Sends `COM_FIELD_LIST`.
  pub async fn field_list(&mut self, table: &str) -> io::Result<Vec<u8>> {
    let mut payload = Vec::with_capacity(table.len() + 2);
    payload.push(COM_FIELD_LIST);
    payload.extend_from_slice(table.as_bytes());
    payload.push(0);
    single(self.request(&payload).await?)
  }

  /// Sends one text query and returns its response frames.
  pub async fn query(&mut self, sql: &str) -> io::Result<Vec<Vec<u8>>> {
    let mut payload = Vec::with_capacity(sql.len() + 1);
    payload.push(COM_QUERY);
    payload.extend_from_slice(sql.as_bytes());
    self.request(&payload).await
  }

  /// Sends one text query and returns every result set it produced.
  pub async fn query_multi(&mut self, sql: &str) -> io::Result<Vec<Vec<Vec<u8>>>> {
    let mut payload = Vec::with_capacity(sql.len() + 1);
    payload.push(COM_QUERY);
    payload.extend_from_slice(sql.as_bytes());
    self.write_packet(&payload, 0).await?;
    let mut set_li = Vec::new();
    loop {
      let frame_li = self.response().await?;
      let more = frame_li
        .last()
        .and_then(|frame| OkPacket::decode(frame).ok())
        .is_some_and(|ok| ok.status & SERVER_STATUS_MORE_RESULTS_EXISTS != 0);
      set_li.push(frame_li);
      if !more {
        return Ok(set_li);
      }
    }
  }

  /// Sends one text query and decodes its rows.
  pub async fn query_row(&mut self, sql: &str) -> io::Result<Vec<Vec<Option<Vec<u8>>>>> {
    let frame_li = self.query(sql).await?;
    Ok(result_row(frame_li, false))
  }

  /// Prepares one statement and consumes its metadata frames.
  pub async fn prepare(&mut self, sql: &str) -> io::Result<PrepareOk> {
    let mut payload = Vec::with_capacity(sql.len() + 1);
    payload.push(COM_STMT_PREPARE);
    payload.extend_from_slice(sql.as_bytes());
    self.write_packet(&payload, 0).await?;
    let (_, body) = self.read_packet().await?;
    if body.first() != Some(&0x00) || body.len() < 9 {
      return Err(proto_err("malformed prepare response"));
    }
    let stmt_id = u32::from_le_bytes([body[1], body[2], body[3], body[4]]);
    let column_cnt = usize::from(u16::from_le_bytes([body[5], body[6]]));
    let param_cnt = usize::from(u16::from_le_bytes([body[7], body[8]]));
    // CLIENT_DEPRECATE_EOF is always negotiated, so neither metadata block is
    // terminated by an EOF packet.
    for _ in 0..param_cnt {
      let _ = self.read_packet().await?;
    }
    for _ in 0..column_cnt {
      let _ = self.read_packet().await?;
    }
    Ok(PrepareOk {
      stmt_id,
      column_cnt,
      param_cnt,
    })
  }

  /// Executes one prepared statement with typed parameters.
  pub async fn execute(
    &mut self,
    stmt_id: u32,
    value_li: &[BinaryValue<'_>],
  ) -> io::Result<Vec<Vec<u8>>> {
    let mut payload = Vec::with_capacity(32);
    write_stmt_execute(&mut payload, stmt_id, CURSOR_TYPE_NO_CURSOR, 1, value_li)
      .map_err(proto_err)?;
    self.request(&payload).await
  }

  /// Executes one prepared statement behind a read-only cursor.
  pub async fn execute_cursor(
    &mut self,
    stmt_id: u32,
    value_li: &[BinaryValue<'_>],
  ) -> io::Result<Vec<Vec<u8>>> {
    let mut payload = Vec::with_capacity(32);
    write_stmt_execute(&mut payload, stmt_id, CURSOR_TYPE_READ_ONLY, 1, value_li)
      .map_err(proto_err)?;
    self.request(&payload).await
  }

  /// Fetches one cursor batch and returns its row frames plus terminator.
  pub async fn fetch(&mut self, stmt_id: u32, num_rows: u32) -> io::Result<Vec<Vec<u8>>> {
    let mut payload = Vec::with_capacity(9);
    payload.push(COM_STMT_FETCH);
    payload.extend_from_slice(&stmt_id.to_le_bytes());
    payload.extend_from_slice(&num_rows.to_le_bytes());
    self.write_packet(&payload, 0).await?;
    let mut frame_li = Vec::new();
    loop {
      let frame = self.read_packet().await?.1;
      let done = matches!(frame.first(), Some(&0xfe) | Some(&0xff));
      frame_li.push(frame);
      if done {
        return Ok(frame_li);
      }
    }
  }

  /// Closes one prepared statement without a reply.
  pub async fn stmt_close(&mut self, stmt_id: u32) -> io::Result<()> {
    let mut payload = Vec::with_capacity(5);
    payload.push(COM_STMT_CLOSE);
    payload.extend_from_slice(&stmt_id.to_le_bytes());
    self.write_packet(&payload, 0).await
  }

  /// Resets one prepared statement and returns its OK payload.
  pub async fn stmt_reset(&mut self, stmt_id: u32) -> io::Result<Vec<u8>> {
    let mut payload = Vec::with_capacity(5);
    payload.push(COM_STMT_RESET);
    payload.extend_from_slice(&stmt_id.to_le_bytes());
    single(self.request(&payload).await?)
  }

  /// Reads one physical packet.
  async fn read_packet(&mut self) -> io::Result<(u8, Vec<u8>)> {
    loop {
      if self.buf.len() >= 4 {
        let header = PacketHeader::decode(&self.buf).map_err(proto_err)?;
        let end = header.frame_len();
        if self.buf.len() >= end {
          let payload = self.buf[4..end].to_vec();
          self.buf.drain(..end);
          return Ok((header.sequence_id, payload));
        }
      }
      let (res, chunk) = self.io.read(vec![0_u8; READ_CHUNK_BYTE]).await;
      let cnt = res.map_err(io_from_hio)?;
      if cnt == 0 {
        return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
      }
      self.buf.extend_from_slice(&chunk[..cnt]);
    }
  }

  /// Writes one physical packet and flushes it.
  async fn write_packet(&mut self, payload: &[u8], seq: u8) -> io::Result<()> {
    let mut raw = Vec::with_capacity(payload.len() + 4);
    for frame in PacketSplitter::new(payload, seq) {
      frame.encode_into(&mut raw);
    }
    self.io.write_all(raw).await.0.map_err(io_from_hio)?;
    self.io.flush().await.map_err(io_from_hio)
  }

  /// Reads every frame of one command response.
  async fn response(&mut self) -> io::Result<Vec<Vec<u8>>> {
    let first = self.read_packet().await?.1;
    match first.first() {
      // OK, ERR and both EOF forms (legacy five-byte EOF and the nine-byte
      // deprecate-EOF OK) terminate a response on their own.
      Some(&0x00) | Some(&0xff) | Some(&0xfe) => return Ok(vec![first]),
      _ => {}
    }
    let column_cnt = usize::from(first[0]);
    let mut frame_li = vec![first];
    for _ in 0..column_cnt {
      frame_li.push(self.read_packet().await?.1);
    }
    // CLIENT_DEPRECATE_EOF omits the EOF after the column definitions, so the
    // rows follow immediately and the deprecate-EOF OK terminates the set.
    loop {
      let frame = self.read_packet().await?.1;
      let done = frame.first() == Some(&0xfe);
      frame_li.push(frame);
      if done {
        return Ok(frame_li);
      }
    }
  }
}

/// Builds the auth response of one plugin over `scramble`.
fn auth_response(
  identity: &Identity,
  plugin: AuthPlugin,
  scramble: &[u8],
  password: &str,
) -> io::Result<Vec<u8>> {
  match plugin {
    AuthPlugin::MysqlNativePassword => {
      Ok(mysql_native_password(password.as_bytes(), scramble).to_vec())
    }
    AuthPlugin::CachingSha2Password => {
      Ok(caching_sha2_password(password.as_bytes(), scramble).to_vec())
    }
    AuthPlugin::ClientEd25519 => Ok(identity.sign(scramble)),
  }
}

/// Capability bits the test client advertises.
fn client_capability(is_tls: bool) -> u32 {
  let mut capability = CLIENT_PROTOCOL_41
    | CLIENT_SECURE_CONNECTION
    | CLIENT_PLUGIN_AUTH
    | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
    | CLIENT_CONNECT_WITH_DB
    | CLIENT_CONNECT_ATTRS
    | CLIENT_DEPRECATE_EOF;
  if is_tls {
    capability |= CLIENT_SSL;
  }
  capability
}

/// Encodes the `CLIENT_CONNECT_ATTRS` payload of one tenant hint.
fn connect_attr_payload(tenant: Option<&str>) -> Vec<u8> {
  let mut out = Vec::new();
  if let Some(tenant) = tenant {
    push_lenenc(&mut out, b"_tenant");
    push_lenenc(&mut out, tenant.as_bytes());
  }
  out
}

/// Appends one length-encoded byte string.
fn push_lenenc(out: &mut Vec<u8>, value: &[u8]) {
  out.push(value.len() as u8);
  out.extend_from_slice(value);
}

/// Splits one `AuthSwitchRequest` into plugin and exact-length scramble.
///
/// `client_ed25519` sends an exact 32-byte nonce without a NUL terminator; the
/// password plugins send their 20-byte scramble followed by one NUL byte.
fn auth_switch(payload: &[u8]) -> io::Result<(AuthPlugin, &[u8])> {
  let rest = payload
    .get(1..)
    .ok_or_else(|| proto_err("short auth switch"))?;
  let (name, rest) = split_cstr(rest)?;
  let plugin = AuthPlugin::from_name(name).map_err(proto_err)?;
  let scramble = rest
    .get(..plugin.scramble_len())
    .ok_or_else(|| proto_err("short auth switch scramble"))?;
  Ok((plugin, scramble))
}

/// Splits one NUL-terminated byte string.
fn split_cstr(raw: &[u8]) -> io::Result<BytePair<'_>> {
  let end = raw
    .iter()
    .position(|byte| *byte == 0)
    .ok_or_else(|| proto_err("missing NUL terminator"))?;
  Ok((&raw[..end], &raw[end + 1..]))
}

/// Returns the single frame of one command response.
fn single(frame_li: Vec<Vec<u8>>) -> io::Result<Vec<u8>> {
  let mut frame_li = frame_li;
  if frame_li.len() == 1 {
    Ok(frame_li.remove(0))
  } else {
    Err(proto_err("expected one response frame"))
  }
}

/// Decodes the rows of one result set.
#[must_use]
pub fn result_row(frame_li: Vec<Vec<u8>>, binary: bool) -> Vec<Vec<Option<Vec<u8>>>> {
  let Some(first) = frame_li.first() else {
    return Vec::new();
  };
  if matches!(first.first(), Some(&0x00) | Some(&0xff)) {
    return Vec::new();
  }
  let column_cnt = usize::from(first[0]);
  if column_cnt == 0 || frame_li.len() < column_cnt + 3 {
    return Vec::new();
  }
  let column_li = frame_li[1..=column_cnt]
    .iter()
    .map(|frame| ColumnDefinition41::decode(frame).expect("column definition"))
    .collect::<Vec<_>>();
  let row_start = column_cnt + 1;
  let row_end = frame_li.len().saturating_sub(1);
  let mut row_li = Vec::new();
  for frame in &frame_li[row_start..row_end] {
    if binary {
      let row = BinaryRow::decode(frame, &column_li).expect("binary row");
      row_li.push(
        row
          .value_iter()
          .map(|value| value.ok().and_then(|value| binary_bytes(&value)))
          .collect(),
      );
    } else {
      let row = TextRow::decode(frame, column_cnt).expect("text row");
      row_li.push(
        row
          .value_iter()
          .map(|value| value.ok().flatten().map(|raw| raw.to_vec()))
          .collect(),
      );
    }
  }
  row_li
}

/// Converts one binary value into its textual bytes.
fn binary_bytes(value: &BinaryValue<'_>) -> Option<Vec<u8>> {
  match value {
    BinaryValue::Null => None,
    BinaryValue::Int(int) => Some(int.to_string().into_bytes()),
    BinaryValue::Uint(int) => Some(int.to_string().into_bytes()),
    BinaryValue::Float(float) => Some(float.to_string().into_bytes()),
    BinaryValue::Double(float) => Some(float.to_string().into_bytes()),
    BinaryValue::Raw(raw) => Some(raw.to_vec()),
    BinaryValue::Date(_) | BinaryValue::DateTime(_) | BinaryValue::Time(_) => Some(b"0".to_vec()),
  }
}

/// Builds one protocol error.
fn proto_err(err: impl Display) -> io::Error {
  io::Error::new(io::ErrorKind::InvalidData, err.to_string())
}

/// Converts one hio failure into a standard IO error.
fn io_from_hio(err: HioError) -> io::Error {
  io::Error::from(err)
}

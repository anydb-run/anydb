//! Client side of the PostgreSQL v3 protocol.

use core::{fmt, str::from_utf8};
use std::rc::Rc;

use anydb_pg_net::{Error as NetError, PgStream, StreamCfg, dial};
use anydb_pg_proto::{
  BeMessage, ClientExchange, ErrorResponse, FeMessage, FeStartupPacket, FieldDescription,
  PasswordMessage, ProtoError, ProtocolVersion, SCRAM_SHA_256, SaslInitialResponse, SaslResponse,
  StartupParamBuilder, md5_password,
};
use hio::{PlatDriver, current_net_core};
use hio_buf::WriteRentExt;
use hio_cert::client::tls_connector;
use hio_conn::{Endpoint, IoStream};

use crate::{
  cfg::{GlobalCfg, SslMode, Target},
  error::{Error, Result, ServerError},
  format::{Column, ResultSet, Row},
};

/// Application name reported in the startup packet.
const APPLICATION_NAME: &str = "anydb";
/// Message sent when the server starts an unsupported COPY FROM STDIN stream.
const COPY_UNSUPPORTED: &str = "COPY FROM STDIN is not supported by anydb shell";

/// Settings of one client connection.
#[derive(Debug, Clone)]
pub struct ClientCfg {
  /// Host name or numeric address.
  pub host: String,
  /// Destination port.
  pub port: u16,
  /// Login role exactly as supplied.
  pub user: String,
  /// Login password.
  pub password: String,
  /// Requested database.
  pub database: Option<String>,
  /// Explicit org hint.
  pub org: Option<String>,
  /// Explicit logical keyspace hint.
  pub keyspace: Option<String>,
  /// Reported application name.
  pub application_name: String,
  /// Transport security mode.
  pub ssl: SslMode,
}

impl ClientCfg {
  /// Builds the connection settings from a destination and global config.
  pub fn from_target(target: &Target, cfg: &GlobalCfg) -> Self {
    Self {
      host: target.host.clone(),
      port: target.port,
      user: target.user.clone(),
      password: cfg.password.clone(),
      database: target.database.clone(),
      org: target.org.clone(),
      keyspace: cfg
        .keyspace_prefix_explicit
        .then(|| cfg.keyspace_prefix.clone()),
      application_name: String::from(APPLICATION_NAME),
      ssl: cfg.sslmode,
    }
  }
}

/// Streaming digest of one page returned by [`PgClient::hash_page`].
#[derive(Debug, Clone)]
pub struct HashPage {
  /// Number of rows in the page.
  pub row_cnt: u64,
  /// Combined digest of every row in the page.
  pub hash: [u8; 32],
  /// Key values of the last row, used as the next keyset cursor.
  pub last_pk_li: Option<Vec<Option<String>>>,
}

/// One authenticated PostgreSQL connection.
pub struct PgClient {
  /// Framed transport after authentication.
  stream: PgStream<IoStream<PlatDriver>>,
  /// Backend process id, when announced.
  process_id: i32,
  /// Cancellation secret, when announced.
  secret: Vec<u8>,
}

impl fmt::Debug for PgClient {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PgClient")
      .field("process_id", &self.process_id)
      .field("secret_len", &self.secret.len())
      .finish_non_exhaustive()
  }
}

/// How one connection attempt negotiates TLS.
#[derive(Debug, Clone, Copy)]
enum TlsAttempt {
  /// Stay on plaintext.
  No,
  /// Request TLS when the server offers it, but continue in plaintext otherwise.
  Optional,
  /// Refuse to continue in plaintext.
  Required,
}

impl PgClient {
  /// Dials and authenticates, applying the `sslmode` negotiation order.
  ///
  /// `allow` retries over TLS only when the plaintext session is rejected for
  /// requiring TLS; `prefer` falls back only when the TLS handshake itself
  /// fails before startup. Authentication failures never trigger a plaintext
  /// downgrade, and TCP/DNS failures are never retried.
  pub async fn connect(cfg: &ClientCfg) -> Result<Self> {
    match cfg.ssl {
      SslMode::Disable => Self::establish(cfg, TlsAttempt::No).await,
      SslMode::Allow => match Self::establish(cfg, TlsAttempt::No).await {
        Ok(client) => Ok(client),
        Err(error) if retry_allow(&error) => match Self::establish(cfg, TlsAttempt::Required).await
        {
          Ok(client) => Ok(client),
          Err(Error::TlsDeclined) => Err(error),
          Err(error) => Err(error),
        },
        Err(error) => Err(error),
      },
      SslMode::Prefer => match Self::establish(cfg, TlsAttempt::Optional).await {
        Ok(client) => Ok(client),
        Err(Error::Tls(_) | Error::TlsDeclined) => Self::establish(cfg, TlsAttempt::No).await,
        Err(error) => Err(error),
      },
      _ => Self::establish(cfg, TlsAttempt::Required).await,
    }
  }

  /// Runs one dial, optional TLS upgrade, startup and authentication.
  async fn establish(cfg: &ClientCfg, tls_attempt: TlsAttempt) -> Result<Self> {
    let stream = dial_stream(cfg, tls_attempt).await?;
    let mut client = Self {
      stream,
      process_id: 0,
      secret: Vec::new(),
    };
    client.start(cfg).await?;
    Ok(client)
  }

  /// Backend process id announced by `BackendKeyData`.
  #[inline]
  pub const fn process_id(&self) -> i32 {
    self.process_id
  }

  /// Runs one simple-query statement and collects every row.
  pub async fn query(&mut self, sql: &str) -> Result<ResultSet> {
    self.send_query(sql).await?;
    let mut set = ResultSet::default();
    let mut notice_li = Vec::new();
    let mut error: Option<Error> = None;
    loop {
      let mut copy_fail = false;
      {
        let Some(frame) = self.stream.read_frame().await? else {
          return Err(error.unwrap_or(Error::Closed));
        };
        if frame.tag == b'Z' {
          break;
        }
        if error.is_some() {
          copy_fail = frame.tag == b'G';
        } else {
          match decode_frame(frame.tag, frame.body) {
            Ok(BeMessage::RowDescription(field_li)) => {
              if !set.column_li.is_empty() {
                // A second result set replaces the first schema instead of
                // mixing rows from two incompatible descriptions.
                set.row_li.clear();
              }
              set.column_li = column_li_of(&field_li);
            }
            Ok(BeMessage::DataRow(field_li)) => set.row_li.push(owned_row(&field_li)),
            Ok(BeMessage::CommandComplete { tag }) => {
              // A later completion tag supersedes a preceding empty statement,
              // so a mixed query like `; SELECT 1` still reports its tag.
              set.empty_query = false;
              set.tag = Some(String::from(tag));
            }
            Ok(BeMessage::EmptyQueryResponse) => set.empty_query = true,
            Ok(BeMessage::ErrorResponse(err)) => error = Some(server_error(&err)),
            Ok(BeMessage::NoticeResponse(notice)) => {
              notice_li.push(String::from(notice.message));
            }
            Ok(BeMessage::CopyInResponse(_)) => {
              copy_fail = true;
              error = Some(Error::Wire(String::from(COPY_UNSUPPORTED)));
            }
            Ok(BeMessage::CopyOutResponse(_) | BeMessage::CopyBothResponse(_)) => {
              error = Some(Error::Wire(String::from(
                "COPY TO STDOUT is not supported by anydb shell",
              )));
            }
            Ok(_) => {}
            Err(found) => error = Some(found),
          }
        }
      }
      if copy_fail {
        let _ = self.send_copy_fail(COPY_UNSUPPORTED).await;
      }
    }
    if let Some(error) = error {
      return Err(error);
    }
    // A statement must end with rows, a completion tag, or an explicit empty
    // query response; a bare `ReadyForQuery` is an incomplete exchange.
    if set.column_li.is_empty() && set.tag.is_none() && !set.empty_query {
      return Err(Error::Wire(String::from(
        "command completed without a CommandComplete tag",
      )));
    }
    set.notice_li = notice_li;
    Ok(set)
  }

  /// Runs one statement without materializing rows and returns its row count,
  /// streaming hash and the key values of the last row.
  ///
  /// The caller supplies the primary-key column names so pagination can build
  /// a stable keyset predicate while memory stays bounded by one row.
  pub async fn hash_page(&mut self, sql: &str, pk_name_li: &[String]) -> Result<HashPage> {
    if pk_name_li.is_empty() {
      return Err(Error::Invalid(String::from(
        "hash_page needs at least one primary key column",
      )));
    }
    self.send_query(sql).await?;
    let mut pk_index_li: Option<Vec<usize>> = None;
    let mut row_cnt = 0_u64;
    let mut hash = [0_u8; 32];
    let mut last_pk_li = None;
    let mut hash_buf = Vec::new();
    let mut error: Option<Error> = None;
    loop {
      let mut copy_fail = false;
      {
        let Some(frame) = self.stream.read_frame().await? else {
          return Err(error.unwrap_or(Error::Closed));
        };
        if frame.tag == b'Z' {
          break;
        }
        if error.is_some() {
          copy_fail = frame.tag == b'G';
        } else {
          match decode_frame(frame.tag, frame.body) {
            Ok(BeMessage::RowDescription(field_li)) => match read_pk_index(&field_li, pk_name_li) {
              Ok(index_li) => pk_index_li = Some(index_li),
              Err(found) => error = Some(found),
            },
            Ok(BeMessage::DataRow(field_li)) => {
              if let Some(index_li) = pk_index_li.as_deref() {
                if let Err(found) = set_last_pk(&mut last_pk_li, &field_li, index_li) {
                  error = Some(found);
                } else {
                  row_cnt += 1;
                  hash = combine(hash, row_hash_into(&field_li, &mut hash_buf));
                }
              } else {
                error = Some(Error::Wire(String::from(
                  "DataRow arrived before RowDescription",
                )));
              }
            }
            Ok(BeMessage::ErrorResponse(err)) => error = Some(server_error(&err)),
            Ok(BeMessage::CopyInResponse(_)) => {
              copy_fail = true;
              error = Some(Error::Wire(String::from(COPY_UNSUPPORTED)));
            }
            Ok(BeMessage::CopyOutResponse(_) | BeMessage::CopyBothResponse(_)) => {
              error = Some(Error::Wire(String::from(
                "COPY TO STDOUT is not supported by anydb shell",
              )));
            }
            Ok(_) => {}
            Err(found) => error = Some(found),
          }
        }
      }
      if copy_fail {
        let _ = self.send_copy_fail(COPY_UNSUPPORTED).await;
      }
    }
    if let Some(error) = error {
      return Err(error);
    }
    Ok(HashPage {
      row_cnt,
      hash,
      last_pk_li,
    })
  }

  /// Runs one statement and returns its completion tag.
  ///
  /// An empty query completes legally with no tag, so the result is `None`
  /// instead of a fabricated tag.
  pub async fn execute(&mut self, sql: &str) -> Result<Option<String>> {
    let set = self.query(sql).await?;
    // A completion tag wins over an empty-query response, matching the
    // formatter priority for mixed statements such as `; SELECT 1`.
    if let Some(tag) = set.tag {
      return Ok(Some(tag));
    }
    if set.empty_query {
      return Ok(None);
    }
    Err(Error::Wire(String::from(
      "command completed without a CommandComplete tag",
    )))
  }

  /// Runs several statements in order and returns the last completion tag.
  pub async fn execute_many(&mut self, sql_li: &[String]) -> Result<Option<String>> {
    let mut executed = false;
    let mut last = None;
    for sql in sql_li {
      last = self.execute(sql).await?;
      executed = true;
    }
    if !executed {
      return Err(Error::Invalid(String::from("no statement to execute")));
    }
    Ok(last)
  }

  /// Sends `Terminate` and best-effort closes the transport.
  pub async fn close(&mut self) {
    let _ = self.send_frame(FeMessage::Terminate).await;
    let _ = self.stream.flush().await;
  }

  /// Sends one simple query through the shared frame encoder.
  async fn send_query(&mut self, sql: &str) -> Result<()> {
    let mut body = Vec::with_capacity(sql.len() + 5);
    FeMessage::Query { query: sql }.encode(&mut body)?;
    self.stream.write_frame(body[0], &body[5..]).await?;
    self.stream.flush().await?;
    Ok(())
  }

  /// Encodes and writes one frontend frame, rejecting embedded NULs.
  async fn send_frame(&mut self, message: FeMessage<'_>) -> Result<()> {
    let mut body = Vec::new();
    message.encode(&mut body)?;
    self.stream.write_frame(body[0], &body[5..]).await?;
    self.stream.flush().await?;
    Ok(())
  }

  /// Sends `CopyFail` so a `COPY FROM STDIN` server never blocks.
  async fn send_copy_fail(&mut self, message: &str) -> Result<()> {
    self.send_frame(FeMessage::CopyFail { message }).await
  }

  /// Sends the startup packet and runs the authentication exchange.
  async fn start(&mut self, cfg: &ClientCfg) -> Result<()> {
    let startup = startup_packet(cfg)?;
    let (written, _) = self.stream.io_mut().write_all(startup).await;
    written.map_err(NetError::from)?;
    self.authenticate(cfg).await
  }

  async fn authenticate(&mut self, cfg: &ClientCfg) -> Result<()> {
    let mut exchange: Option<ClientExchange> = None;
    let mut authenticated = false;
    let mut sasl_verified = false;
    loop {
      let mut outgoing: Option<Vec<u8>> = None;
      {
        let Some(frame) = self.stream.read_frame().await? else {
          return Err(Error::Closed);
        };
        if frame.tag == b'Z' {
          break;
        }
        if frame.tag == b'R' && authenticated {
          return Err(Error::Wire(String::from(
            "authentication frame received after AuthenticationOk",
          )));
        }
        match decode_frame(frame.tag, frame.body)? {
          BeMessage::AuthenticationOk => {
            if exchange.is_some() && !sasl_verified {
              return Err(Error::Wire(String::from(
                "server skipped AuthenticationSASLFinal",
              )));
            }
            authenticated = true;
          }
          BeMessage::AuthenticationCleartextPassword => {
            outgoing = Some(encode_frame(FeMessage::PasswordMessage(PasswordMessage {
              password: cfg.password.as_bytes(),
            }))?);
          }
          BeMessage::AuthenticationMd5Password { salt } => {
            let hashed = md5_password(cfg.password.as_bytes(), &cfg.user, salt);
            outgoing = Some(encode_frame(FeMessage::PasswordMessage(PasswordMessage {
              password: hashed.as_bytes(),
            }))?);
          }
          BeMessage::AuthenticationSasl { method_li } => {
            if exchange.is_some() {
              return Err(Error::Wire(String::from(
                "duplicate AuthenticationSASL request",
              )));
            }
            if !method_li.contains(&SCRAM_SHA_256) {
              return Err(Error::Wire(String::from(
                "server offered no SCRAM-SHA-256 mechanism",
              )));
            }
            let client = ClientExchange::new(&cfg.user, &cfg.password)?;
            let first = client.first();
            outgoing = Some(encode_frame(FeMessage::SaslInitialResponse(
              SaslInitialResponse {
                mechanism: SCRAM_SHA_256,
                data: Some(first.as_bytes()),
              },
            ))?);
            exchange = Some(client);
          }
          BeMessage::AuthenticationSaslContinue { data } => {
            let text = from_utf8(data).map_err(ProtoError::from)?;
            let Some(client) = exchange.as_mut() else {
              return Err(Error::Wire(String::from("unexpected SASL continuation")));
            };
            let final_message = client.final_message(text)?;
            outgoing = Some(encode_frame(FeMessage::SaslResponse(SaslResponse {
              data: final_message.as_bytes(),
            }))?);
          }
          BeMessage::AuthenticationSaslFinal { data } => {
            let text = from_utf8(data).map_err(ProtoError::from)?;
            let Some(client) = exchange.as_mut() else {
              return Err(Error::Wire(String::from("unexpected SASL completion")));
            };
            client.verify_server_final(text)?;
            sasl_verified = true;
          }
          BeMessage::BackendKeyData { process_id, secret } => {
            self.process_id = process_id;
            self.secret = secret.to_vec();
          }
          BeMessage::ErrorResponse(err) => return Err(server_error(&err)),
          BeMessage::ParameterStatus { .. }
          | BeMessage::NoticeResponse(_)
          | BeMessage::NegotiateProtocolVersion { .. } => {}
          _ => {}
        }
      }
      if let Some(body) = outgoing {
        self.stream.write_frame(body[0], &body[5..]).await?;
        self.stream.flush().await?;
      }
    }
    if !authenticated {
      return Err(Error::Wire(String::from(
        "server completed startup without AuthenticationOk",
      )));
    }
    Ok(())
  }
}

/// Whether `allow` should retry the same address over TLS.
fn retry_allow(error: &Error) -> bool {
  match error {
    // Dial failures are already reported as `Connect`, so any remaining
    // transport failure happened after the plaintext startup reached the peer.
    Error::Net(_) | Error::Closed => true,
    Error::Server(server) => server.sqlstate == "28000",
    _ => false,
  }
}

/// Dials the server and negotiates TLS when the attempt allows it.
async fn dial_stream(
  cfg: &ClientCfg,
  tls_attempt: TlsAttempt,
) -> Result<PgStream<IoStream<PlatDriver>>> {
  let mut stream = dial(
    Endpoint::Tcp {
      host: &cfg.host,
      port: cfg.port,
    },
    StreamCfg::default(),
  )
  .await
  .map_err(|err| Error::Connect(err.to_string()))?;
  if matches!(tls_attempt, TlsAttempt::No) {
    return Ok(stream);
  }
  let accepted = stream.request_ssl().await?;
  if !accepted {
    if matches!(tls_attempt, TlsAttempt::Required) {
      return Err(Error::TlsDeclined);
    }
    return Ok(stream);
  }
  let IoStream::Tcp(tcp) = stream.into_inner() else {
    return Err(Error::Wire(String::from(
      "TLS upgrade requires a TCP transport",
    )));
  };
  let pool = current_net_core().shared_pool();
  let connector = tls_connector(cfg.ssl.tls_client_mode(), Rc::clone(&pool))?;
  let tls = connector.connect(cfg.host.as_str(), tcp).await?;
  Ok(PgStream::with_pool(
    IoStream::Tls(tls),
    StreamCfg::default(),
    pool,
  ))
}

/// Decodes one backend frame through the shared protocol codec.
fn decode_frame<'a>(tag: u8, body: &'a [u8]) -> Result<BeMessage<'a>> {
  BeMessage::parse_body(tag, body).map_err(Error::Proto)
}

/// Encodes one frontend frame into a complete tag/length/body buffer.
fn encode_frame(message: FeMessage<'_>) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  message.encode(&mut out)?;
  Ok(out)
}

fn column_li_of(field_li: &[FieldDescription<'_>]) -> Vec<Column> {
  field_li
    .iter()
    .map(|field| Column {
      name: String::from(field.name),
      type_oid: field.type_oid.get(),
      format: field.format,
    })
    .collect()
}

fn owned_row(field_li: &[Option<&[u8]>]) -> Row {
  field_li
    .iter()
    .map(|cell| cell.map(<[u8]>::to_vec))
    .collect()
}

fn read_pk_index(field_li: &[FieldDescription<'_>], pk_name_li: &[String]) -> Result<Vec<usize>> {
  let mut index_li = Vec::with_capacity(pk_name_li.len());
  for name in pk_name_li {
    let index = field_li
      .iter()
      .position(|field| field.name.eq_ignore_ascii_case(name))
      .ok_or_else(|| Error::Wire(format!("primary key column `{name}` is not selected")))?;
    index_li.push(index);
  }
  Ok(index_li)
}

/// Replaces the last-row key values in place, reusing their String buffers.
fn set_last_pk(
  last_pk_li: &mut Option<Vec<Option<String>>>,
  field_li: &[Option<&[u8]>],
  index_li: &[usize],
) -> Result<()> {
  let dst = last_pk_li.get_or_insert_with(|| vec![None; index_li.len()]);
  for (slot, index) in dst.iter_mut().zip(index_li) {
    let cell = field_li
      .get(*index)
      .copied()
      .flatten()
      .ok_or_else(|| Error::Wire(String::from("primary key column is NULL")))?;
    let text = String::from_utf8_lossy(cell);
    match slot {
      Some(value) => {
        value.clear();
        value.push_str(&text);
      }
      None => *slot = Some(text.into_owned()),
    }
  }
  Ok(())
}

fn row_hash_into(field_li: &[Option<&[u8]>], buffer: &mut Vec<u8>) -> [u8; 32] {
  buffer.clear();
  for cell in field_li {
    match cell {
      Some(raw) => {
        buffer.push(1);
        buffer.extend_from_slice(&(raw.len() as u64).to_le_bytes());
        buffer.extend_from_slice(raw);
      }
      None => buffer.push(0),
    }
  }
  ihash::hash256(buffer)
}

fn combine(left: [u8; 32], right: [u8; 32]) -> [u8; 32] {
  let mut buffer = [0_u8; 64];
  buffer[..32].copy_from_slice(&left);
  buffer[32..].copy_from_slice(&right);
  ihash::hash256(&buffer)
}

fn server_error(error: &ErrorResponse<'_>) -> Error {
  Error::Server(Box::new(ServerError {
    sqlstate: String::from(error.sqlstate.as_str()),
    severity: String::from(error.severity.as_str()),
    message: String::from(error.message),
    detail: error.detail.map(String::from),
    hint: error.hint.map(String::from),
  }))
}

fn startup_packet(cfg: &ClientCfg) -> Result<Vec<u8>> {
  let mut builder = StartupParamBuilder::new();
  builder.insert("user", &cfg.user)?;
  if let Some(database) = &cfg.database
    && !database.is_empty()
  {
    builder.insert("database", database)?;
  }
  builder.insert("application_name", &cfg.application_name)?;
  builder.insert("client_encoding", "UTF8")?;
  if let Some(org) = &cfg.org
    && !org.is_empty()
  {
    builder.insert("org", org)?;
    builder.insert("options", &format!("-c org={org}"))?;
  }
  if let Some(keyspace) = &cfg.keyspace
    && !keyspace.is_empty()
  {
    builder.insert("keyspace", keyspace)?;
  }
  let packet = FeStartupPacket::StartupMessage {
    version: ProtocolVersion::new(3, 0),
    param: builder.as_param(),
  };
  let mut out = Vec::with_capacity(64 + cfg.user.len());
  packet.encode(&mut out)?;
  Ok(out)
}

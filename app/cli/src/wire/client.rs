//! Client side of the PostgreSQL v3 protocol.

use core::{fmt, str::from_utf8};
use std::{env, fs, io, path::Path, result::Result as StdResult, sync};

use anydb_net::IoStream;
use anydb_pg_net::{Endpoint, Error as NetError, PgStream, StreamCfg, dial};
use anydb_pg_proto::{
  ClientExchange, FeStartupPacket, FormatCode, MAX_FIELD_COUNT, ProtoError, ProtocolVersion,
  SCRAM_SHA_256, StartupParamBuilder, md5_password,
};
use hio::{buf::WriteRentExt, net::current_net_core, tls::TlsConnector};
use rustls::{
  ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
  client::{
    danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    verify_server_cert_signed_by_trust_anchor,
  },
  crypto::{
    CryptoProvider, WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature,
  },
  pki_types::{CertificateDer, ServerName, UnixTime},
  server::ParsedCertificate,
};

use crate::{
  cfg::{GlobalCfg, SslMode, Target},
  error::{Error, Result, ServerError},
  format::{Column, ResultSet, Row},
  wire::reader::Reader,
};

/// Default TLS certificate bundles probed by the verifying modes.
const DEFAULT_CA_FILE_LI: &[&str] = &[
  "/etc/ssl/certs/ca-certificates.crt",
  "/etc/pki/tls/certs/ca-bundle.crt",
  "/etc/ssl/cert.pem",
  "/etc/ssl/ca-bundle.pem",
];
/// Application name reported in the startup packet.
const APPLICATION_NAME: &str = "anydb";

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
  /// Explicit tenant hint.
  pub tenant: Option<String>,
  /// Explicit API v2 keyspace hint.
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
      tenant: target.tenant.clone(),
      keyspace: cfg
        .keyspace_prefix_explicit
        .then(|| cfg.keyspace_prefix.clone()),
      application_name: String::from(APPLICATION_NAME),
      ssl: cfg.sslmode,
    }
  }
}

/// Borrowed cells of one result row.
type RowRef<'a> = Vec<Option<&'a [u8]>>;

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
  stream: PgStream<IoStream>,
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
  /// `allow` opens a plaintext session first and retries over TLS when that
  /// attempt fails; `prefer` does the reverse; the verifying modes never
  /// downgrade.
  pub async fn connect(cfg: &ClientCfg) -> Result<Self> {
    match cfg.ssl {
      SslMode::Disable => Self::establish(cfg, TlsAttempt::No).await,
      SslMode::Allow => match Self::establish(cfg, TlsAttempt::No).await {
        Ok(client) => Ok(client),
        Err(plain_error) => match Self::establish(cfg, TlsAttempt::Required).await {
          Ok(client) => Ok(client),
          Err(Error::TlsDeclined) => Err(plain_error),
          Err(error) => Err(error),
        },
      },
      SslMode::Prefer => match Self::establish(cfg, TlsAttempt::Optional).await {
        Ok(client) => Ok(client),
        Err(_) => Self::establish(cfg, TlsAttempt::No).await,
      },
      _ => Self::establish(cfg, TlsAttempt::Required).await,
    }
  }

  /// Runs one dial, optional TLS upgrade, startup and authentication.
  async fn establish(cfg: &ClientCfg, tls_attempt: TlsAttempt) -> Result<Self> {
    let mut stream = dial(
      Endpoint::Tcp {
        host: &cfg.host,
        port: cfg.port,
      },
      StreamCfg::default(),
    )
    .await?;

    if !matches!(tls_attempt, TlsAttempt::No) {
      let accepted = stream.request_ssl().await?;
      if accepted {
        let IoStream::Tcp(tcp) = stream.into_inner() else {
          return Err(Error::Invalid(String::from(
            "TLS upgrade requires a TCP transport",
          )));
        };
        let connector = tls_connector(cfg.ssl)?;
        let tls = connector.connect(cfg.host.as_str(), tcp).await?;
        let pool = current_net_core().shared_pool();
        stream = PgStream::with_pool(IoStream::Tls(tls), StreamCfg::default(), pool);
      } else if matches!(tls_attempt, TlsAttempt::Required) {
        return Err(Error::TlsDeclined);
      }
    }

    let startup = startup_packet(cfg)?;
    let (written, _) = stream.io_mut().write_all(startup).await;
    written.map_err(NetError::from)?;

    let mut client = Self {
      stream,
      process_id: 0,
      secret: Vec::new(),
    };
    client.authenticate(cfg).await?;
    Ok(client)
  }

  /// Backend process id announced by `BackendKeyData`.
  #[inline]
  pub const fn process_id(&self) -> i32 {
    self.process_id
  }

  /// Runs one simple-query statement and collects every row.
  pub async fn query(&mut self, sql: &str) -> Result<ResultSet> {
    let mut body = Vec::with_capacity(sql.len() + 1);
    body.extend_from_slice(sql.as_bytes());
    body.push(0);
    self.stream.write_frame(b'Q', &body).await?;
    self.stream.flush().await?;

    let mut set = ResultSet::default();
    let mut notice_li = Vec::new();
    let mut error: Option<Error> = None;
    loop {
      let Some(frame) = self.stream.read_frame().await? else {
        return Err(error.unwrap_or(Error::Closed));
      };
      match frame.tag {
        b'T' => set.column_li = row_description(frame.body)?,
        b'D' if error.is_none() => set.row_li.push(data_row(frame.body)?),
        b'D' => {}
        b'C' => set.tag = Some(String::from(cstr_body(frame.body)?)),
        b'I' => {}
        b'E' => {
          if error.is_none() {
            error = Some(server_error(frame.body));
          }
        }
        b'N' => {
          if let Ok(notice) = parse_error_body(frame.body) {
            notice_li.push(notice.message);
          }
        }
        b'Z' => break,
        _ => {}
      }
    }
    if let Some(error) = error {
      return Err(error);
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
    let mut body = Vec::with_capacity(sql.len() + 1);
    body.extend_from_slice(sql.as_bytes());
    body.push(0);
    self.stream.write_frame(b'Q', &body).await?;
    self.stream.flush().await?;

    let mut pk_index_li: Option<Vec<usize>> = None;
    let mut row_cnt = 0_u64;
    let mut hash = [0_u8; 32];
    let mut last_pk_li = None;
    let mut error: Option<Error> = None;
    // A decode failure must not desynchronize the stream: remember the first
    // error, drain the remaining frames up to ReadyForQuery, then report it.
    loop {
      let Some(frame) = self.stream.read_frame().await? else {
        return Err(error.unwrap_or(Error::Closed));
      };
      match frame.tag {
        b'T' if error.is_none() => {
          if let Err(found) = read_pk_index(frame.body, pk_name_li, &mut pk_index_li) {
            error = Some(found);
          }
        }
        b'D' if error.is_none() => match hash_row(frame.body, pk_index_li.as_deref()) {
          Ok((row_hash, key_li)) => {
            row_cnt += 1;
            hash = combine(hash, row_hash);
            last_pk_li = Some(key_li);
          }
          Err(found) => error = Some(found),
        },
        b'E' => {
          if error.is_none() {
            error = Some(server_error(frame.body));
          }
        }
        b'Z' => break,
        _ => {}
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
  pub async fn execute(&mut self, sql: &str) -> Result<String> {
    let set = self.query(sql).await?;
    Ok(set.tag.unwrap_or_else(|| String::from("OK")))
  }

  /// Runs several statements in order and returns the last completion tag.
  pub async fn execute_many(&mut self, sql_li: &[String]) -> Result<String> {
    let mut last = String::from("OK");
    for sql in sql_li {
      last = self.execute(sql).await?;
    }
    Ok(last)
  }

  /// Sends `Terminate` and best-effort closes the transport.
  pub async fn close(&mut self) {
    let _ = self.stream.write_frame(b'X', &[]).await;
    let _ = self.stream.flush().await;
  }

  async fn authenticate(&mut self, cfg: &ClientCfg) -> Result<()> {
    let mut exchange: Option<ClientExchange> = None;
    let mut authenticated = false;
    loop {
      let Some(frame) = self.stream.read_frame().await? else {
        return Err(Error::Closed);
      };
      match frame.tag {
        b'R' => {
          let body = frame.body.to_vec();
          let mut reader = Reader::new(&body);
          let code = reader.i32()?;
          match code {
            0 => authenticated = true,
            3 => self.send_password(&cfg.password).await?,
            5 => {
              let raw = reader.take(4)?;
              let salt: [u8; 4] = raw
                .try_into()
                .map_err(|_| ProtoError::BadValue("md5 salt"))?;
              let hashed = md5_password(cfg.password.as_bytes(), &cfg.user, salt);
              self.send_password(hashed.as_str()).await?;
            }
            10 => {
              let mut method_li = Vec::new();
              loop {
                let method = reader.cstr()?;
                if method.is_empty() {
                  break;
                }
                method_li.push(String::from(method));
              }
              if !method_li.iter().any(|method| method == SCRAM_SHA_256) {
                return Err(Error::Invalid(String::from(
                  "server offered no SCRAM-SHA-256 mechanism",
                )));
              }
              let client = ClientExchange::new(&cfg.user, &cfg.password)?;
              let first = client.first();
              self.send_sasl_initial(first.as_bytes()).await?;
              exchange = Some(client);
            }
            11 => {
              let data = reader.take(reader.remaining())?;
              let text = from_utf8(data).map_err(ProtoError::from)?;
              let client = exchange
                .as_mut()
                .ok_or_else(|| Error::Invalid(String::from("unexpected SASL continuation")))?;
              let final_message = client.final_message(text)?;
              self.send_sasl_response(final_message.as_bytes()).await?;
            }
            12 => {
              let data = reader.take(reader.remaining())?;
              let text = from_utf8(data).map_err(ProtoError::from)?;
              let client = exchange
                .as_mut()
                .ok_or_else(|| Error::Invalid(String::from("unexpected SASL completion")))?;
              client.verify_server_final(text)?;
            }
            other => return Err(Error::Proto(ProtoError::AuthCode(other))),
          }
        }
        b'E' => {
          let body = frame.body.to_vec();
          return Err(server_error(&body));
        }
        b'K' => {
          let mut reader = Reader::new(frame.body);
          self.process_id = reader.i32()?;
          self.secret = reader.take(reader.remaining())?.to_vec();
        }
        b'Z' => break,
        _ => {}
      }
    }
    if !authenticated {
      return Err(Error::Invalid(String::from(
        "server completed startup without AuthenticationOk",
      )));
    }
    Ok(())
  }

  async fn send_password(&mut self, password: &str) -> Result<()> {
    let mut body = Vec::with_capacity(password.len() + 1);
    body.extend_from_slice(password.as_bytes());
    body.push(0);
    self.stream.write_frame(b'p', &body).await?;
    self.stream.flush().await?;
    Ok(())
  }

  async fn send_sasl_initial(&mut self, data: &[u8]) -> Result<()> {
    let mut body = Vec::with_capacity(SCRAM_SHA_256.len() + data.len() + 6);
    body.extend_from_slice(SCRAM_SHA_256.as_bytes());
    body.push(0);
    let len = i32::try_from(data.len()).map_err(|_| ProtoError::TooLarge)?;
    body.extend_from_slice(&len.to_be_bytes());
    body.extend_from_slice(data);
    self.stream.write_frame(b'p', &body).await?;
    self.stream.flush().await?;
    Ok(())
  }

  async fn send_sasl_response(&mut self, data: &[u8]) -> Result<()> {
    self.stream.write_frame(b'p', data).await?;
    self.stream.flush().await?;
    Ok(())
  }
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
  if let Some(tenant) = &cfg.tenant
    && !tenant.is_empty()
  {
    builder.insert("tenant", tenant)?;
    builder.insert("options", &format!("-c tenant={tenant}"))?;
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

fn field_count(value: i16) -> Result<usize> {
  if value < 0 {
    return Err(Error::Proto(ProtoError::BadNumber(
      "field count",
      i64::from(value),
    )));
  }
  let count = value as usize;
  if count > MAX_FIELD_COUNT {
    return Err(Error::Proto(ProtoError::LengthLimit {
      what: "field count",
      len: count,
    }));
  }
  Ok(count)
}

fn row_description(body: &[u8]) -> Result<Vec<Column>> {
  let mut reader = Reader::new(body);
  let count = field_count(reader.i16()?)?;
  let mut column_li = Vec::with_capacity(count);
  for _ in 0..count {
    let name = String::from(reader.cstr()?);
    let _table_oid = reader.u32()?;
    let _attnum = reader.i16()?;
    let type_oid = reader.u32()?;
    let _type_len = reader.i16()?;
    let _type_mod = reader.i32()?;
    let format = FormatCode::from_i16(reader.i16()?).ok_or(ProtoError::BadValue("format code"))?;
    column_li.push(Column {
      name,
      type_oid,
      format,
    });
  }
  reader.finish()?;
  Ok(column_li)
}

fn read_pk_index(
  body: &[u8],
  pk_name_li: &[String],
  pk_index_li: &mut Option<Vec<usize>>,
) -> Result<()> {
  let column_li = row_description(body)?;
  let mut index_li = Vec::with_capacity(pk_name_li.len());
  for name in pk_name_li {
    let index = column_li
      .iter()
      .position(|column| column.name.eq_ignore_ascii_case(name))
      .ok_or_else(|| Error::Invalid(format!("primary key column `{name}` is not selected")))?;
    index_li.push(index);
  }
  *pk_index_li = Some(index_li);
  Ok(())
}

/// Digest of one row and the key values that form the next cursor.
type RowDigest = ([u8; 32], Vec<Option<String>>);

fn hash_row(body: &[u8], pk_index_li: Option<&[usize]>) -> Result<RowDigest> {
  let row = data_row_ref(body)?;
  let index_li =
    pk_index_li.ok_or_else(|| Error::Invalid(String::from("DataRow before RowDescription")))?;
  let mut key_li = Vec::with_capacity(index_li.len());
  for index in index_li {
    let cell = row
      .get(*index)
      .copied()
      .flatten()
      .ok_or_else(|| Error::Invalid(String::from("primary key column is NULL")))?;
    key_li.push(Some(String::from_utf8_lossy(cell).into_owned()));
  }
  Ok((row_hash(&row), key_li))
}

fn data_row(body: &[u8]) -> Result<Row> {
  Ok(
    data_row_ref(body)?
      .into_iter()
      .map(|cell| cell.map(<[u8]>::to_vec))
      .collect(),
  )
}

fn data_row_ref(body: &[u8]) -> Result<RowRef<'_>> {
  let mut reader = Reader::new(body);
  let count = field_count(reader.i16()?)?;
  let mut row = Vec::with_capacity(count);
  for _ in 0..count {
    let len = reader.i32()?;
    if len == -1 {
      row.push(None);
    } else {
      let len =
        usize::try_from(len).map_err(|_| ProtoError::BadNumber("column length", i64::from(len)))?;
      row.push(Some(reader.take(len)?));
    }
  }
  reader.finish()?;
  Ok(row)
}

fn row_hash(row: &[Option<&[u8]>]) -> [u8; 32] {
  let mut buffer = Vec::new();
  for cell in row {
    match cell {
      Some(raw) => {
        buffer.push(1);
        buffer.extend_from_slice(&(raw.len() as u64).to_le_bytes());
        buffer.extend_from_slice(raw);
      }
      None => buffer.push(0),
    }
  }
  ihash::hash256(&buffer)
}

fn combine(left: [u8; 32], right: [u8; 32]) -> [u8; 32] {
  let mut buffer = [0_u8; 64];
  buffer[..32].copy_from_slice(&left);
  buffer[32..].copy_from_slice(&right);
  ihash::hash256(&buffer)
}

fn cstr_body(body: &[u8]) -> Result<&str> {
  let mut reader = Reader::new(body);
  let text = reader.cstr()?;
  reader.finish()?;
  Ok(text)
}

fn server_error(body: &[u8]) -> Error {
  match parse_error_body(body) {
    Ok(error) => Error::Server(Box::new(error)),
    Err(error) => error,
  }
}

fn parse_error_body(body: &[u8]) -> Result<ServerError> {
  let mut reader = Reader::new(body);
  let mut error = ServerError {
    sqlstate: String::from("XX000"),
    severity: String::from("ERROR"),
    message: String::new(),
    detail: None,
    hint: None,
  };
  loop {
    let field = reader.u8()?;
    if field == 0 {
      break;
    }
    let value = reader.cstr()?;
    match field {
      b'S' | b'V' => error.severity = String::from(value),
      b'C' => error.sqlstate = String::from(value),
      b'M' => error.message = String::from(value),
      b'D' => error.detail = Some(String::from(value)),
      b'H' => error.hint = Some(String::from(value)),
      _ => {}
    }
  }
  reader.finish()?;
  if error.message.is_empty() {
    error.message = String::from("server reported an error without a message");
  }
  Ok(error)
}

#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared TLS config"
)]
fn tls_connector(mode: SslMode) -> Result<TlsConnector> {
  // Resolve the process-default provider once. `ClientConfig::builder()`
  // installs the provider selected by the enabled rustls crate features, which
  // replaces the deprecated ring-specific constructor.
  let alg = CryptoProvider::get_default().map_or_else(
    || {
      ClientConfig::builder()
        .crypto_provider()
        .signature_verification_algorithms
    },
    |provider| provider.signature_verification_algorithms,
  );
  let config = match mode {
    SslMode::VerifyFull => ClientConfig::builder()
      .with_root_certificates(load_root_store()?)
      .with_no_client_auth(),
    SslMode::VerifyCa => {
      let verifier = VerifyChain {
        root: load_root_store()?,
        alg,
      };
      ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(sync::Arc::new(verifier))
        .with_no_client_auth()
    }
    _ => ClientConfig::builder()
      .dangerous()
      .with_custom_certificate_verifier(sync::Arc::new(NoVerify { alg }))
      .with_no_client_auth(),
  };
  Ok(TlsConnector::new(sync::Arc::new(config)))
}

fn load_root_store() -> Result<RootCertStore> {
  if let Some(path) = env::var_os("SSL_CERT_FILE") {
    return load_pem_file(Path::new(&path));
  }
  for path in DEFAULT_CA_FILE_LI {
    if let Ok(store) = load_pem_file(Path::new(path)) {
      return Ok(store);
    }
  }
  if let Some(dir) = env::var_os("SSL_CERT_DIR") {
    return load_pem_dir(Path::new(&dir));
  }
  Err(Error::TlsTrust(format!(
    "no CA bundle found in {DEFAULT_CA_FILE_LI:?}"
  )))
}

fn load_pem_file(path: &Path) -> Result<RootCertStore> {
  let file = fs::File::open(path)
    .map_err(|error| Error::TlsTrust(format!("{}: {error}", path.display())))?;
  let mut reader = io::BufReader::new(file);
  let cert_li = rustls_pemfile::certs(&mut reader)
    .collect::<StdResult<Vec<_>, _>>()
    .map_err(|error| Error::TlsTrust(format!("{}: {error}", path.display())))?;
  if cert_li.is_empty() {
    return Err(Error::TlsTrust(format!(
      "{} contains no certificate",
      path.display()
    )));
  }
  add_cert_li(cert_li)
}

fn load_pem_dir(dir: &Path) -> Result<RootCertStore> {
  let entry_li =
    fs::read_dir(dir).map_err(|error| Error::TlsTrust(format!("{}: {error}", dir.display())))?;
  let mut store = RootCertStore::empty();
  let mut loaded = false;
  for entry in entry_li.flatten() {
    let path = entry.path();
    if !path.is_file() {
      continue;
    }
    let Ok(file) = fs::File::open(&path) else {
      continue;
    };
    let mut reader = io::BufReader::new(file);
    let Ok(cert_li) = rustls_pemfile::certs(&mut reader).collect::<StdResult<Vec<_>, _>>() else {
      continue;
    };
    if cert_li.is_empty() {
      continue;
    }
    store = add_cert_li_into(store, cert_li)?;
    loaded = true;
  }
  if loaded {
    Ok(store)
  } else {
    Err(Error::TlsTrust(format!(
      "{} contains no certificate",
      dir.display()
    )))
  }
}

fn add_cert_li(cert_li: Vec<CertificateDer<'static>>) -> Result<RootCertStore> {
  add_cert_li_into(RootCertStore::empty(), cert_li)
}

fn add_cert_li_into(
  mut store: RootCertStore,
  cert_li: Vec<CertificateDer<'static>>,
) -> Result<RootCertStore> {
  for cert in cert_li {
    store
      .add(cert)
      .map_err(|_| Error::TlsTrust(String::from("invalid trust anchor")))?;
  }
  Ok(store)
}

/// Certificate verifier used by the non-verifying TLS modes.
struct NoVerify {
  /// Signature algorithms accepted by the process crypto provider.
  alg: WebPkiSupportedAlgorithms,
}

impl fmt::Debug for NoVerify {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("NoVerify").finish_non_exhaustive()
  }
}

impl ServerCertVerifier for NoVerify {
  fn verify_server_cert(
    &self,
    _end_entity: &CertificateDer<'_>,
    _intermediate_li: &[CertificateDer<'_>],
    _server_name: &ServerName<'_>,
    _ocsp_response: &[u8],
    _now: UnixTime,
  ) -> StdResult<ServerCertVerified, rustls::Error> {
    Ok(ServerCertVerified::assertion())
  }

  fn verify_tls12_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> StdResult<HandshakeSignatureValid, rustls::Error> {
    verify_tls12_signature(message, cert, dss, &self.alg)
  }

  fn verify_tls13_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> StdResult<HandshakeSignatureValid, rustls::Error> {
    verify_tls13_signature(message, cert, dss, &self.alg)
  }

  fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
    self.alg.supported_schemes()
  }
}

/// Chain-only verifier used by `sslmode=verify-ca`.
struct VerifyChain {
  /// Trust anchors loaded from the configured bundle.
  root: RootCertStore,
  /// Signature algorithms accepted by the crypto provider.
  alg: WebPkiSupportedAlgorithms,
}

impl fmt::Debug for VerifyChain {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("VerifyChain").finish_non_exhaustive()
  }
}

impl ServerCertVerifier for VerifyChain {
  fn verify_server_cert(
    &self,
    end_entity: &CertificateDer<'_>,
    intermediate_li: &[CertificateDer<'_>],
    _server_name: &ServerName<'_>,
    _ocsp_response: &[u8],
    now: UnixTime,
  ) -> StdResult<ServerCertVerified, rustls::Error> {
    let cert = ParsedCertificate::try_from(end_entity)?;
    verify_server_cert_signed_by_trust_anchor(
      &cert,
      &self.root,
      intermediate_li,
      now,
      self.alg.all,
    )?;
    Ok(ServerCertVerified::assertion())
  }

  fn verify_tls12_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> StdResult<HandshakeSignatureValid, rustls::Error> {
    verify_tls12_signature(message, cert, dss, &self.alg)
  }

  fn verify_tls13_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> StdResult<HandshakeSignatureValid, rustls::Error> {
    verify_tls13_signature(message, cert, dss, &self.alg)
  }

  fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
    self.alg.supported_schemes()
  }
}

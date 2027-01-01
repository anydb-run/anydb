//! Minimal admin HTTP client and token loading shared by the operational commands.
//!
//! The client forwards requests directly to the management HTTP routes and never
//! reimplements server-side validation. API tokens are read only from the
//! environment, standard input, or a strict `0600` file, and are never echoed in
//! diagnostics.

use core::time::Duration;
#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::{
  env::{self, VarError},
  fs,
  io::{self, Read},
  path::Path,
};

use anydb_pg_net::{StreamCfg, dial};
use clap_args::{
  ArgAction,
  clap::{Arg, ArgMatches},
};
use hio::buf::{AsyncReadRent, WriteRentExt};
use hio_conn::Endpoint;
use hio_exec::timeout;
use serde::{Deserialize, de::DeserializeOwned};

use super::{number, u32_number};
use crate::error::{Error, Result};

/// Environment variable carrying the management API token.
pub const TOKEN_ENV: &str = "ANYDB_API_TOKEN";
/// Environment variable overriding the management HTTP address.
pub const ADMIN_ADDR_ENV: &str = "ANYDB_ADMIN_ADDR";
/// Default management HTTP endpoint address.
pub const DEFAULT_ADMIN_ADDR: &str = "127.0.0.1:9100";

/// Deadline of one admin HTTP exchange.
const ADMIN_HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// Largest raw admin HTTP response accepted from the peer.
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// Arguments selecting the management endpoint and the token source.
#[must_use]
pub fn arg_li() -> Vec<Arg> {
  vec![
    Arg::new("admin-addr")
      .long("admin-addr")
      .value_name("HOST:PORT")
      .help("Management HTTP endpoint, default 127.0.0.1:9100 or ANYDB_ADMIN_ADDR"),
    Arg::new("token-file")
      .long("token-file")
      .value_name("PATH")
      .help("Read the adb1 API token from a file with strict 0600 permissions"),
    Arg::new("token-stdin")
      .long("token-stdin")
      .action(ArgAction::SetTrue)
      .help("Read the adb1 API token from standard input"),
  ]
}

/// One decoded management HTTP reply.
#[derive(Debug, Clone)]
pub struct HttpResponse {
  /// HTTP status code.
  pub status: u16,
  /// Response body as text.
  pub body: String,
}

/// Management HTTP client bound to one endpoint and one API token.
pub struct AdminClient {
  /// Destination host name or address.
  host: String,
  /// Destination port.
  port: u16,
  /// Bearer token; never rendered in debug output or errors.
  token: String,
}

impl AdminClient {
  /// Builds a client from command-line endpoint and token source arguments.
  pub fn from_matches(matches: &ArgMatches) -> Result<Self> {
    let (host, port) = resolve_addr(matches)?;
    let token = resolve_token(matches)?;
    Ok(Self { host, port, token })
  }

  /// Returns the tenant identifier carried by the `adb1` bearer token.
  pub fn tenant_id(&self) -> Result<u64> {
    token_tenant_id(&self.token)
  }

  /// Sends one JSON request and rejects non-2xx replies with a safe diagnostic.
  pub async fn request(
    &self,
    method: &str,
    path: &str,
    body: Option<&str>,
  ) -> Result<HttpResponse> {
    let mut head = String::new();
    let host_header = if self.host.contains(':') {
      format!("[{}]:{}", self.host, self.port)
    } else {
      format!("{}:{}", self.host, self.port)
    };
    head.push_str(&format!(
      "{method} {path} HTTP/1.1\r\nHost: {host_header}\r\nAuthorization: Bearer {}\r\nAccept: application/json\r\nConnection: close\r\n",
      self.token
    ));
    if let Some(payload) = body {
      head.push_str(&format!(
        "Content-Type: application/json\r\nContent-Length: {}\r\n",
        payload.len()
      ));
    }
    head.push_str("\r\n");
    if let Some(payload) = body {
      head.push_str(payload);
    }
    let label = format!("{}:{}", self.host, self.port);
    let raw = match timeout(
      ADMIN_HTTP_TIMEOUT,
      roundtrip(&self.host, self.port, head.into_bytes()),
    )
    .await
    {
      Ok(result) => result?,
      Err(_) => return Err(Error::ProbeTimeout(label)),
    };
    let resp = parse_response(&raw)?;
    self.check_status(resp, method, path)
  }

  /// Rejects a non-2xx reply and redacts the token from any server detail.
  fn check_status(&self, resp: HttpResponse, method: &str, path: &str) -> Result<HttpResponse> {
    if (200..300).contains(&resp.status) {
      return Ok(resp);
    }
    let detail = self.redact(&error_detail(&resp.body));
    let suffix = if detail.is_empty() {
      String::new()
    } else {
      format!(": {detail}")
    };
    let message = match resp.status {
      401 => format!(
        "{method} {path}: unauthorized; supply a valid adb1 API token via ANYDB_API_TOKEN, --token-stdin, or a 0600 --token-file"
      ),
      403 => format!(
        "{method} {path}: forbidden; the adb1 API token lacks the required tenant, engine, or root CLUSTER_ADMIN capability"
      ),
      status => format!("{method} {path}: admin API returned status {status}"),
    };
    Err(Error::Admin(format!("{message}{suffix}")))
  }

  /// Returns a redacted error for a 2xx JSON reply whose `ok` field is `false`.
  pub fn failed_reply(&self, resp: &HttpResponse, operation: &str) -> Error {
    let detail = self.redact(&error_detail(&resp.body));
    if detail.is_empty() {
      Error::Admin(format!("{operation} failed"))
    } else {
      Error::Admin(format!("{operation} failed: {detail}"))
    }
  }

  /// Replaces any accidental echo of the bearer token in server text.
  fn redact(&self, text: &str) -> String {
    text.replace(&self.token, "[redacted]")
  }
}

/// Extracts the tenant identifier from one `adb1.<tenant>.<key>.<secret>` token.
fn token_tenant_id(token: &str) -> Result<u64> {
  let mut part_li = token.splitn(4, '.');
  let (Some(prefix), Some(tenant), Some(key_id), Some(secret)) = (
    part_li.next(),
    part_li.next(),
    part_li.next(),
    part_li.next(),
  ) else {
    return Err(malformed_token());
  };
  if prefix != "adb1" || key_id.is_empty() || secret.is_empty() {
    return Err(malformed_token());
  }
  tenant
    .parse::<u64>()
    .ok()
    .filter(|id| *id > 0)
    .ok_or_else(malformed_token)
}

fn malformed_token() -> Error {
  Error::Invalid(String::from("adb1 API token is malformed"))
}

/// Reads an environment variable, failing explicitly on invalid UTF-8 without
/// exposing the raw bytes.
fn read_env_var(name: &str) -> Result<Option<String>> {
  match env::var(name) {
    Ok(value) => Ok(Some(value)),
    Err(VarError::NotPresent) => Ok(None),
    Err(VarError::NotUnicode(_)) => Err(Error::Invalid(format!("{name} contains invalid UTF-8"))),
  }
}

/// Resolves the management endpoint from arguments, environment, or default.
fn resolve_addr(matches: &ArgMatches) -> Result<(String, u16)> {
  let raw = match matches.get_one::<String>("admin-addr").cloned() {
    Some(value) if !value.trim().is_empty() => value,
    Some(_) => String::from(DEFAULT_ADMIN_ADDR),
    None => match read_env_var(ADMIN_ADDR_ENV)? {
      Some(value) if !value.trim().is_empty() => value,
      _ => String::from(DEFAULT_ADMIN_ADDR),
    },
  };
  parse_addr(&raw)
}

/// Parses one `HOST:PORT` management endpoint.
fn parse_addr(raw: &str) -> Result<(String, u16)> {
  let raw = raw.trim();
  if raw.contains("://") {
    return Err(Error::Invalid(format!(
      "invalid admin address `{raw}`: expected HOST:PORT without a URL scheme"
    )));
  }
  let (host, port_text) = raw
    .rsplit_once(':')
    .ok_or_else(|| Error::Invalid(format!("invalid admin address `{raw}`: expected HOST:PORT")))?;
  let host = host
    .strip_prefix('[')
    .and_then(|value| value.strip_suffix(']'))
    .unwrap_or(host);
  if host.is_empty() || !host.bytes().all(|byte| byte.is_ascii_graphic()) {
    return Err(Error::Invalid(format!(
      "invalid admin address `{raw}`: invalid host"
    )));
  }
  let port = port_text
    .parse::<u16>()
    .ok()
    .filter(|port| *port > 0)
    .ok_or_else(|| Error::Invalid(format!("invalid admin port `{port_text}`")))?;
  Ok((host.to_owned(), port))
}

/// Resolves the API token from the process environment when no flag is given.
pub fn resolve_token(matches: &ArgMatches) -> Result<String> {
  let env_value =
    if matches.get_flag("token-stdin") || matches.get_one::<String>("token-file").is_some() {
      None
    } else {
      read_env_var(TOKEN_ENV)?
    };
  resolve_token_with_env(matches, env_value.as_deref())
}

/// Resolves the API token against an explicit environment value.
///
/// Supplying the environment value makes the source precedence testable
/// without mutating the process environment.
pub fn resolve_token_with_env(matches: &ArgMatches, env_value: Option<&str>) -> Result<String> {
  let use_stdin = matches.get_flag("token-stdin");
  let file_path = matches.get_one::<String>("token-file").map(String::as_str);
  if use_stdin && file_path.is_some() {
    return Err(Error::Invalid(String::from(
      "use only one of --token-stdin and --token-file",
    )));
  }
  let raw = if use_stdin {
    read_stdin_token()?
  } else if let Some(path) = file_path {
    read_token_file(Path::new(path))?
  } else {
    let value = env_value.unwrap_or("");
    if value.trim().is_empty() {
      return Err(missing_token());
    }
    value.to_owned()
  };
  validate_token(&raw)
}

/// Builds the missing-token diagnostic that names the safe sources only.
fn missing_token() -> Error {
  Error::Invalid(format!(
    "missing adb1 API token: set {TOKEN_ENV}, pass --token-stdin, or use --token-file with a 0600 file"
  ))
}

/// Reads one private text value from standard input.
pub fn read_private_stdin(subject: &str) -> Result<String> {
  let mut raw = String::new();
  io::stdin().read_to_string(&mut raw)?;
  if raw.trim().is_empty() {
    return Err(Error::Invalid(format!(
      "standard input did not contain {subject}"
    )));
  }
  Ok(raw)
}

/// Reads one token from standard input.
fn read_stdin_token() -> Result<String> {
  read_private_stdin("an API token")
}

/// Reads one token file after enforcing strict `0600` permissions on Unix.
fn read_token_file(path: &Path) -> Result<String> {
  read_private_file(path, "token file")
}

/// Reads one private text file after enforcing strict `0600` permissions on Unix.
///
/// Symbolic links, non-regular files, non-`0600` modes and descriptor races are
/// rejected before any bytes are returned to the caller.
pub fn read_private_file(path: &Path, label: &str) -> Result<String> {
  let meta = fs::symlink_metadata(path)
    .map_err(|err| Error::Invalid(format!("{label} `{}` is unreadable: {err}", path.display())))?;
  if meta.file_type().is_symlink() {
    return Err(Error::Invalid(format!(
      "{label} `{}` must not be a symbolic link",
      path.display()
    )));
  }
  if !meta.is_file() {
    return Err(Error::Invalid(format!(
      "{label} `{}` is not a regular file",
      path.display()
    )));
  }
  #[cfg(unix)]
  {
    read_private_file_unix(path, &meta, label)
  }
  #[cfg(not(unix))]
  {
    let _ = meta;
    Err(Error::Invalid(format!(
      "{label} `{}` permission checks require a unix host",
      path.display()
    )))
  }
}

/// Reads one private file and revalidates the opened descriptor against races.
#[cfg(unix)]
fn read_private_file_unix(path: &Path, meta: &fs::Metadata, label: &str) -> Result<String> {
  let mode = meta.permissions().mode() & 0o777;
  if mode != 0o600 {
    return Err(Error::Invalid(format!(
      "{label} `{}` must have strict 0600 permissions, got {mode:04o}",
      path.display()
    )));
  }
  let mut file = fs::File::open(path)
    .map_err(|err| Error::Invalid(format!("{label} `{}` is unreadable: {err}", path.display())))?;
  let opened = file
    .metadata()
    .map_err(|err| Error::Invalid(format!("{label} `{}` is unreadable: {err}", path.display())))?;
  if !opened.is_file() {
    return Err(Error::Invalid(format!(
      "{label} `{}` is not a regular file",
      path.display()
    )));
  }
  let opened_mode = opened.permissions().mode() & 0o777;
  if opened_mode != 0o600 {
    return Err(Error::Invalid(format!(
      "{label} `{}` must have strict 0600 permissions, got {opened_mode:04o}",
      path.display()
    )));
  }
  if opened.dev() != meta.dev() || opened.ino() != meta.ino() {
    return Err(Error::Invalid(format!(
      "{label} `{}` changed while being opened",
      path.display()
    )));
  }
  let mut raw = String::new();
  file
    .read_to_string(&mut raw)
    .map_err(|err| Error::Invalid(format!("{label} `{}` is unreadable: {err}", path.display())))?;
  if raw.trim().is_empty() {
    return Err(Error::Invalid(format!(
      "{label} `{}` is empty",
      path.display()
    )));
  }
  Ok(raw)
}

/// Trims and validates one bearer token without exposing it in errors.
fn validate_token(raw: &str) -> Result<String> {
  let token = raw.trim();
  if token.is_empty() {
    return Err(Error::Invalid(String::from("API token is empty")));
  }
  if !token.bytes().all(|byte| byte.is_ascii_graphic()) {
    return Err(Error::Invalid(String::from(
      "API token contains invalid characters",
    )));
  }
  Ok(token.to_owned())
}

/// Dials the endpoint, sends the raw request, and reads the reply to EOF.
async fn roundtrip(host: &str, port: u16, request: Vec<u8>) -> Result<Vec<u8>> {
  let stream = dial(Endpoint::Tcp { host, port }, StreamCfg::default())
    .await
    .map_err(|err| Error::Connect(err.to_string()))?;
  let mut io = stream.into_inner();
  let (written, _) = io.write_all(request).await;
  written.map_err(|err| Error::Connect(format!("admin HTTP write failed: {err}")))?;
  let mut raw = Vec::new();
  loop {
    let (result, chunk) = io.read(vec![0_u8; 16 * 1024]).await;
    let count = result.map_err(|err| Error::Connect(format!("admin HTTP read failed: {err}")))?;
    if count == 0 {
      break;
    }
    if raw.len().saturating_add(count) > MAX_RESPONSE_BYTES {
      return Err(Error::Invalid(String::from(
        "admin HTTP response exceeds the size limit",
      )));
    }
    raw.extend_from_slice(&chunk[..count]);
  }
  Ok(raw)
}

/// Parses one HTTP/1.1 status line and response body.
fn parse_response(raw: &[u8]) -> Result<HttpResponse> {
  let head_end = raw
    .windows(4)
    .position(|window| {
      window[0] == b'\r' && window[1] == b'\n' && window[2] == b'\r' && window[3] == b'\n'
    })
    .ok_or_else(|| Error::Invalid(String::from("malformed admin HTTP response")))?;
  let head = str::from_utf8(&raw[..head_end])
    .map_err(|_| Error::Invalid(String::from("malformed admin HTTP response")))?;
  let mut head_line_li = head.split("\r\n");
  let status_line = head_line_li
    .next()
    .ok_or_else(|| Error::Invalid(String::from("malformed admin HTTP status line")))?;
  let status = status_line
    .split_whitespace()
    .nth(1)
    .and_then(|value| value.parse::<u16>().ok())
    .ok_or_else(|| Error::Invalid(String::from("malformed admin HTTP status line")))?;
  let chunked = head_line_li.any(|line| {
    let Some((name, value)) = line.split_once(':') else {
      return false;
    };
    name.trim().eq_ignore_ascii_case("transfer-encoding")
      && value
        .split(',')
        .any(|part| part.trim().eq_ignore_ascii_case("chunked"))
  });
  let body_bytes = &raw[head_end + 4..];
  let body = if chunked {
    decode_chunked(body_bytes)?
  } else {
    String::from_utf8_lossy(body_bytes).into_owned()
  };
  Ok(HttpResponse { status, body })
}

/// Finds the first CRLF delimiter in a byte slice.
fn find_crlf(raw: &[u8]) -> Option<usize> {
  raw
    .windows(2)
    .position(|window| window[0] == b'\r' && window[1] == b'\n')
}

/// Decodes one HTTP/1.1 chunked transfer-coding body.
fn decode_chunked(mut rest: &[u8]) -> Result<String> {
  let mut decoded = Vec::new();
  loop {
    let line_end = find_crlf(rest)
      .ok_or_else(|| Error::Invalid(String::from("malformed chunked admin HTTP response")))?;
    let size_part = rest[..line_end]
      .split(|byte| *byte == b';')
      .next()
      .ok_or_else(|| Error::Invalid(String::from("malformed chunk size")))?;
    let size_text = str::from_utf8(size_part)
      .map_err(|_| Error::Invalid(String::from("malformed chunk size")))?;
    let trimmed = size_text.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|byte| byte.is_ascii_hexdigit()) {
      return Err(Error::Invalid(String::from("malformed chunk size")));
    }
    let size = usize::from_str_radix(trimmed, 16)
      .map_err(|_| Error::Invalid(String::from("malformed chunk size")))?;
    rest = &rest[line_end + 2..];
    if size == 0 {
      if rest.is_empty() {
        return Err(Error::Invalid(String::from(
          "truncated chunked admin HTTP response",
        )));
      }
      if rest.starts_with(b"\r\n") {
        rest = &rest[2..];
      } else {
        let trailer_end = rest
          .windows(4)
          .position(|window| {
            window[0] == b'\r' && window[1] == b'\n' && window[2] == b'\r' && window[3] == b'\n'
          })
          .ok_or_else(|| Error::Invalid(String::from("malformed chunked trailer")))?;
        rest = &rest[trailer_end + 4..];
      }
      if !rest.is_empty() {
        return Err(Error::Invalid(String::from("malformed chunked trailer")));
      }
      break;
    }
    if rest.len() < size {
      return Err(Error::Invalid(String::from(
        "truncated chunked admin HTTP response",
      )));
    }
    decoded.extend_from_slice(&rest[..size]);
    rest = &rest[size..];
    if !rest.starts_with(b"\r\n") {
      return Err(Error::Invalid(String::from(
        "malformed chunked admin HTTP response",
      )));
    }
    rest = &rest[2..];
  }
  String::from_utf8(decoded)
    .map_err(|_| Error::Invalid(String::from("invalid UTF-8 in chunked admin HTTP response")))
}

/// Extracts the compact `error` field from a JSON error body when present.
fn error_detail(body: &str) -> String {
  #[derive(Deserialize, Default)]
  struct ErrorBody {
    #[serde(default)]
    error: Option<String>,
  }
  sonic_rs::from_slice::<ErrorBody>(body.as_bytes())
    .ok()
    .and_then(|parsed| parsed.error)
    .map(|message| message.trim().to_owned())
    .filter(|message| !message.is_empty())
    .unwrap_or_default()
}

/// Deserializes one JSON response body without echoing it on failure.
pub fn parse_json<T: DeserializeOwned>(resp: &HttpResponse) -> Result<T> {
  sonic_rs::from_slice(resp.body.as_bytes())
    .map_err(|_| Error::Invalid(String::from("invalid admin API JSON response")))
}

/// Reads one JSON request file without echoing its contents in errors.
pub fn read_json_file(path: &str, label: &str) -> Result<String> {
  let text = fs::read_to_string(path)
    .map_err(|err| Error::Invalid(format!("{label} `{path}` is unreadable: {err}")))?;
  if text.trim().is_empty() {
    return Err(Error::Invalid(format!("{label} `{path}` is empty")));
  }
  Ok(text)
}

/// Reads a required unsigned `u64` option.
pub fn required_u64(matches: &ArgMatches, id: &str) -> Result<u64> {
  number(matches, id)?.ok_or_else(|| Error::Invalid(format!("missing `--{id}`")))
}

/// Reads a required unsigned `u32` option.
pub fn required_u32(matches: &ArgMatches, id: &str) -> Result<u32> {
  let value =
    u32_number(matches, id)?.ok_or_else(|| Error::Invalid(format!("missing `--{id}`")))?;
  u32::try_from(value)
    .map_err(|_| Error::Invalid(format!("`{id}` value `{value}` exceeds the u32 range")))
}

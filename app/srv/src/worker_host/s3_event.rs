//! Compact binary outbox payload for internal S3 object trigger events.

use anydb_spi_worker::{WorkerErr, WorkerResult};

/// Fixed 3-byte magic identifying serialized [`S3EventPayload`] frames.
pub const S3_EVENT_PAYLOAD_MAGIC: [u8; 3] = *b"S3E";

/// Current wire format version for [`S3EventPayload`].
pub const S3_EVENT_PAYLOAD_VERSION: u8 = 1;

/// Event kind tag carried inside [`S3EventPayload`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum S3EventKind {
  /// Object created or overwritten (`put`).
  Put = 1,
  /// Object deleted (`delete`).
  Delete = 2,
}

impl S3EventKind {
  /// Returns the single-byte wire discriminant.
  #[inline]
  #[must_use]
  pub const fn code(self) -> u8 {
    self as u8
  }

  /// Decodes a single-byte wire discriminant.
  #[inline]
  #[must_use]
  pub const fn from_code(raw: u8) -> Option<Self> {
    match raw {
      1 => Some(Self::Put),
      2 => Some(Self::Delete),
      _ => None,
    }
  }

  /// Returns the trigger event kind string (`"put"` or `"delete"`).
  #[inline]
  #[must_use]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Put => "put",
      Self::Delete => "delete",
    }
  }
}

/// Compact binary outbox payload for internal S3 object triggers (`put` / `delete`).
///
/// `bucket` and `key` already live in `OutboxEnvelope::source_path`
/// (`s3/{binding}/{key}`), so this payload avoids duplicating those strings
/// and carries only the event kind tag, optional object size, and forward
/// `#[icode(default)]` extension slots.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct S3EventPayload {
  /// Single-byte event discriminant ([`S3EventKind`]).
  pub kind: u8,
  /// Object byte size for `put` events, `None` for `delete`.
  pub size: Option<u64>,
  /// Reserved forward-compatible ETag extension slot.
  #[icode(default)]
  pub etag: Option<String>,
  /// Reserved forward-compatible content-type extension slot.
  #[icode(default)]
  pub content_type: Option<String>,
}

impl S3EventPayload {
  /// Builds one `put` event payload carrying the written object byte size.
  #[inline]
  #[must_use]
  pub const fn put(size: u64) -> Self {
    Self {
      kind: S3EventKind::Put.code(),
      size: Some(size),
      etag: None,
      content_type: None,
    }
  }

  /// Builds one `delete` event payload.
  #[inline]
  #[must_use]
  pub const fn delete() -> Self {
    Self {
      kind: S3EventKind::Delete.code(),
      size: None,
      etag: None,
      content_type: None,
    }
  }

  /// Validates and returns the typed [`S3EventKind`].
  #[inline]
  pub fn event_kind(&self) -> WorkerResult<S3EventKind> {
    S3EventKind::from_code(self.kind)
      .ok_or_else(|| WorkerErr::Obj(format!("unknown s3 event kind {}", self.kind).into()))
  }

  /// Encodes this payload with the fixed `S3E` magic and single-byte version header.
  pub fn encode(&self) -> WorkerResult<Vec<u8>> {
    let _ = self.event_kind()?;
    let body = icode::encode(self);
    let mut out = Vec::with_capacity(S3_EVENT_PAYLOAD_MAGIC.len() + 1 + body.len());
    out.extend_from_slice(&S3_EVENT_PAYLOAD_MAGIC);
    out.push(S3_EVENT_PAYLOAD_VERSION);
    out.extend_from_slice(&body);
    Ok(out)
  }

  /// Decodes one framed [`S3EventPayload`], rejecting wrong magic, version, or kind.
  pub fn decode(raw: &[u8]) -> WorkerResult<Self> {
    let Some(rest) = raw.strip_prefix(&S3_EVENT_PAYLOAD_MAGIC) else {
      return Err(WorkerErr::Obj(Box::from("invalid s3 event payload magic")));
    };
    let Some((&version, body)) = rest.split_first() else {
      return Err(WorkerErr::Obj(Box::from(
        "truncated s3 event payload version",
      )));
    };
    if version != S3_EVENT_PAYLOAD_VERSION {
      return Err(WorkerErr::Obj(
        format!("unsupported s3 event payload version {version}").into(),
      ));
    }
    let payload: Self = icode::decode(body)
      .map_err(|err| WorkerErr::Obj(format!("corrupt s3 event payload: {err}").into()))?;
    let _ = payload.event_kind()?;
    Ok(payload)
  }
}

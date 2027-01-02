//! Deterministic object-storage keys and blob references for mail message bodies.

use crate::model::{ObjBlobRef, Placement};

/// Structured integer coordinate identifying one immutable mail object body.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, icode::Encode, icode::Decode)]
pub enum MailBlobCoord {
  /// Unset / default placeholder coordinate.
  #[default]
  None,
  /// Raw `.eml` object for a mailbox message (`mail/{tenant_id}/{account_id}/{message_id}/raw.eml`).
  Raw {
    /// Owning tenant identifier.
    tenant_id: u64,
    /// Mailbox account identifier.
    account_id: u64,
    /// Message identifier.
    message_id: u64,
  },
  /// MIME attachment object (`mail/{tenant_id}/{account_id}/{message_id}/part/{part_idx}`).
  Part {
    /// Owning tenant identifier.
    tenant_id: u64,
    /// Mailbox account identifier.
    account_id: u64,
    /// Message identifier.
    message_id: u64,
    /// Attachment part index.
    part_idx: u16,
  },
  /// Forwarded message body (`mail/{tenant_id}/forward/{outbox_id}`).
  Forward {
    /// Owning tenant identifier.
    tenant_id: u64,
    /// Outbox identifier.
    outbox_id: u64,
  },
  /// Worker-routed message body (`mail/{tenant_id}/worker/{message_id}`).
  Worker {
    /// Owning tenant identifier.
    tenant_id: u64,
    /// Worker message identifier.
    message_id: u64,
  },
}

impl MailBlobCoord {
  /// Parses a canonical mail object key (`mail/{tenant_id}/...`) into its exact coordinate.
  #[must_use]
  pub fn parse_object_key(object_key: &str) -> Option<Self> {
    let rest = object_key.strip_prefix("mail/")?;
    let (tenant_str, tail) = rest.split_once('/')?;
    let Ok(tenant_id) = tenant_str.parse::<u64>() else {
      return None;
    };
    if tenant_id == 0 {
      return None;
    }
    if let Some(outbox_str) = tail.strip_prefix("forward/") {
      let Ok(outbox_id) = outbox_str.parse::<u64>() else {
        return None;
      };
      return Some(Self::Forward {
        tenant_id,
        outbox_id,
      });
    }
    if let Some(msg_str) = tail.strip_prefix("worker/") {
      let Ok(message_id) = msg_str.parse::<u64>() else {
        return None;
      };
      return Some(Self::Worker {
        tenant_id,
        message_id,
      });
    }
    let (acct_str, rest) = tail.split_once('/')?;
    let Ok(account_id) = acct_str.parse::<u64>() else {
      return None;
    };
    let (msg_str, leaf) = rest.split_once('/')?;
    let Ok(message_id) = msg_str.parse::<u64>() else {
      return None;
    };
    if leaf == "raw.eml" {
      return Some(Self::Raw {
        tenant_id,
        account_id,
        message_id,
      });
    }
    if let Some(part_str) = leaf.strip_prefix("part/") {
      let Ok(part_idx) = part_str.parse::<u16>() else {
        return None;
      };
      return Some(Self::Part {
        tenant_id,
        account_id,
        message_id,
        part_idx,
      });
    }
    None
  }
}

/// Deterministic raw `.eml` object key for one message.
pub fn raw_object_key(tenant_id: u64, account_id: u64, message_id: u64) -> String {
  format!("mail/{tenant_id}/{account_id}/{message_id}/raw.eml")
}

/// Deterministic attachment object key for one MIME part.
pub fn attachment_object_key(
  tenant_id: u64,
  account_id: u64,
  message_id: u64,
  part_idx: u16,
) -> String {
  format!("mail/{tenant_id}/{account_id}/{message_id}/part/{part_idx}")
}

/// Deterministic raw `.eml` object key for one routed forward outbox task.
pub fn forward_object_key(tenant_id: u64, outbox_id: u64) -> String {
  format!("mail/{tenant_id}/forward/{outbox_id}")
}

/// Deterministic raw `.eml` object key for one Worker-routed message.
pub fn worker_object_key(tenant_id: u64, message_id: u64) -> String {
  format!("mail/{tenant_id}/worker/{message_id}")
}

/// Builds an object reference from a structured integer coordinate and payload metadata.
pub fn coord_blob_ref(
  bucket_resource_id: u64,
  coord: MailBlobCoord,
  data: &[u8],
  placement: Placement,
) -> ObjBlobRef {
  ObjBlobRef {
    bucket_resource_id,
    coord,
    size_byte: data.len() as u64,
    content_hash: ihash::hash256(data),
    placement,
  }
}

/// Builds an object reference from canonical mail key text (`mail/{tenant_id}/...`) and payload
/// metadata. Non-canonical keys resolve to [`MailBlobCoord::None`]; prefer [`coord_blob_ref`].
pub fn blob_ref(
  bucket_resource_id: u64,
  object_key: &str,
  data: &[u8],
  placement: Placement,
) -> ObjBlobRef {
  let coord = match MailBlobCoord::parse_object_key(object_key) {
    Some(coord) => coord,
    None => MailBlobCoord::None,
  };
  coord_blob_ref(bucket_resource_id, coord, data, placement)
}

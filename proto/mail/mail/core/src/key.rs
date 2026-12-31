//! Deterministic object-storage keys and blob references for mail message bodies.

use crate::model::{ObjBlobRef, Placement};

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

/// Builds an object reference from deterministic key and payload metadata.
pub fn blob_ref(
  bucket_resource_id: u64,
  object_key: &str,
  data: &[u8],
  placement: Placement,
) -> ObjBlobRef {
  ObjBlobRef {
    bucket_resource_id,
    obj_key_hash: ihash::hash64(object_key.as_bytes()),
    size_byte: data.len() as u64,
    content_hash: ihash::hash256(data),
    placement,
  }
}

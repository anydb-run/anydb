//! Classification of PD resource group query failures.
//!
//! A missing resource group is a normal configuration check outcome, not a
//! transport failure. PD reports it either as a gRPC status whose message names
//! `ErrGroupNotExists` or as a business error text; only those exact shapes map
//! to `false`, so a broken or unreachable PD never looks like a missing group.

use anydb_grpc::GrpcError;

use crate::error::KvError;

/// gRPC status code for a missing resource.
const STATUS_NOT_FOUND: i32 = 5;
/// Stable PD error code of a missing resource group.
const ERR_GROUP_NOT_EXISTS: &str = "ErrGroupNotExists";
/// Human readable fragment of a missing resource group message.
const TXT_GROUP_DOES_NOT_EXIST: &str = "resource group does not exist";

/// Whether one PD diagnostic names a missing resource group.
pub(super) fn is_missing_group_message(message: &str) -> bool {
  message.contains(ERR_GROUP_NOT_EXISTS) || message.contains(TXT_GROUP_DOES_NOT_EXIST)
}

/// Whether one client failure means PD does not have the queried resource group.
pub(super) fn is_missing_group_error(error: &KvError) -> bool {
  match error {
    KvError::Grpc(GrpcError::Status(status)) => {
      status.code == STATUS_NOT_FOUND || is_missing_group_message(&status.message)
    }
    KvError::PdError { message, .. } => is_missing_group_message(message),
    _ => false,
  }
}

//! Generic ACL documents and their protocol records.

use core::fmt;

use anydb_base::{AuthCredential, EngineKind, OrgId, RoleId, Tso};
use hipstr::LocalHipStr;

use crate::{codec, error::Result};

/// Kind of one generic protocol ACL document.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum AclDocKind {
  /// One login user with its multi-password verifiers.
  #[default]
  User = 0,
  /// One RBAC role.
  Role = 1,
  /// One key/channel selector.
  Selector = 2,
  /// One command or resource rule.
  Rule = 3,
  /// One standalone password entry.
  Password = 4,
}

impl AclDocKind {
  /// Raw discriminant stored in the key and value.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }

  /// Decodes a raw discriminant.
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::User),
      1 => Some(Self::Role),
      2 => Some(Self::Selector),
      3 => Some(Self::Rule),
      4 => Some(Self::Password),
      _ => None,
    }
  }
}

/// One generic engine ACL document keyed by `(org, engine, kind, name)`.
///
/// The document carries every dynamic ACL fact the engines converge on:
/// multiple password verifiers, selectors, RBAC roles and an opaque rule
/// payload. A committed write reaches every peer through the org CDC stream,
/// so `ACL DIGEST` never needs an inter-node RPC.
#[derive(Clone, PartialEq, Eq)]
pub struct AclDoc {
  /// Org owning the document.
  pub org_id: OrgId,
  /// Protocol engine the document applies to.
  pub engine: EngineKind,
  /// Document kind.
  pub kind: AclDocKind,
  /// Document name inside the engine namespace.
  pub name: LocalHipStr<'static>,
  /// Multi-password verifiers of one user or password document.
  pub verifier_li: Vec<AuthCredential>,
  /// Key, channel or command selectors.
  pub selector_li: Vec<LocalHipStr<'static>>,
  /// RBAC roles granted to the document.
  pub rbac_role_li: Vec<LocalHipStr<'static>>,
  /// Opaque rule payload interpreted by the owning engine.
  pub rule_raw: Vec<u8>,
  /// Commit timestamp that produced this revision.
  pub commit_ts: Tso,
}

impl fmt::Debug for AclDoc {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // Verifiers and rule payloads are credentials, so only widths are shown.
    f.debug_struct("AclDoc")
      .field("org_id", &self.org_id)
      .field("engine", &self.engine)
      .field("kind", &self.kind)
      .field("name", &self.name)
      .field("verifier_cnt", &self.verifier_li.len())
      .field("selector_cnt", &self.selector_li.len())
      .field("rbac_role_cnt", &self.rbac_role_li.len())
      .field("rule_len", &self.rule_raw.len())
      .field("commit_ts", &self.commit_ts)
      .finish_non_exhaustive()
  }
}

impl AclDoc {
  /// Encodes the document row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_acl_doc(self)
  }

  /// Decodes the document row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_acl_doc(raw)
  }
}

/// One org-scoped ACL record and its protocol credential.
#[derive(Clone, PartialEq, Eq)]
pub struct AclRecord {
  /// Org owning the ACL namespace.
  pub org_id: OrgId,
  /// Protocol engine the ACL applies to.
  pub engine: EngineKind,
  /// Role or ACL user identifier.
  pub role_id: RoleId,
  /// Command, key or resource pattern.
  pub pattern: LocalHipStr<'static>,
  /// Protocol-specific permission bits.
  pub flag: u64,
  /// Verifier attached to the ACL record.
  pub credential: AuthCredential,
}

impl fmt::Debug for AclRecord {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // The verifier is a credential, so only its kind and width are rendered.
    f.debug_struct("AclRecord")
      .field("org_id", &self.org_id)
      .field("engine", &self.engine)
      .field("role_id", &self.role_id)
      .field("pattern", &self.pattern)
      .field("flag", &self.flag)
      .field("credential_kind", &self.credential.kind())
      .field("credential_len", &self.credential.byte_len())
      .finish_non_exhaustive()
  }
}

impl AclRecord {
  /// Encodes the ACL row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_acl(self)
  }

  /// Decodes the ACL row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_acl(raw)
  }
}

//! Pure no-IO mail authentication primitives: DKIM, SPF FSM, DMARC, ARC, SRS,
//! and RFC 8601 Authentication-Results formatting.

#![cfg_attr(docsrs, feature(doc_cfg))]

#[cfg(any(feature = "send", feature = "verify"))]
mod arc;
mod ascii;
#[cfg(any(feature = "send", feature = "verify"))]
mod auth_results;
mod crypto;
mod dkim;
#[cfg(feature = "verify")]
mod dmarc;
mod envelope;
mod error;
#[cfg(feature = "verify")]
mod spf;
mod srs;

#[cfg(feature = "verify")]
pub use arc::verify_arc;
#[cfg(any(feature = "send", feature = "verify"))]
pub use arc::{ARC_MAX_INSTANCE, ArcChainStatus};
#[cfg(feature = "send")]
pub use arc::{ArcSealSet, ArcSealer};
#[cfg(any(feature = "send", feature = "verify"))]
pub use auth_results::{
  AuthResEntry, AuthResMethod, AuthResProp, AuthResStatus, format_auth_results_header,
  format_auth_results_value, format_pvalue,
};
#[cfg(feature = "send")]
pub use dkim::DkimSigner;
#[cfg(any(feature = "send", feature = "verify"))]
pub use dkim::ED25519_SIG_LEN;
#[cfg(feature = "verify")]
pub use dkim::{
  DEFAULT_MIN_RSA_BITS, DkimPublicKey, DkimSigCheck, DkimSignature, DkimTxtRecord, DkimVerifyOpts,
  verify_dkim_all, verify_dkim_msg, verify_dkim_raw, verify_dkim_signature,
  verify_dkim_signature_with_opts, verify_dkim_txt, verify_dkim_with_opts,
};
pub use dkim::{
  DkimAlg, DkimCanon, DkimKey, ED25519_PUB_LEN, ED25519_SEED_LEN, Ed25519KeyPair, RSA_EXP,
  RSA_PQ_LEN, RSA_PRIME_LEN, RsaKeyPair, ed25519_from_seed, rsa_pq_from_bytes, rsa_pq_to_bytes,
};
#[cfg(feature = "verify")]
pub use dmarc::{
  DMARC_MAX_TREE_WALK, DmarcAlignMode, DmarcDnsAnswer, DmarcEval, DmarcEvalOpts, DmarcEvalOutcome,
  DmarcPolicy, DmarcPolicyAction, DmarcPsd, DmarcResult, DmarcStep, check_domain_align,
  fallback_org_domain, select_dmarc_txt,
};
#[cfg(feature = "send")]
pub use envelope::seal_dkim_secret;
pub use envelope::{
  DKIM_AAD_LEN, DKIM_ENVELOPE_OVERHEAD, DKIM_NONCE_LEN, DKIM_TAG_LEN, DkimKeyring, dkim_aad,
  open_dkim_secret, seal_dkim_secret_with_nonce,
};
pub use error::{Error, Result};
#[cfg(feature = "verify")]
pub use spf::{
  SPF_MAX_DNS_LOOKUP, SPF_MAX_VOID_LOOKUP, SpfDnsAnswer, SpfEval, SpfOutcome, SpfQueryKind, SpfStep,
};
pub use srs::SrsCodec;

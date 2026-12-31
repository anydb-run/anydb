//! Pure no-IO `no_std` RFC 3463 enhanced status code parser and SMTP bounce classifier.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![no_std]
#![forbid(unsafe_code)]

mod classify;
mod code;
mod pattern;

pub use classify::{BounceAction, BounceClass, BounceVerdict, classify_bounce};
pub use code::{EnhancedCode, parse_enhanced_code};

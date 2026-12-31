#![cfg_attr(not(feature = "std"), no_std)]
#![cfg_attr(docsrs, feature(doc_cfg))]

extern crate alloc;

mod arpa;
mod error;
mod fcrdns;
mod iid;
mod prefix;

pub use arpa::{IP6_ARPA_MAX_LEN, decode_ip6_arpa, encode_ip6_arpa};
pub use error::{Error, Result};
pub use fcrdns::{decode_fcrdns, encode_fcrdns};
pub use iid::{derive_iid, iid_from_seed, is_reserved_iid};
pub use prefix::Prefix64;

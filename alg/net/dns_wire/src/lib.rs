#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

mod error;
mod msg;
mod name;
mod txt;
mod types;

pub use error::{Error, Result};
pub use msg::{Message, decode_tcp_frame_len, encode_tcp_frame, hinfo_rfc8482};
pub use name::{encode_name_wire, normalize_name, reverse_owner_key};
pub use txt::{decode_txt, encode_txt};
pub use types::{
  CLASS_IN, EDNS_UDP_MAX, EdnsOpt, FLAG_AA, FLAG_AD, FLAG_CD, FLAG_OPCODE_MASK, FLAG_QR, FLAG_RA,
  FLAG_RCODE_MASK, FLAG_RD, FLAG_TC, HEADER_LEN, Header, MAX_LABEL_LEN, MAX_NAME_LEN, MAX_PTR_JUMP,
  QType, Question, RCode, RData, ResourceRecord,
};
